package legacy

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/tutk"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/crypto"
)

func NewClient(rawURL string) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}

	query := u.Query()
	model := query.Get("model")

	var username, password string
	var key []byte

	if query.Has("sign") {
		// Legacy with encryption
		key, err = crypto.CalcSharedKey(query.Get("device_public"), query.Get("client_private"))
		if err != nil {
			return nil, err
		}

		username = fmt.Sprintf(
			`{"public_key":"%s","sign":"%s","account":"admin"}`,
			query.Get("client_public"), query.Get("sign"),
		)
	} else if model == ModelMijia || model == ModelXiaobai {
		username = "admin"
		password = query.Get("password")
	} else if model == ModelDafang || model == ModelXiaofang {
		username = "admin"
	} else {
		return nil, fmt.Errorf("xiaomi: unsupported model: %s", model)
	}

	conn, err := tutk.Dial(u.Host, query.Get("uid"), username, password)
	if err != nil {
		return nil, err
	}

	if model == ModelDafang || model == ModelXiaofang {
		err = xiaofangLogin(conn, query.Get("password"))
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
	}

	c := &Client{
		Conn:  conn,
		key:   key,
		model: model,
		mac:   query.Get("mac"),

		playback: make(chan string, 4),
	}

	c.step("connect", conn.ConnectTime)
	c.step("login", conn.LoginTime)

	if model == ModelIMILABEC2 {
		go c.readMessages()
	}

	return c, nil
}

func xiaofangLogin(conn *tutk.Conn, password string) error {
	data := tutk.ICAM(0x0400be) // ask login
	if err := conn.WriteCommand(0x0100, data); err != nil {
		return err
	}

	_, data, err := conn.ReadCommand() // login request
	if err != nil {
		return err
	}

	enc := data[24:] // data[23] == 3
	tutk.XXTEADecrypt(enc, enc, []byte(password))

	enc = append(enc, 0, 0, 0, 0, 1, 1, 1)
	data = tutk.ICAM(0x0400c0, enc...) // login response
	if err = conn.WriteCommand(0x0100, data); err != nil {
		return err
	}

	_, data, err = conn.ReadCommand()
	return err
}

type Client struct {
	*tutk.Conn
	key   []byte
	model string
	mac   string

	messagesMu sync.Mutex
	messages   []string

	// What the gateway says about the recording it plays.
	playback chan string
	played   atomic.Bool // to the end

	steps string
}

const (
	maxMessages    = 16
	maxMessageSize = 160
)

// step notes how long one step of opening the camera took.
func (c *Client) step(name string, took time.Duration) {
	if c.steps != "" {
		c.steps += ", "
	}
	c.steps += fmt.Sprintf("%s %.1fs", name, took.Seconds())
}

// readMessages keeps the commands the gateway sends on its own. Nothing depends
// on them; they are there to find out why a camera behind it sent no video. It
// ends together with the session.
func (c *Client) readMessages() {
	started := time.Now()
	for {
		ctrlType, data, err := c.ReadCommand()
		if err != nil {
			return
		}
		text := fmt.Sprintf(
			"+%.1fs 0x%04x %s", time.Since(started).Seconds(), ctrlType, printable(data),
		)
		c.messagesMu.Lock()
		if len(c.messages) < maxMessages {
			c.messages = append(c.messages, text)
		}
		c.messagesMu.Unlock()

		if ctrlType == cmdPlaybackStatus {
			if status := playbackStatus(data); status != "" {
				select {
				case c.playback <- status:
				default:
				}
			}
		}
	}
}

// Messages is what the gateway has said so far, with the time since the login.
func (c *Client) Messages() string {
	c.messagesMu.Lock()
	defer c.messagesMu.Unlock()
	return strings.Join(c.messages, ", ")
}

// printable is the data as text when it is text, and as hex otherwise.
func printable(data []byte) string {
	text := bytes.TrimRight(data, "\x00")
	for _, b := range text {
		if b < ' ' || b > '~' {
			return hex.EncodeToString(data[:min(len(data), maxMessageSize/2)])
		}
	}
	if len(text) == 0 && len(data) > 0 {
		return hex.EncodeToString(data[:min(len(data), maxMessageSize/2)])
	}
	return string(text[:min(len(text), maxMessageSize)])
}

func (c *Client) Version() string {
	return fmt.Sprintf("%s (%s)", c.Conn.Version(), c.model)
}

func (c *Client) ReadPacket() (hdr, payload []byte, err error) {
	for len(hdr) == 0 {
		hdr, payload, err = c.Conn.ReadPacket()
		if err != nil {
			return
		}
	}
	if c.key != nil {
		if (c.model == ModelAqaraG2 && hdr[0] == tutk.CodecH265) ||
			(c.model == ModelIMILABEC2 && tutk.IsVideoCodec(hdr[0])) {
			payload, err = DecodeVideo(payload, c.key)
		} else if len(payload) < 8 {
			payload = nil // damaged, there is not even a nonce
		} else {
			// ModelAqaraG2: audio AAC
			// ModelIMILABA1: video HEVC, audio PCMA
			payload, err = crypto.Decode(payload, c.key)
		}
	}
	return
}

const (
	cmdVideoStart    = 0x01ff
	cmdVideoStop     = 0x02ff
	cmdAudioStart    = 0x0300
	cmdAudioStop     = 0x0301
	cmdStreamCtrlReq = 0x0320
)

func (c *Client) WriteCommandJSON(ctrlType uint32, format string, a ...any) error {
	if len(a) > 0 {
		format = fmt.Sprintf(format, a...)
	}
	return c.WriteCommand(ctrlType, []byte(format))
}

func (c *Client) StartMedia(video, audio string) error {
	switch c.model {
	case ModelAqaraG2:
		// 0 - 1920x1080, 1 - 1280x720, 2 - ?
		switch video {
		case "", "fhd":
			video = "0"
		case "hd":
			video = "1"
		case "sd":
			video = "2"
		}

		return errors.Join(
			c.WriteCommandJSON(cmdVideoStart, `{}`),
			c.WriteCommandJSON(0x0605, `{"channel":%s}`, video),
			c.WriteCommandJSON(0x0704, `{}`), // don't know why
		)

	case ModelIMILABEC2:
		// Measured against the official app's own traffic:
		//   0 = "HD"     1920x1080, ~865 kbit/s  (best, the default here)
		//   1 = "Speed"  1280x720,  ~538 kbit/s
		//   2 = "Fluent" 1920x1080, ~739 kbit/s
		// The app never exceeds ~865 kbit/s, so 0 really is the camera's cap.
		// Quality is NOT monotonic in this number.
		switch video {
		case "", "hd":
			video = "0"
		case "sd":
			video = "1"
		case "auto":
			video = "2"
		}

		// The gateway ignores commands without "mac" - it can't tell which
		// of its cameras is meant, so it stays silent and the session dies.
		// Audio must be started AFTER the video stream is running. The app
		// sends cmdAudioStart long after cmdVideoStart; sending it earlier
		// leaves the audio track filled with silence (measured -72 dB).
		return errors.Join(
			c.WriteCommandJSON(cmdVideoStop, `{"mac":"%s"}`, c.mac),
			c.WriteCommandJSON(cmdStreamCtrlReq, `{"mac":"%s","videoquality":%s}`, c.mac, video),
			c.WriteCommandJSON(cmdVideoStart, `{"mac":"%s","videoquality":%s}`, c.mac, video),
			c.WriteCommandJSON(cmdVideoStart, `{"mac":"%s","videoquality":%s}`, c.mac, video),
			c.WriteCommandJSON(cmdAudioStart, `{"mac":"%s"}`, c.mac),
		)

	case ModelIMILABA1, ModelMijia:
		// 0 - auto, 1 - low, 3 - hd
		switch video {
		case "", "hd":
			video = "3"
		case "sd":
			video = "1" // 2 is also low quality
		case "auto":
			video = "0"
		}

		// quality after start
		return errors.Join(
			c.WriteCommandJSON(cmdAudioStart, `{}`),
			c.WriteCommandJSON(cmdVideoStart, `{}`),
			c.WriteCommandJSON(cmdStreamCtrlReq, `{"videoquality":%s}`, video),
		)

	case ModelXiaobai:
		// 00030000 7b7d  audio on
		// 01030000 7b7d  audio off
		// 20030000 0000000001000000  fhd (1920x1080)
		// 20030000 0000000002000000  hd (1280x720)
		// 20030000 0000000004000000  low (640x360)
		// 20030000 00000000ff000000  auto (1920x1080)
		// ff010000 7b7d  video tart
		// ff020000 7b7d  video stop

		var b byte
		switch video {
		case "", "fhd":
			b = 1
		case "hd":
			b = 2
		case "sd":
			b = 4
		case "auto":
			b = 0xff
		}

		// quality before start
		return errors.Join(
			c.WriteCommandJSON(cmdAudioStart, `{}`),
			c.WriteCommand(cmdStreamCtrlReq, []byte{0, 0, 0, 0, b, 0, 0, 0}),
			c.WriteCommandJSON(cmdVideoStart, `{}`),
		)

	case ModelDafang, ModelXiaofang:
		// 00010000 4943414d 95010400000000000000000600000000000000d20400005a07 - 90k bitrate
		// 00010000 4943414d 95010400000000000000000600000000000000d20400001e07 - 30k bitrate
		//var b byte
		//switch video {
		//case "", "hd":
		//	b = 0x5a // bitrate 90k
		//case "sd":
		//	b = 0x1e // bitrate 30k
		//}
		//data := tutk.ICAM(0x040195, 0xd2, 4, 0, 0, b, 7)
		//if err := c.WriteCommand(0x100, data); err != nil {
		//	return err
		//}
		return nil
	}

	return fmt.Errorf("xiaomi: unsupported model: %s", c.model)
}

func (c *Client) StopMedia() error {
	if c.model == ModelIMILABEC2 {
		// Same rule as in StartMedia: the gateway ignores commands without
		// "mac". A bare stop therefore stopped nothing, and the battery
		// camera was left streaming to the gateway after the viewer had left,
		// which is the likely reason it drained in days instead of months.
		return errors.Join(
			c.WriteCommandJSON(cmdVideoStop, `{"mac":"%s"}`, c.mac),
			c.WriteCommandJSON(cmdAudioStop, `{"mac":"%s"}`, c.mac),
		)
	}
	return errors.Join(
		c.WriteCommandJSON(cmdVideoStop, `{}`),
		c.WriteCommand(cmdVideoStop, make([]byte, 8)),
	)
}

func DecodeVideo(data, key []byte) ([]byte, error) {
	if len(data) < 17 {
		return data, nil
	}
	if string(data[:4]) == "\x00\x00\x00\x01" || data[8] == 0 {
		return data, nil
	}

	if data[8] != 1 {
		// Support could be added, but I haven't seen such cameras.
		return nil, fmt.Errorf("xiaomi: unsupported encryption")
	}

	nonce8 := data[:8]
	i1 := binary.LittleEndian.Uint32(data[9:])
	i2 := binary.LittleEndian.Uint32(data[13:])
	data = data[17:]
	if uint64(i1)+uint64(i2) > uint64(len(data)) {
		return nil, nil // damaged packet, not worth losing the stream
	}
	src := data[i1 : i1+i2]

	for i := 32; i+16 < len(src); i += 160 {
		dst, err := crypto.DecodeNonce(src[i:i+16], nonce8, key)
		if err != nil {
			return nil, err
		}
		copy(src[i:], dst) // copy result in same place
	}

	return data, nil
}

const (
	ModelAqaraG2  = "lumi.camera.gwagl01"
	ModelIMILABA1 = "chuangmi.camera.ipc019e"
	ModelLoockV1  = "loock.cateye.v01"
	ModelXiaobai  = "chuangmi.camera.xiaobai"
	ModelXiaofang = "isa.camera.isc5"
	// ModelMijia support miss format for new fw and legacy format for old fw
	ModelMijia = "chuangmi.camera.v2"
	// ModelDafang support miss format for new fw and legacy format for old fw
	ModelDafang = "isa.camera.df3"
	// ModelIMILABEC2 is a gateway for battery cameras (CMSXJ11A).
	// Every media command must carry the camera MAC, because one gateway
	// can serve several cameras. Quality range is 0..2.
	ModelIMILABEC2 = "chuangmi.gateway.ipc011"
)

func Supported(model string) bool {
	switch model {
	case ModelAqaraG2, ModelIMILABA1, ModelLoockV1, ModelXiaobai, ModelXiaofang, ModelIMILABEC2:
		return true
	}
	return false
}
