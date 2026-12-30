package legacy

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/tutk"
	"github.com/pion/rtp"
)

// The IMILAB EC2 gateway records on its SD card what its cameras have seen. It is
// mains powered and reads the card by itself, no camera is asked for anything.

// Recording is one video on the card.
type Recording struct {
	Start   uint32 // unix time
	Seconds uint8
}

const (
	cmdPlayback       = 0xf001
	cmdPlaybackStatus = 0xf002

	rdtListRecordings = 2

	statusFound = "filefound"
	statusEnd   = "endoffile"

	cardTimeout = 10 * time.Second
	// The status can overtake the last pictures.
	cardDrain = time.Second
	// Nobody has seen a list this long; it only guards against nonsense.
	maxListSize = 16 << 20
)

var ErrNoRecording = errors.New("xiaomi: no such recording")

// dialCard connects for reading the card. When that is over, or ctx is, playing is
// ended before the connection is closed.
func dialCard(ctx context.Context, rawURL string, playing *Recording) (*Client, func(), error) {
	client, err := NewClient(rawURL)
	if err != nil {
		return nil, nil, err
	}
	if client.model != ModelIMILABEC2 {
		_ = client.Close()
		return nil, nil, fmt.Errorf("xiaomi: no recordings from %s", client.model)
	}
	_ = client.SetDeadline(time.Now().Add(3 * cardTimeout))
	var once sync.Once
	hangUp := func() {
		once.Do(func() {
			_ = client.SetDeadline(time.Now().Add(2 * cardDrain))
			if playing != nil && !client.played.Load() {
				// The gateway goes on with a recording to its end, whatever else it
				// is told, and until then the camera behind it can't be watched. So
				// skip to the end, that is what the app does.
				_ = client.play(*playing, uint32(playing.Seconds)+1)
				_ = client.WriteCommandJSON(cmdVideoStop, `{"mac":"%s"}`, client.mac)
			}
			_ = client.Close()
		})
	}
	stop := context.AfterFunc(ctx, hangUp)
	return client, func() {
		stop()
		hangUp()
	}, nil
}

func (c *Client) play(recording Recording, offset uint32) error {
	// With autoswitchtolive the gateway would wake the camera afterwards.
	return c.WriteCommandJSON(cmdPlayback,
		`{"mac":"%s","sessionid":%d,"starttime":%d,"endtime":%d,"autoswitchtolive":0,"offset":%d,"avchannelmerge":1}`,
		c.mac, recording.Start, recording.Start, recording.Start+uint32(recording.Seconds), offset,
	)
}

// Recordings lists what is on the card, in the order the gateway has it.
func Recordings(ctx context.Context, rawURL string) ([]Recording, error) {
	client, done, err := dialCard(ctx, rawURL, nil)
	if err != nil {
		return nil, err
	}
	defer done()

	rdt, err := client.OpenRDT(cardTimeout)
	if err != nil {
		return nil, fmt.Errorf("xiaomi: recordings: %w", err)
	}
	defer rdt.Close()

	// Yes, single quotes; and the size the app sends is less than the real one.
	request := binary.LittleEndian.AppendUint32(nil, rdtListRecordings)
	request = binary.LittleEndian.AppendUint32(request, 20)
	request = fmt.Appendf(request, "{'mac':'%s'}", client.mac)
	if _, err = rdt.Write(request); err != nil {
		return nil, fmt.Errorf("xiaomi: recordings: %w", err)
	}

	// 0   02000000  command
	// 4   04960100  size of the data
	// 8   00000000  status
	// 12  the last 6 characters of something like a MAC
	header := make([]byte, 18)
	if err = rdt.ReadFull(header, cardTimeout); err != nil {
		return nil, fmt.Errorf("xiaomi: recordings: %w", err)
	}
	command, size := binary.LittleEndian.Uint32(header), binary.LittleEndian.Uint32(header[4:])
	status := int32(binary.LittleEndian.Uint32(header[8:]))
	if command != rdtListRecordings || status != 0 || size > maxListSize {
		return nil, fmt.Errorf("xiaomi: recordings: command=%d status=%d size=%d", command, status, size)
	}

	data := make([]byte, size)
	if err = rdt.ReadFull(data, cardTimeout); err != nil {
		return nil, fmt.Errorf("xiaomi: recordings: %w", err)
	}

	list := make([]Recording, 0, size/5)
	for ; len(data) >= 5; data = data[5:] {
		if start := binary.LittleEndian.Uint32(data); start != 0 {
			list = append(list, Recording{Start: start, Seconds: data[4]})
		}
	}
	return list, nil
}

type rawPacket struct{ hdr, payload []byte }

// Playback is a recording being played. The gateway sends it at the pace it was
// recorded.
type Playback struct {
	core.Connection
	client *Client
	done   func()
	// What it took to find out the codecs; it must not be missing from the video.
	first []rawPacket
}

// PlayRecording starts one. It ends by itself, Start returns nil then.
func PlayRecording(ctx context.Context, rawURL string, recording Recording) (*Playback, error) {
	client, done, err := dialCard(ctx, rawURL, &recording)
	if err != nil {
		return nil, err
	}
	p := &Playback{client: client, done: done}

	if err = client.play(recording, 0); err == nil {
		err = p.probe()
	}
	if err != nil {
		p.done()
		return nil, err
	}

	p.Connection.ID = core.NewID()
	p.Connection.FormatName = "xiaomi/recording"
	p.Connection.Protocol = "tutk+udp"
	p.Connection.RemoteAddr = client.RemoteAddr().String()
	return p, nil
}

func (p *Playback) probe() error {
	started := make(chan struct{})
	defer close(started)
	refused := make(chan string, 1)
	go func() {
		select {
		case status := <-p.client.playback:
			if status != statusFound {
				refused <- status
				_ = p.client.Close()
			}
		case <-started:
		case <-time.After(cardTimeout):
			_ = p.client.Close()
		}
	}()

	var video, audio *core.Codec
	for video == nil || audio == nil {
		hdr, payload, err := p.client.ReadPacket()
		if err != nil {
			select {
			case status := <-refused:
				return fmt.Errorf("%w: %s", ErrNoRecording, status)
			default:
				return fmt.Errorf("xiaomi: recording: %w", err)
			}
		}
		p.first = append(p.first, rawPacket{hdr, payload})

		switch hdr[0] {
		case tutk.CodecH264:
			if avcc := annexb.EncodeToAVCC(payload); video == nil && len(avcc) > 4 &&
				h264.NALUType(avcc) == h264.NALUTypeSPS {
				video = h264.AVCCToCodec(avcc)
			}
		case codecXiaobaiPCMA:
			audio = &core.Codec{Name: core.CodecPCMA, ClockRate: 8000}
		}
		if len(p.first) >= 60 { // two seconds; there may be no sound
			if video == nil {
				return errors.New("xiaomi: recording: no video")
			}
			break
		}
	}

	for _, codec := range []*core.Codec{video, audio} {
		if codec != nil {
			p.Medias = append(p.Medias, &core.Media{
				Kind: core.GetKind(codec.Name), Direction: core.DirectionRecvonly, Codecs: []*core.Codec{codec},
			})
		}
	}
	return nil
}

func (p *Playback) Start() error {
	defer p.done()

	ended := make(chan struct{})
	finished := make(chan struct{})
	defer close(finished)
	go func() {
		for {
			select {
			case status := <-p.client.playback:
				if status != statusEnd {
					continue
				}
				p.client.played.Store(true)
				close(ended)
				_ = p.client.SetDeadline(time.Now().Add(cardDrain))
				return
			case <-finished:
				return
			}
		}
	}()

	var begin uint32
	var videoSeq, audioSeq uint16
	for {
		var packet rawPacket
		if len(p.first) > 0 {
			packet, p.first = p.first[0], p.first[1:]
		} else {
			var err error
			if packet.hdr, packet.payload, err = p.client.ReadPacket(); err != nil {
				select {
				case <-ended:
					return nil
				default:
					return fmt.Errorf("xiaomi: recording cut short: %w", err)
				}
			}
			select {
			case <-ended:
			default:
				_ = p.client.SetDeadline(time.Now().Add(cardTimeout))
			}
		}
		if len(packet.hdr) < 24 {
			continue
		}
		p.Recv += len(packet.payload)
		// 12  4c030000  milliseconds within the second
		// 20  5c06356b  unix time
		second := binary.LittleEndian.Uint32(packet.hdr[20:])
		if begin == 0 {
			begin = second
		}
		ms := (second-begin)*1000 + binary.LittleEndian.Uint32(packet.hdr[12:])

		var name string
		pkt := &core.Packet{Header: rtp.Header{Version: 2, Marker: true}, Payload: packet.payload}
		switch packet.hdr[0] {
		case tutk.CodecH264:
			if pkt.Payload = annexb.EncodeToAVCC(packet.payload); len(pkt.Payload) < 5 {
				continue
			}
			name = core.CodecH264
			pkt.SequenceNumber, pkt.Timestamp = videoSeq, ms*90
			videoSeq++
		case codecXiaobaiPCMA:
			name = core.CodecPCMA
			pkt.SequenceNumber, pkt.Timestamp = audioSeq, ms*8
			audioSeq++
		}
		for _, receiver := range p.Receivers {
			if receiver.Codec.Name == name {
				receiver.WriteRTP(pkt)
				break
			}
		}
	}
}

func (p *Playback) Stop() error {
	p.done()
	return p.Connection.Stop()
}

// playbackStatus takes the news about a recording out of a message.
func playbackStatus(data []byte) string {
	var v struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(trimZeros(data), &v) != nil {
		return ""
	}
	return v.Status
}

func trimZeros(data []byte) []byte {
	for len(data) > 0 && data[len(data)-1] == 0 {
		data = data[:len(data)-1]
	}
	return data
}

var _ io.Closer = (*tutk.RDT)(nil)
