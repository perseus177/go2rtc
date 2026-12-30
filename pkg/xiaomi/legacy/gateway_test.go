package legacy

import (
	"encoding/binary"
	"encoding/hex"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/tutk"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/crypto"
	"github.com/stretchr/testify/require"
)

// fakeGateway speaks just enough TUTK to act as an EC2 gateway that stops
// cooperating at a chosen point.
type fakeGateway struct {
	conn       net.PacketConn
	login      bool     // answers the login
	commands   bool     // acknowledges commands
	frames     [][]byte // sent in a loop after the first video start
	message    string   // sent once, on the first video start
	card       *fakeCard
	shortAudio bool
	status     string // what it says when a recording is to be played

	mu   sync.Mutex
	seen []uint32
	once sync.Once
}

// startGateway listens on its own loopback address, because the client always
// uses the same port.
func startGateway(t *testing.T, host string, g *fakeGateway) {
	conn, err := net.ListenPacket("udp4", host+":32761")
	if err != nil {
		t.Skipf("can't listen on %s: %s", host, err)
	}
	g.conn = conn
	t.Cleanup(func() { _ = conn.Close() })
	go g.serve()
}

func (g *fakeGateway) serve() {
	buf := make([]byte, 2048)
	for {
		n, addr, err := g.conn.ReadFrom(buf)
		if err != nil {
			return
		}
		msg := tutk.ReverseTransCodePartial(nil, buf[:n])
		if n < 30 {
			continue
		}

		switch string(msg[8:11]) {
		case "\x01\x06\x21": // connect by UID
			res := make([]byte, 200)
			copy(res, "\x04\x02\x12") // TUTK/18, as the real gateway
			copy(res[8:], "\x02\x06\x12\x00")
			g.send(addr, res)

		case "\x07\x04\x21": // session message
			if msg[14] == 0x1c {
				if g.card != nil {
					g.card.handle(addr, msg[28:n])
				}
				continue
			}
			if msg[29] != 0x70 {
				if g.login {
					g.send(addr, sessionMsg("\x00\x14", 56))
				}
				continue
			}
			cmd := binary.LittleEndian.Uint32(msg[52:])
			g.mu.Lock()
			g.seen = append(g.seen, cmd)
			g.mu.Unlock()

			if g.commands {
				g.send(addr, sessionMsg("\x00\x71", 24))
			}
			if cmd == cmdPlayback {
				go g.play(addr)
			}
			if cmd == cmdVideoStart {
				g.once.Do(func() {
					if g.message != "" {
						msg := sessionMsg("\x00\x70", 24+4+len(g.message))
						binary.LittleEndian.PutUint32(msg[52:], 0x0321)
						copy(msg[56:], g.message)
						g.send(addr, msg)
						// Too short to carry a command; must be harmless.
						g.send(addr, sessionMsg("\x00\x70", 26))
					}
					if g.frames != nil {
						go g.stream(addr)
					}
				})
			}
		}
	}
}

func (g *fakeGateway) stream(addr net.Addr) {
	for i := 0; ; i++ {
		frame := g.frames[i%len(g.frames)]
		msg := sessionMsg("\x01\x04", 24+32+len(frame))
		msg[28+14] = 32 // header size
		msg[28+24] = tutk.CodecH264
		copy(msg[28+24+32:], frame)
		if !g.send(addr, msg) {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (g *fakeGateway) send(addr net.Addr, msg []byte) bool {
	_, err := g.conn.WriteTo(tutk.TransCodePartial(nil, msg), addr)
	return err == nil
}

// count says how many times the command arrived, repeats included.
func (g *fakeGateway) count(cmd uint32) (n int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, c := range g.seen {
		if c == cmd {
			n++
		}
	}
	return
}

func sessionMsg(cmd string, size int) []byte {
	msg := make([]byte, 28+size)
	copy(msg, "\x04\x02\x12")
	msg[8] = 0x08
	copy(msg[28:], cmd)
	return msg
}

func gatewayURL(t *testing.T, host string) string {
	devicePublic, _, err := crypto.GenerateKey()
	require.NoError(t, err)
	clientPublic, clientPrivate, err := crypto.GenerateKey()
	require.NoError(t, err)

	query := url.Values{
		"did":            {"1"},
		"mac":            {"AABBCCDDEEFF"},
		"model":          {ModelIMILABEC2},
		"uid":            {"ABCDEFGHIJKLMNOPQRST"},
		"sign":           {"sign"},
		"client_public":  {hex.EncodeToString(clientPublic)},
		"client_private": {hex.EncodeToString(clientPrivate)},
		"device_public":  {hex.EncodeToString(devicePublic)},
	}
	return "xiaomi://" + host + "?" + query.Encode()
}

func TestDialNoGateway(t *testing.T) {
	t.Parallel()
	_, err := Dial(gatewayURL(t, "127.0.0.2"))
	require.ErrorContains(t, err, "tutk: connect: ")
}

func TestDialLoginIgnored(t *testing.T) {
	t.Parallel()
	startGateway(t, "127.0.0.3", &fakeGateway{})
	_, err := Dial(gatewayURL(t, "127.0.0.3"))
	require.ErrorContains(t, err, "tutk: login: ")
}

func TestDialCommandsIgnored(t *testing.T) {
	t.Parallel()
	startGateway(t, "127.0.0.4", &fakeGateway{login: true})
	_, err := Dial(gatewayURL(t, "127.0.0.4"))
	require.ErrorContains(t, err, "xiaomi: start media: ")
}

func TestDialNoMedia(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, message: `{"result":-1}`}
	startGateway(t, "127.0.0.5", g)
	_, err := Dial(gatewayURL(t, "127.0.0.5"))
	require.ErrorContains(t, err, "xiaomi: no media: ")

	var startErr *StartError
	require.ErrorAs(t, err, &startErr)
	require.Regexp(t, `^\+\d+\.\ds 0x0321 \{"result":-1\}$`, startErr.Messages)
	require.Contains(t, startErr.Steps, "video 30.")

	// One stop precedes every start; the others have to follow the failure,
	// or the camera would be left awake.
	require.Greater(t, g.count(cmdVideoStop), 1)
}

func TestDialNoKeyframe(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, frames: [][]byte{
		[]byte("\x00\x00\x00\x01\x41\x9a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"),
	}}
	startGateway(t, "127.0.0.6", g)
	_, err := Dial(gatewayURL(t, "127.0.0.6"))
	require.ErrorContains(t, err, "xiaomi: no video in ")
	require.Greater(t, g.count(cmdVideoStop), 1)
}

func TestDialVideo(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, frames: [][]byte{
		[]byte("\x00\x00\x00\x01\x67\x42\xc0\x1f\x95\xa0\x14\x01\x6e\x40" +
			"\x00\x00\x00\x01\x68\xce\x3c\x80" +
			"\x00\x00\x00\x01\x65\x88\x84\x00\x10\x00\x00\x00"),
		// The rest of a picture that nobody has got.
		[]byte("\x00\x00\x00\x01\x41\x9a\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"),
		// None of these may stop the stream, let alone the process.
		{},
		[]byte("\x00\x00\x00\x01\x09\x10"),
		[]byte("12345678\x01\xff\xff\xff\x00\xff\xff\xff\x00damaged"),
	}}
	g.message = "\x01\x00"
	startGateway(t, "127.0.0.7", g)
	prod, err := Dial(gatewayURL(t, "127.0.0.7"))
	require.NoError(t, err)
	require.Len(t, prod.Medias, 1)
	require.Regexp(t, `^\+\d+\.\ds 0x0321 0100$`, prod.Messages())
	require.Regexp(t, `^connect 0\.\ds, login 0\.\ds, start 0\.\ds, video 3\.\ds$`, prod.Steps())

	media := prod.Medias[0]
	track, err := prod.GetTrack(media, media.Codecs[0])
	require.NoError(t, err)
	// What the RTSP and WebRTC outputs do first; it used to panic here.
	first := make(chan bool, 1)
	track.Input = h264.RepairAVCC(track.Codec, func(packet *core.Packet) {
		select {
		case first <- hasKeyframe(tutk.CodecH264, packet.Payload):
		default:
		}
	})

	done := make(chan error, 1)
	go func() { done <- prod.Start() }()
	select {
	case err = <-done:
		t.Fatalf("the stream ended: %v", err)
	case <-time.After(2 * time.Second):
	}

	require.True(t, <-first, "nothing before the first whole picture")

	stops := g.count(cmdVideoStop)
	require.NoError(t, prod.Stop())
	require.Greater(t, g.count(cmdVideoStop), stops)
}

func TestHasKeyframe(t *testing.T) {
	key := []byte("\x00\x00\x00\x02\x67\x42\x00\x00\x00\x02\x65\x88")
	require.True(t, hasKeyframe(tutk.CodecH264, key))
	require.False(t, hasKeyframe(tutk.CodecH264, key[:6]))
	require.True(t, hasKeyframe(tutk.CodecH265, []byte("\x00\x00\x00\x02\x26\x01")))

	// damaged
	for _, data := range []string{
		"", "\x00", "\x00\x00\x00\x00\x01", "\xff\xff\xff\xff\x01", "\x00\x00\x00\x02\x67\x42\x00\x00\x00",
	} {
		require.False(t, hasKeyframe(tutk.CodecH264, []byte(data)), "%x", data)
	}
}
