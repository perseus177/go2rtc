package legacy

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/tutk"
	"github.com/stretchr/testify/require"
)

const (
	testMagic  = "\x5a\x97\xc2\xf1"
	testRemote = 9 // the gateway's own id for the channel
)

// fakeCard is the SD card of a fakeGateway. Its network is a bad one: packets get
// lost, come twice and in the wrong order.
type fakeCard struct {
	g    *fakeGateway
	list []byte // the answer to the request for the list

	mu       sync.Mutex
	request  []byte
	unacked  map[uint32][]byte
	lost     bool
	finished bool
}

func rdtMsg(kind, id byte, seq uint32, data []byte) []byte {
	msg := sessionMsg("", 20+len(data))
	msg[14] = 0x1c
	pkt := msg[28:]
	copy(pkt, testMagic)
	pkt[4], pkt[5], pkt[17] = kind, 5, id
	binary.LittleEndian.PutUint16(pkt[6:], uint16(len(data)))
	binary.LittleEndian.PutUint32(pkt[8:], seq)
	copy(pkt[20:], data)
	return msg
}

func (c *fakeCard) handle(addr net.Addr, pkt []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()

	kind, seq := pkt[4], binary.LittleEndian.Uint32(pkt[8:])
	switch kind {
	case 0x01:
		c.g.send(addr, rdtMsg(0x41, pkt[17], seq, nil))
		c.g.send(addr, rdtMsg(0x01, testRemote, 0, nil))
	case 0x02:
		if pkt[17] != testRemote {
			return
		}
		if !c.lost {
			c.lost = true // the request has to be sent again
			return
		}
		c.g.send(addr, rdtMsg(0x46, 1, seq, nil))
		if c.request == nil {
			c.request = append([]byte{}, pkt[20:]...)
			go c.answer(addr)
		}
	case 0x42:
		delete(c.unacked, seq)
	case 0x03:
		c.finished = true
		c.g.send(addr, rdtMsg(0x43, 1, seq, nil))
	}
}

func (c *fakeCard) answer(addr net.Addr) {
	data := binary.LittleEndian.AppendUint32(nil, 2)
	data = binary.LittleEndian.AppendUint32(data, uint32(len(c.list)))
	data = append(data, "\x00\x00\x00\x00aabbcc"...)
	data = append(data, c.list...)

	c.mu.Lock()
	c.unacked = map[uint32][]byte{}
	for seq := uint32(0); len(data) > 0; seq++ {
		n := min(len(data), 0x500)
		c.unacked[seq] = data[:n]
		data = data[n:]
	}
	c.mu.Unlock()

	for round := 0; round < 100; round++ {
		c.mu.Lock()
		if len(c.unacked) == 0 {
			c.mu.Unlock()
			return
		}
		for seq, part := range c.unacked { // in no order at all
			if (int(seq)+round)%3 == 0 {
				continue // lost
			}
			c.g.send(addr, rdtMsg(0x02, 1, seq, part))
			if seq%5 == 0 {
				c.g.send(addr, rdtMsg(0x02, 1, seq, part))
			}
		}
		c.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
}

func recordingsList(n int) (list []byte, want []Recording) {
	for i := range n {
		r := Recording{Start: 1622025097 + uint32(i)*600, Seconds: 30}
		list = binary.LittleEndian.AppendUint32(list, r.Start)
		list = append(list, r.Seconds)
		want = append(want, r)
	}
	// The app skips these as well.
	return append(list, 0, 0, 0, 0, 0), want
}

func TestRecordings(t *testing.T) {
	t.Parallel()
	list, want := recordingsList(20788)
	g := &fakeGateway{login: true, commands: true}
	g.card = &fakeCard{g: g, list: list}
	startGateway(t, "127.0.0.8", g)

	got, err := Recordings(context.Background(), gatewayURL(t, "127.0.0.8"))
	require.NoError(t, err)
	require.Equal(t, want, got)

	g.card.mu.Lock()
	defer g.card.mu.Unlock()
	require.Equal(t, "\x02\x00\x00\x00\x14\x00\x00\x00{'mac':'AABBCCDDEEFF'}", string(g.card.request))
	require.Equal(t, 1, g.count(0x0200))
	require.Equal(t, 1, g.count(0x0201))
	// Nothing here may wake the camera.
	require.Zero(t, g.count(cmdVideoStart))
}

func TestRecordingsEmptyCard(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true}
	g.card = &fakeCard{g: g}
	startGateway(t, "127.0.0.9", g)
	got, err := Recordings(context.Background(), gatewayURL(t, "127.0.0.9"))
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestRecordingsGivenUp(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true} // says nothing on the channel
	startGateway(t, "127.0.0.10", g)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	started := time.Now()
	_, err := Recordings(ctx, gatewayURL(t, "127.0.0.10"))
	require.Error(t, err)
	require.Less(t, time.Since(started), 8*time.Second)
}

func TestPlayRecording(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, status: statusFound}
	startGateway(t, "127.0.0.11", g)

	prod, err := PlayRecording(context.Background(), gatewayURL(t, "127.0.0.11"), Recording{1798637148, 30})
	require.NoError(t, err)
	require.Len(t, prod.Medias, 2)

	var mu sync.Mutex
	var video, audio []uint32
	for i, times := range []*[]uint32{&video, &audio} {
		track, err := prod.GetTrack(prod.Medias[i], prod.Medias[i].Codecs[0])
		require.NoError(t, err)
		track.Input = func(packet *core.Packet) {
			mu.Lock()
			*times = append(*times, packet.Timestamp)
			mu.Unlock()
		}
	}
	require.NoError(t, prod.Start(), "a recording that has ended is no error")

	// All of it, the packets the codecs were found in too.
	require.Len(t, video, recordingFrames)
	require.Len(t, audio, recordingFrames)
	require.Equal(t, []uint32{0, 66 * 90, 132 * 90}, video[:3])
	require.Equal(t, []uint32{0, 66 * 8, 132 * 8}, audio[:3])
	require.EqualValues(t, 5000*90, video[75], "the time starts over with every second")
	require.EqualValues(t, 5000*8, audio[75])

	require.Zero(t, g.count(cmdVideoStart))
	require.Equal(t, 1, g.count(cmdPlayback), "nothing to skip, it was over")
}

func TestPlayRecordingMissing(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, status: "filenotfound"}
	startGateway(t, "127.0.0.12", g)
	_, err := PlayRecording(context.Background(), gatewayURL(t, "127.0.0.12"), Recording{1, 30})
	require.ErrorIs(t, err, ErrNoRecording)
	require.ErrorContains(t, err, "filenotfound")
}

func TestPlayRecordingCutShort(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, status: statusFound}
	startGateway(t, "127.0.0.13", g)
	ctx, cancel := context.WithCancel(context.Background())
	prod, err := PlayRecording(ctx, gatewayURL(t, "127.0.0.13"), Recording{1798637148, 30})
	require.NoError(t, err)
	cancel()
	require.ErrorContains(t, prod.Start(), "cut short")
	require.Greater(t, g.count(cmdPlayback), 1, "or the gateway goes on playing")
	require.NotZero(t, g.count(cmdVideoStop))
}

// A packet too short to be decrypted used to end the whole process.
func TestShortAudioPacket(t *testing.T) {
	t.Parallel()
	g := &fakeGateway{login: true, commands: true, status: statusFound, shortAudio: true}
	startGateway(t, "127.0.0.14", g)
	prod, err := PlayRecording(context.Background(), gatewayURL(t, "127.0.0.14"), Recording{1798637148, 30})
	require.NoError(t, err)
	require.NoError(t, prod.Start())
}

func TestPlaybackStatus(t *testing.T) {
	require.Equal(t, "endoffile", playbackStatus([]byte(`{"id":1, "status":"endoffile", "duration":0}`+"\x00\x00")))
	require.Empty(t, playbackStatus([]byte("\x01\x02")))
	require.Empty(t, playbackStatus(nil))
}

const recordingFrames = 90

// play sends a recording the way the gateway does, only faster.
func (g *fakeGateway) play(addr net.Addr) {
	say := func(status string) {
		text := fmt.Sprintf(`{"id":1, "status":"%s", "starttime":1, "duration":0}`, status)
		msg := sessionMsg("\x00\x70", 24+4+len(text))
		binary.LittleEndian.PutUint32(msg[52:], cmdPlaybackStatus)
		copy(msg[56:], text)
		g.send(addr, msg)
	}
	say(g.status)
	if g.status != statusFound {
		return
	}
	key := "\x00\x00\x00\x01\x67\x42\xc0\x1f\x95\xa0\x14\x01\x6e\x40" +
		"\x00\x00\x00\x01\x68\xce\x3c\x80\x00\x00\x00\x01\x65\x88\x84\x00\x10\x00\x00\x00"
	sound := "12345678sound"
	if g.shortAudio {
		sound = "x"
	}
	for i := range recordingFrames {
		for codec, frame := range map[byte]string{tutk.CodecH264: key, codecXiaobaiPCMA: sound} {
			msg := sessionMsg("\x01\x04", 24+32+len(frame))
			msg[28+14] = 32
			msg[28+24] = codec
			binary.LittleEndian.PutUint32(msg[28+24+12:], uint32(i%15*66))
			binary.LittleEndian.PutUint32(msg[28+24+20:], 1798637148+uint32(i/15))
			copy(msg[28+24+32:], frame)
			if i == recordingFrames-1 && codec == codecXiaobaiPCMA {
				say(statusEnd) // overtakes the last packet
			}
			g.send(addr, msg)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
