package streams

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/stretchr/testify/require"
)

type fakeCamera struct {
	core.Connection
	stopped chan struct{}
}

func (c *fakeCamera) Start() error {
	<-c.stopped
	return errors.New("stopped")
}

func (c *fakeCamera) Stop() error {
	close(c.stopped)
	return c.Connection.Stop()
}

type fakeViewer struct {
	core.Connection
	stops atomic.Int32
}

func newViewer() *fakeViewer {
	return &fakeViewer{Connection: core.Connection{Medias: []*core.Media{{
		Kind: core.KindVideo, Direction: core.DirectionSendonly,
		Codecs: []*core.Codec{{Name: core.CodecH264}},
	}}}}
}

func (v *fakeViewer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	sender := core.NewSender(media, track.Codec)
	sender.Handler = func(packet *core.Packet) {}
	sender.HandleRTP(track)
	v.Senders = append(v.Senders, sender)
	return nil
}

func (v *fakeViewer) Stop() error {
	v.stops.Add(1)
	return v.Connection.Stop()
}

func TestBattery(t *testing.T) {
	var dials, maxed atomic.Int32

	HandleFunc("fake", func(url string) (core.Producer, error) {
		dials.Add(1)
		return &fakeCamera{
			Connection: core.Connection{Medias: []*core.Media{{
				Kind: core.KindVideo, Direction: core.DirectionRecvonly,
				Codecs: []*core.Codec{{Name: core.CodecH264, ClockRate: 90000}},
			}}},
			stopped: make(chan struct{}),
		}, nil
	})

	const camera, low, wired = "fake:camera", "fake:camera?low", "fake:wired"

	// Not through HandleBattery, so that only this test sweeps.
	batteryOf = func(url string) Battery {
		if url == wired {
			return Battery{}
		}
		return Battery{Linger: 10 * time.Second, Max: 5 * time.Minute}
	}
	onMax = func(url string) StandIn { maxed.Add(1); return nil }
	before := streams
	streams = map[string]*Stream{}
	defer func() { batteryOf, onMax, streams = nil, nil, before }()

	open := func(url string) (*Stream, *Producer) {
		stream, err := New(url, url)
		require.NoError(t, err)
		return stream, stream.producers[0]
	}
	now := time.Now()

	// a wired camera stops with its last viewer, as ever
	stream, prod := open(wired)
	viewer := newViewer()
	require.NoError(t, stream.AddConsumer(viewer))
	require.Equal(t, stateStart, prod.state)
	stream.RemoveConsumer(viewer)
	require.Equal(t, stateNone, prod.state)

	// a battery camera waits for the player to come back, without a new dial
	stream, prod = open(camera)
	dials.Store(0)
	viewer = newViewer()
	require.NoError(t, stream.AddConsumer(viewer))
	stream.RemoveConsumer(viewer)
	require.Equal(t, stateStart, prod.state)
	viewer = newViewer()
	require.NoError(t, stream.AddConsumer(viewer))
	require.EqualValues(t, 1, dials.Load())
	sweep(now.Add(time.Minute))
	require.Equal(t, stateStart, prod.state, "watched again")

	// and stops when nobody does
	stream.RemoveConsumer(viewer)
	sweep(time.Now().Add(9 * time.Second))
	require.Equal(t, stateStart, prod.state)
	sweep(time.Now().Add(11 * time.Second))
	require.Equal(t, stateNone, prod.state)

	// another quality does not have to wait for that
	require.NoError(t, stream.AddConsumer(viewer))
	StopIdle(func(url string) bool { return url == camera })
	require.Equal(t, stateStart, prod.state, "still watched")
	stream.RemoveConsumer(viewer)
	StopIdle(func(url string) bool { return url == low })
	require.Equal(t, stateStart, prod.state)
	StopIdle(func(url string) bool { return url == camera })
	require.Equal(t, stateNone, prod.state)

	// a viewer that never leaves is cut off at the limit
	viewer = newViewer()
	require.NoError(t, stream.AddConsumer(viewer))
	viewer.stops.Store(0)
	sweep(time.Now().Add(299 * time.Second))
	require.Equal(t, stateStart, prod.state)
	require.Zero(t, maxed.Load())
	sweep(time.Now().Add(301 * time.Second))
	require.Equal(t, stateNone, prod.state)
	require.EqualValues(t, 1, maxed.Load())
	require.EqualValues(t, 1, viewer.stops.Load())
	require.Empty(t, stream.consumers)

	// and at once on request, in every quality
	streamLow, prodLow := open(low)
	first, second := newViewer(), newViewer()
	require.NoError(t, stream.AddConsumer(first))
	require.NoError(t, streamLow.AddConsumer(second))
	all := func(url string) bool { return url == camera || url == low }
	stopped, kept := StopAll(all, nil)
	require.Equal(t, 2, stopped)
	require.Zero(t, kept)
	require.Equal(t, stateNone, prod.state)
	require.Equal(t, stateNone, prodLow.state)
	require.EqualValues(t, 1, first.stops.Load())
	stopped, _ = StopAll(all, nil)
	require.Zero(t, stopped)

	// a viewer that finds out later that it has ended must not hurt
	stream.RemoveConsumer(first)
	browser, player := newViewer(), newViewer()
	require.NoError(t, stream.AddConsumer(browser))
	require.Equal(t, stateStart, prod.state)

	// a second viewer shares the source, and gets the whole time as well
	dials.Store(0)
	maxed.Store(0)
	require.NoError(t, stream.AddConsumer(player))
	require.Zero(t, dials.Load())
	prod.startedAt = time.Now().Add(-4 * time.Minute)
	require.Zero(t, Renew(func(url string) bool { return url == low }))
	require.Equal(t, 1, Renew(all), "the other quality is not running")
	sweep(time.Now().Add(299 * time.Second))
	require.Equal(t, stateStart, prod.state)
	require.Zero(t, maxed.Load())

	// ending the browsers leaves the player alone, and the source it needs
	isPlayer := func(cons core.Consumer) bool { return cons == core.Consumer(player) }
	stopped, kept = StopAll(all, isPlayer)
	require.Zero(t, stopped)
	require.Equal(t, 1, kept)
	require.EqualValues(t, 1, browser.stops.Load())
	require.Zero(t, player.stops.Load())
	require.Equal(t, []core.Consumer{player}, stream.consumers)
	require.Equal(t, stateStart, prod.state)
	require.True(t, prod.watched())

	// the browser finds out, and that must not end the player either
	stream.RemoveConsumer(browser)
	sweep(time.Now().Add(time.Minute))
	require.Equal(t, stateStart, prod.state)

	// without a player there is nobody to wait for
	stream.RemoveConsumer(player)
	require.NoError(t, stream.AddConsumer(newViewer()))
	stopped, kept = StopAll(all, isPlayer)
	require.Equal(t, 1, stopped)
	require.Zero(t, kept)
	require.Equal(t, stateNone, prod.state)
	require.Zero(t, Renew(all))
}

type fakeStandIn struct {
	fakeCamera
	left []time.Duration
}

func (s *fakeStandIn) Left(shown time.Duration) {
	s.left = append(s.left, shown)
}

// After the limit the viewers get something else, without being disconnected.
func TestBatteryStandIn(t *testing.T) {
	source := func(codec string) fakeCamera {
		return fakeCamera{
			Connection: core.Connection{Medias: []*core.Media{{
				Kind: core.KindVideo, Direction: core.DirectionRecvonly,
				Codecs: []*core.Codec{{Name: codec, ClockRate: 90000}},
			}}},
			stopped: make(chan struct{}),
		}
	}
	ended := func(camera *fakeCamera) bool {
		select {
		case <-camera.stopped:
			return true
		default:
			return false
		}
	}

	var dials, maxed, refusals atomic.Int32
	var standIn *fakeStandIn
	var hold atomic.Bool
	standInCodec := core.CodecH264

	const camera = "fakebattery:camera"
	HandleFunc("fakebattery", func(url string) (core.Producer, error) {
		if hold.Load() {
			refusal := &fakeStandIn{fakeCamera: source(core.CodecH264)}
			if refusals.Add(1) == 1 {
				standIn = refusal
			}
			return refusal, nil
		}
		dials.Add(1)
		conn := source(core.CodecH264)
		return &conn, nil
	})
	batteryOf = func(url string) Battery {
		return Battery{Linger: 10 * time.Second, Max: 5 * time.Minute}
	}
	onMax = func(url string) StandIn {
		maxed.Add(1)
		standIn = &fakeStandIn{fakeCamera: source(standInCodec)}
		return standIn
	}
	before := streams
	streams = map[string]*Stream{}
	defer func() { batteryOf, onMax, streams = nil, nil, before }()

	all := func(url string) bool { return url == camera }
	limit := func() { sweep(time.Now().Add(301 * time.Second)) }

	stream, err := New(camera, camera)
	require.NoError(t, err)
	prod := stream.producers[0]
	first, second := newViewer(), newViewer()
	require.NoError(t, stream.AddConsumer(first))
	require.NoError(t, stream.AddConsumer(second))
	conn := prod.conn.(*fakeCamera)

	// the camera stops, the viewers stay
	limit()
	require.True(t, ended(conn))
	require.Same(t, standIn, prod.conn)
	require.Equal(t, stateStart, prod.state)
	require.Len(t, stream.consumers, 2)
	require.Zero(t, first.stops.Load())

	// and get what the stand-in sends
	require.Len(t, standIn.Receivers, 1)
	standIn.Receivers[0].WriteRTP(&core.Packet{Payload: []byte{1}})
	require.Equal(t, 1, first.Senders[0].Packets)
	require.Equal(t, 1, second.Senders[0].Packets)

	// that costs no battery, so it may go on; there is no time to start again
	sweep(time.Now().Add(24 * time.Hour))
	require.EqualValues(t, 1, maxed.Load())
	require.Same(t, standIn, prod.conn)
	require.Zero(t, Renew(all))

	// whoever comes now sees the same
	third := newViewer()
	require.NoError(t, stream.AddConsumer(third))
	require.EqualValues(t, 1, dials.Load())
	require.Len(t, standIn.Receivers, 1)

	// the camera comes back to all of them
	require.Equal(t, 1, Resume(all))
	require.Eventually(t, func() bool {
		prod.mu.Lock()
		defer prod.mu.Unlock()
		return prod.standIn() == nil
	}, time.Second, 5*time.Millisecond)
	require.EqualValues(t, 2, dials.Load())
	require.True(t, ended(&standIn.fakeCamera))
	require.Empty(t, standIn.left, "nobody has left")
	conn = prod.conn.(*fakeCamera)
	conn.Receivers[0].WriteRTP(&core.Packet{Payload: []byte{1}})
	require.Equal(t, 2, first.Senders[0].Packets)
	require.Zero(t, first.stops.Load())
	require.Zero(t, Resume(all), "it is running")
	sweep(time.Now().Add(299 * time.Second))
	require.False(t, ended(conn), "the time has started again")

	// the last viewer to leave ends the stand-in, at once
	limit()
	require.EqualValues(t, 2, maxed.Load())
	stream.RemoveConsumer(first)
	stream.RemoveConsumer(second)
	require.Equal(t, stateStart, prod.state)
	stream.RemoveConsumer(third)
	require.Equal(t, stateNone, prod.state)
	require.True(t, ended(&standIn.fakeCamera))
	require.Len(t, standIn.left, 1)
	require.Less(t, standIn.left[0], time.Minute)

	// the source may refuse to run at all, and give a stand-in right away
	hold.Store(true)
	require.NoError(t, stream.AddConsumer(first))
	require.Same(t, standIn, prod.conn)
	require.Equal(t, 1, Resume(all))
	require.Eventually(t, func() bool { return refusals.Load() == 2 }, time.Second, 5*time.Millisecond)
	prod.mu.Lock()
	require.Same(t, standIn, prod.conn, "it still refuses")
	prod.mu.Unlock()
	hold.Store(false)

	// the source has stopped already, so the viewers can stay where they are
	first.stops.Store(0)
	stopped, _ := StopAll(all, nil)
	require.Zero(t, stopped)
	require.Zero(t, first.stops.Load())
	require.Equal(t, stateStart, prod.state)
	require.Equal(t, 1, Resume(all))
	require.Eventually(t, func() bool { return !prod.standsIn() }, time.Second, 5*time.Millisecond)
	require.Zero(t, first.stops.Load())

	// the source itself does stop
	stopped, _ = StopAll(all, nil)
	require.Equal(t, 1, stopped)
	require.EqualValues(t, 1, first.stops.Load())
	require.Equal(t, stateNone, prod.state)

	// a stand-in without the right format is no use to anybody
	standInCodec = core.CodecH265
	viewer := newViewer()
	require.NoError(t, stream.AddConsumer(viewer))
	limit()
	require.EqualValues(t, 1, viewer.stops.Load())
	require.Equal(t, stateNone, prod.state)
	require.Empty(t, stream.consumers)
}
