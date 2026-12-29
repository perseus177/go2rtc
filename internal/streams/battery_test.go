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
	stopped, kept := StopAll(all, nil, nil)
	require.Equal(t, 2, stopped)
	require.Zero(t, kept)
	require.Equal(t, stateNone, prod.state)
	require.Equal(t, stateNone, prodLow.state)
	require.EqualValues(t, 1, first.stops.Load())
	stopped, _ = StopAll(all, nil, nil)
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
	stopped, kept = StopAll(all, isPlayer, nil)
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
	stopped, kept = StopAll(all, isPlayer, nil)
	require.Equal(t, 1, stopped)
	require.Zero(t, kept)
	require.Equal(t, stateNone, prod.state)
	require.Zero(t, Renew(all))
}

type fakeStandIn struct {
	fakeCamera
	left []time.Duration
	news atomic.Int32
}

func (s *fakeStandIn) Left(shown time.Duration) {
	s.left = append(s.left, shown)
}

func (s *fakeStandIn) Say(news StandInNews) {
	s.news.Store(int32(news))
}

func (s *fakeStandIn) says(news StandInNews) bool {
	return StandInNews(s.news.Load()) == news
}

// Without the camera its viewers get something else, and are not disconnected.
func TestBatteryStandIn(t *testing.T) {
	source := func(codec string) *fakeCamera {
		return &fakeCamera{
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
	soon := func(condition func() bool, what string) {
		t.Helper()
		require.Eventually(t, condition, 2*time.Second, 2*time.Millisecond, what)
	}

	var dials, maxed atomic.Int32
	var standIn *fakeStandIn // the latest
	var refusal atomic.Pointer[fakeStandIn]
	standInCodec := core.CodecH264
	newStandIn := func(url string) StandIn {
		standIn = &fakeStandIn{fakeCamera: *source(standInCodec)}
		return standIn
	}
	// What opening the camera leads to. It takes until this is known.
	outcome := make(chan string, 1)

	const camera = "fakebattery:camera"
	HandleFunc("fakebattery", func(url string) (core.Producer, error) {
		dials.Add(1)
		switch <-outcome {
		case "refuse":
			conn := &fakeStandIn{fakeCamera: *source(core.CodecH264)}
			refusal.Store(conn)
			return conn, nil
		case "fail":
			return nil, errors.New("no video")
		}
		return source(core.CodecH264), nil
	})
	batteryOf = func(url string) Battery {
		return Battery{Linger: 10 * time.Second, Max: 5 * time.Minute}
	}
	onMax = func(url string) StandIn {
		maxed.Add(1)
		return newStandIn(url)
	}
	before := streams
	streams = map[string]*Stream{}
	defer func() { batteryOf, onMax, streams = nil, nil, before }()

	all := func(url string) bool { return url == camera }
	stop := func() int {
		stopped, _ := StopAll(all, nil, newStandIn)
		return stopped
	}
	limit := func() { sweep(time.Now().Add(301 * time.Second)) }

	stream, err := New(camera, camera)
	require.NoError(t, err)
	prod := stream.producers[0]
	running := func() bool {
		prod.mu.Lock()
		defer prod.mu.Unlock()
		return prod.state == stateStart && prod.standIn() == nil
	}

	first, second := newViewer(), newViewer()
	outcome <- "work"
	require.NoError(t, stream.AddConsumer(first))
	require.NoError(t, stream.AddConsumer(second))
	conn := prod.conn.(*fakeCamera)

	// the camera stops, the viewers stay
	limit()
	require.True(t, ended(conn))
	require.Same(t, standIn, prod.conn)
	require.True(t, standIn.says(StandInOff))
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

	// there is nothing to stop, and nobody has to be disconnected for it
	require.Zero(t, stop())
	require.Same(t, standIn, prod.conn)
	require.Zero(t, first.stops.Load())

	// the camera comes back to all of them, and they know in the meantime
	require.Equal(t, 1, Resume(all))
	soon(func() bool { return standIn.says(StandInStarting) }, "starting")
	require.Equal(t, 1, Resume(all), "impatient")
	outcome <- "work"
	soon(running, "back")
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

	// stopped by hand: the same, only sooner
	require.Equal(t, 1, stop())
	require.True(t, ended(conn))
	require.Same(t, standIn, prod.conn)
	require.Zero(t, first.stops.Load())

	// on, and off again before the camera is up
	require.Equal(t, 1, Resume(all))
	soon(func() bool { return standIn.says(StandInStarting) }, "starting")
	require.Zero(t, stop())
	outcome <- "work"
	soon(func() bool { return standIn.says(StandInOff) }, "off")
	require.False(t, running())
	require.Same(t, standIn, prod.conn)
	require.Zero(t, first.stops.Load())

	// on, off and on again
	dials.Store(0)
	require.Equal(t, 1, Resume(all))
	soon(func() bool { return dials.Load() == 1 }, "dialling")
	require.Zero(t, stop())
	require.Equal(t, 1, Resume(all))
	outcome <- "work"
	soon(running, "back")
	require.EqualValues(t, 1, dials.Load())
	require.Zero(t, first.stops.Load())

	// the camera does not come up
	require.Equal(t, 1, stop())
	require.Equal(t, 1, Resume(all))
	outcome <- "fail"
	soon(func() bool { return standIn.says(StandInFailed) }, "failed")
	require.Equal(t, 1, Resume(all))
	outcome <- "work"
	soon(running, "second try")

	// the last viewer to leave ends the stand-in, at once
	limit()
	require.EqualValues(t, 2, maxed.Load())
	stream.RemoveConsumer(first)
	stream.RemoveConsumer(second)
	require.Equal(t, stateStart, prod.state)
	stream.RemoveConsumer(third)
	require.Equal(t, stateNone, prod.state)
	require.False(t, prod.standing.Load())
	require.True(t, ended(&standIn.fakeCamera))
	require.Len(t, standIn.left, 1)
	require.Less(t, standIn.left[0], time.Minute)

	// the source may refuse to run at all, and give a stand-in right away
	outcome <- "refuse"
	require.NoError(t, stream.AddConsumer(first))
	shown := refusal.Load()
	require.Same(t, shown, prod.conn)
	require.Equal(t, 1, Resume(all))
	outcome <- "refuse"
	soon(func() bool { return refusal.Load() != shown && shown.says(StandInOff) }, "it still refuses")
	stream.RemoveConsumer(first)
	require.Equal(t, stateNone, prod.state)
	require.Len(t, shown.left, 1)

	// stopped while it is opened for the first time
	open := func() chan error {
		dials.Store(0)
		done := make(chan error, 1)
		go func() { done <- stream.AddConsumer(newViewer()) }()
		soon(func() bool { return dials.Load() == 1 }, "dialling")
		return done
	}
	opened := open()
	require.Equal(t, 1, stop())
	outcome <- "work"
	require.NoError(t, <-opened)
	require.False(t, running())
	require.Same(t, standIn, prod.conn)
	require.Len(t, stream.consumers, 1)
	stream.RemoveConsumer(stream.consumers[0])
	require.Equal(t, stateNone, prod.state)

	// and allowed again before it was open
	opened = open()
	require.Equal(t, 1, stop())
	require.Equal(t, 1, Resume(all))
	outcome <- "work"
	require.NoError(t, <-opened)
	require.True(t, running())
	stream.RemoveConsumer(stream.consumers[0])
	sweep(time.Now().Add(11 * time.Second))
	require.Equal(t, stateNone, prod.state)

	// a stand-in without the right format is no use to anybody
	standInCodec = core.CodecH265
	viewer := newViewer()
	outcome <- "work"
	require.NoError(t, stream.AddConsumer(viewer))
	limit()
	require.EqualValues(t, 1, viewer.stops.Load())
	require.Equal(t, stateNone, prod.state)
	require.Empty(t, stream.consumers)
}
