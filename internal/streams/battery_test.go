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
	onMax = func(url string) { maxed.Add(1) }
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
