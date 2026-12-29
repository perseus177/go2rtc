package streams

import (
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

// Battery says how to treat a source that runs on a battery. The zero value is
// an ordinary source.
type Battery struct {
	// Linger keeps the source running this long after its last viewer has left.
	// Some players open a stream twice, first to look at it and then to play it;
	// without this the camera would be stopped and started again in between.
	Linger time.Duration
	// Max ends the stream for everybody after this long. A viewer can't be
	// trusted to leave: one was seen to go on receiving for more than an hour
	// after its page had hidden the picture.
	Max time.Duration
}

var (
	batteryOf func(url string) Battery
	onMax     func(url string)
	sweepOnce sync.Once
)

// HandleBattery sets how to tell battery sources, and what to do when one of
// them has reached its Max.
func HandleBattery(of func(url string) Battery, max func(url string)) {
	batteryOf, onMax = of, max
	sweepOnce.Do(func() {
		go func() {
			for now := range time.Tick(time.Second) {
				sweep(now)
			}
		}()
	})
}

// linger postpones the stop of a running source nobody watches any more.
func (p *Producer) linger() bool {
	if batteryOf == nil || batteryOf(p.url).Linger <= 0 {
		return false
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state != stateStart {
		return false
	}
	if p.idleAt.IsZero() {
		p.idleAt = time.Now()
	}
	return true
}

func allStreams() []*Stream {
	streamsMu.Lock()
	defer streamsMu.Unlock()

	// one stream can have several names
	seen := make(map[*Stream]bool, len(streams))
	all := make([]*Stream, 0, len(streams))
	for _, stream := range streams {
		if !seen[stream] {
			seen[stream] = true
			all = append(all, stream)
		}
	}
	return all
}

func sweep(now time.Time) {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			battery := batteryOf(prod.url)
			if battery == (Battery{}) || !prod.mu.TryLock() {
				continue // the lock is held while dialling, nothing to do then
			}
			running := prod.state == stateStart
			tooLong := running && battery.Max > 0 && now.Sub(prod.startedAt) >= battery.Max
			idle := running && !prod.idleAt.IsZero() && now.Sub(prod.idleAt) >= battery.Linger
			prod.mu.Unlock()

			if tooLong {
				onMax(prod.url)
				stream.Stop(nil)
			} else if idle {
				stream.stopIdle(prod)
			}
		}
	}
}

func (s *Stream) stopIdle(prod *Producer) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.pending.Load() == 0 && !prod.watched() {
		prod.stop()
	}
}

// StopIdle stops matching sources that only linger, without waiting any longer.
func StopIdle(match func(url string) bool) {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			if !match(prod.url) || !prod.mu.TryLock() {
				continue
			}
			idle := prod.state == stateStart && !prod.idleAt.IsZero()
			prod.mu.Unlock()

			if idle {
				stream.stopIdle(prod)
			}
		}
	}
}

// Renew gives running matching sources another Max from now, and returns how
// many there were. It is for a person who joins a stream that others have been
// watching for a while, and must not depend on when those came.
func Renew(match func(url string) bool) (n int) {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			if match(prod.url) && prod.renew() {
				n++
			}
		}
	}
	return
}

func (p *Producer) renew() bool {
	// The lock is held for longer only while dialling, and the time of a source
	// that is being opened has not started yet.
	for try := 0; !p.mu.TryLock(); try++ {
		if try == 20 {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	defer p.mu.Unlock()

	if p.state != stateStart {
		return false
	}
	p.startedAt = time.Now()
	return true
}

// StopAll ends all streams with a matching source, and returns how many of them
// were running. Viewers for whom keep is true may go on, and their source with
// them; kept is how many there were. A nil keep spares nobody.
func StopAll(match func(url string) bool, keep func(cons core.Consumer) bool) (stopped, kept int) {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			if !match(prod.url) {
				continue
			}
			running, staying := stream.Stop(keep)
			if running {
				stopped++
			}
			kept += staying
			break
		}
	}
	return
}

// Stop ends the stream for its viewers, the source first. Those for whom keep is
// true stay, and the source only ends when there are none.
func (s *Stream) Stop(keep func(cons core.Consumer) bool) (running bool, kept int) {
	var leaving, staying []core.Consumer

	s.mu.Lock()
	for _, cons := range s.consumers {
		if keep != nil && keep(cons) {
			staying = append(staying, cons)
		} else {
			leaving = append(leaving, cons)
		}
	}
	s.consumers = staying
	if len(staying) == 0 {
		for _, prod := range s.producers {
			if prod.stop() {
				running = true
			}
		}
	}
	s.mu.Unlock()

	// Not under the lock, a viewer that ends removes itself from the stream.
	for _, cons := range leaving {
		_ = cons.Stop()
	}
	return running, len(staying)
}
