package streams

import (
	"slices"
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
	// Max ends the source for everybody after this long. A viewer can't be
	// trusted to leave: one was seen to go on receiving for more than an hour
	// after its page had hidden the picture.
	Max time.Duration
}

// StandIn is a source that viewers get instead of the one they asked for, while
// that one is not to run. Without it their player would go on showing the last
// picture, as if nothing had happened.
type StandIn interface {
	core.Producer
	// Say changes what the viewers are told.
	Say(news StandInNews)
	// Left is called when the last viewer has gone, with how long it was shown.
	Left(shown time.Duration)
}

// StandInNews is what there is to say about the source.
type StandInNews int32

const (
	StandInOff      StandInNews = iota // it does not run, as from the beginning
	StandInStarting                    // it is being opened again
	StandInFailed                      // that did not work
)

var (
	batteryOf func(url string) Battery
	onMax     func(url string) StandIn
	sweepOnce sync.Once
)

// HandleBattery sets how to tell battery sources, and what to do when one of
// them has reached its Max. The viewers get what max returns; with nil, they are
// disconnected.
func HandleBattery(of func(url string) Battery, max func(url string) StandIn) {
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

	if p.state != stateStart || p.standIn() != nil {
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
			running := prod.state == stateStart && prod.standIn() == nil
			tooLong := running && battery.Max > 0 && now.Sub(prod.startedAt) >= battery.Max
			idle := running && !prod.idleAt.IsZero() && now.Sub(prod.idleAt) >= battery.Linger
			prod.mu.Unlock()

			if tooLong {
				if standIn := onMax(prod.url); standIn == nil || !prod.standBy(standIn) {
					stream.Stop(nil)
				}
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

// Running is true when a matching source runs, or is being opened.
func Running(match func(url string) bool) bool {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			if !match(prod.url) {
				continue
			}
			if !prod.lockUnlessDialling() {
				return true
			}
			running := prod.state == stateStart && prod.standIn() == nil
			prod.mu.Unlock()

			if running {
				return true
			}
		}
	}
	return false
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
	// The time of a source that is being opened has not started yet.
	if !p.lockUnlessDialling() {
		return false
	}
	defer p.mu.Unlock()

	if p.state != stateStart || p.standIn() != nil {
		return false
	}
	p.startedAt = time.Now()
	return true
}

// lockUnlessDialling gives up on a source that is being opened, because that can
// take half a minute. In all other cases the lock is held for a moment only.
func (p *Producer) lockUnlessDialling() bool {
	for try := 0; !p.mu.TryLock(); try++ {
		if try == 20 {
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	return true
}

// standIn is what the viewers get at the moment instead of the source, or nil.
// The lock must be held.
func (p *Producer) standIn() StandIn {
	standIn, _ := p.conn.(StandIn)
	return standIn
}

// standBy ends the source, but not its viewers: they get the stand-in. A source
// that is being opened ends as soon as it is open. It returns false when a viewer
// would be left without a picture or sound.
func (p *Producer) standBy(standIn StandIn) bool {
	if !p.lockUnlessDialling() {
		p.stopping.Store(&standIn)
		return true
	}
	defer p.mu.Unlock()

	return p.tryStandBy(standIn)
}

// standByIfAsked is for a source that has just been dialled, see standBy. The lock
// must be held.
func (p *Producer) standByIfAsked() bool {
	standIn := p.stopping.Swap(nil)
	return standIn != nil && p.tryStandBy(*standIn)
}

// tryStandBy is standBy with the lock held.
func (p *Producer) tryStandBy(standIn StandIn) bool {
	if p.state != stateStart || !p.watched() || len(p.senders) > 0 {
		return false
	}
	for _, receiver := range p.receivers {
		if !provides(standIn, receiver.Codec) {
			return false
		}
	}

	log.Debug().Msgf("[streams] stop producer url=%s", p.url)
	p.swap(standIn)
	return true
}

func provides(prod core.Producer, codec *core.Codec) bool {
	for _, media := range prod.GetMedias() {
		if media.Direction == core.DirectionRecvonly && media.MatchCodec(codec) != nil {
			return true
		}
	}
	return false
}

// swap goes on with another connection, as if the source had just started. The
// lock must be held.
func (p *Producer) swap(conn core.Producer) {
	p.workerID++ // the previous connection ends on purpose
	if err := p.replace(conn); err != nil {
		log.Warn().Err(err).Msg("[streams] stop producer failed")
	}
	p.startedAt = time.Now()
	p.idleAt = time.Time{}

	go p.worker(conn, p.workerID)
}

const (
	resumeNone int32 = iota
	resumeWanted
	resumeDropped // the source has been stopped again meanwhile
)

// Resume opens matching sources again whose viewers have been given a stand-in,
// and returns how many there are. The viewers keep the stand-in until then.
func Resume(match func(url string) bool) (n int) {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			if !match(prod.url) {
				continue
			}
			if prod.stopping.Swap(nil) != nil {
				n++ // still being opened, and may go on now
				continue
			}
			if !prod.standing.Load() {
				continue
			}
			n++
			if !prod.resuming.CompareAndSwap(resumeDropped, resumeWanted) &&
				prod.resuming.CompareAndSwap(resumeNone, resumeWanted) {
				go prod.resume()
			}
		}
	}
	return
}

func (p *Producer) resume() {
	// Held while dialling, like everywhere else: whoever comes in the meantime
	// has to wait for this connection, and must not open a second one.
	p.mu.Lock()
	defer p.mu.Unlock()

	standIn := p.standIn()
	if p.state != stateStart || standIn == nil {
		p.resuming.Store(resumeNone)
		return
	}

	standIn.Say(StandInStarting)
	conn, err := GetProducer(p.url)
	wanted := p.resuming.Swap(resumeNone) == resumeWanted
	if err != nil {
		log.Debug().Msgf("[streams] resume: %s", err)
		if wanted {
			standIn.Say(StandInFailed)
		} else {
			standIn.Say(StandInOff)
		}
		return
	}
	if _, refused := conn.(StandIn); refused || !wanted {
		if err = conn.Stop(); err != nil {
			log.Warn().Err(err).Msg("[streams] stop producer failed")
		}
		standIn.Say(StandInOff)
		return
	}

	log.Debug().Msgf("[streams] start producer url=%s", p.url)
	p.swap(conn)
}

// StopAll ends all matching sources, and returns how many of them were running.
// Viewers for whom keep is true may go on, and their source with them; kept is
// how many there were. A nil keep spares nobody.
//
// The viewers get what standIn returns. A browser takes several seconds to find
// out that it has been disconnected, and somebody who opens the source again
// meanwhile would have to wait for that. With nil they are disconnected.
func StopAll(
	match func(url string) bool, keep func(cons core.Consumer) bool, standIn func(url string) StandIn,
) (stopped, kept int) {
	for _, stream := range allStreams() {
		for _, prod := range stream.producers {
			if !match(prod.url) {
				continue
			}
			if prod.standing.Load() {
				// Stopped already. If it is being opened again, that is off.
				prod.resuming.CompareAndSwap(resumeWanted, resumeDropped)
				continue
			}
			if standIn != nil && !stream.keeps(keep) {
				if conn := standIn(prod.url); conn != nil && prod.standBy(conn) {
					stopped++
					break
				}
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

// keeps is true if there are viewers for whom keep is.
func (s *Stream) keeps(keep func(cons core.Consumer) bool) bool {
	if keep == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.ContainsFunc(s.consumers, keep)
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
