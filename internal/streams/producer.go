package streams

import (
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
)

type state byte

const (
	stateNone state = iota
	stateMedias
	stateTracks
	stateStart
	stateExternal
	stateInternal
)

type Producer struct {
	core.Listener

	url      string
	template string

	conn      core.Producer
	receivers []*core.Receiver
	senders   []*core.Receiver

	state    state
	mu       sync.Mutex
	workerID int

	startedAt time.Time
	idleAt    time.Time // since when nobody has been watching

	// These can be used while the lock is held for dialling.
	standing atomic.Bool             // conn is a StandIn
	resuming atomic.Int32            // see Resume
	stopping atomic.Pointer[StandIn] // see standBy
}

const SourceTemplate = "{input}"

func NewProducer(source string) *Producer {
	if strings.Contains(source, SourceTemplate) {
		return &Producer{template: source}
	}

	return &Producer{url: source}
}

func (p *Producer) SetSource(s string) {
	if p.template == "" {
		p.url = s
	} else {
		p.url = strings.Replace(p.template, SourceTemplate, s, 1)
	}
}

func (p *Producer) Dial() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateNone {
		p.stopping.Store(nil) // that was about an earlier attempt
		conn, err := GetProducer(p.url)
		if err != nil {
			return err
		}

		p.conn = conn
		p.standing.Store(p.standIn() != nil)
		p.state = stateMedias
	}

	return nil
}

func (p *Producer) GetMedias() []*core.Media {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conn == nil {
		return nil
	}

	return p.conn.GetMedias()
}

func (p *Producer) GetTrack(media *core.Media, codec *core.Codec) (*core.Receiver, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateNone {
		return nil, errors.New("get track from none state")
	}

	for _, track := range p.receivers {
		if track.Codec == codec {
			return track, nil
		}
	}

	track, err := p.conn.GetTrack(media, codec)
	if err != nil {
		return nil, err
	}

	p.receivers = append(p.receivers, track)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return track, nil
}

func (p *Producer) AddTrack(media *core.Media, codec *core.Codec, track *core.Receiver) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.state == stateNone {
		return errors.New("add track from none state")
	}

	if err := p.conn.(core.Consumer).AddTrack(media, codec, track); err != nil {
		return err
	}

	p.senders = append(p.senders, track)

	if p.state == stateMedias {
		p.state = stateTracks
	}

	return nil
}

func (p *Producer) MarshalJSON() ([]byte, error) {
	if conn := p.conn; conn != nil {
		return json.Marshal(conn)
	}
	info := map[string]string{"url": p.url}
	return json.Marshal(info)
}

// internals

func (p *Producer) start() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.idleAt = time.Time{}

	if p.state != stateTracks {
		return
	}
	p.startedAt = time.Now()

	if p.standIn() == nil {
		log.Debug().Msgf("[streams] start producer url=%s", p.url)
	} else {
		log.Debug().Msgf("[streams] start stand-in url=%s", p.url)
	}

	p.state = stateStart
	p.workerID++

	go p.worker(p.conn, p.workerID)

	p.standByIfAsked()
}

func (p *Producer) worker(conn core.Producer, workerID int) {
	if err := conn.Start(); err != nil {
		p.mu.Lock()
		closed := p.workerID != workerID
		p.mu.Unlock()

		if closed {
			return
		}

		log.Warn().Err(err).Str("url", p.url).Caller().Send()
	}

	p.reconnect(workerID, 0)
}

func (p *Producer) reconnect(workerID, retry int) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.workerID != workerID {
		log.Trace().Msgf("[streams] stop reconnect url=%s", p.url)
		return
	}

	log.Debug().Msgf("[streams] retry=%d to url=%s", retry, p.url)

	conn, err := GetProducer(p.url)
	if err != nil {
		log.Debug().Msgf("[streams] producer=%s", err)

		if p.standByIfAsked() {
			return
		}

		timeout := time.Minute
		if retry < 5 {
			timeout = time.Second
		} else if retry < 10 {
			timeout = time.Second * 5
		} else if retry < 20 {
			timeout = time.Second * 10
		}

		time.AfterFunc(timeout, func() {
			p.reconnect(workerID, retry+1)
		})
		return
	}

	// the previous connection has failed already, there is nothing to learn from its end
	_ = p.replace(conn)

	go p.worker(conn, workerID)

	p.standByIfAsked()
}

// replace moves everybody over to another connection, and ends the previous one.
// The lock must be held.
func (p *Producer) replace(conn core.Producer) error {
	for _, media := range conn.GetMedias() {
		switch media.Direction {
		case core.DirectionRecvonly:
			for i, receiver := range p.receivers {
				codec := media.MatchCodec(receiver.Codec)
				if codec == nil {
					continue
				}

				track, err := conn.GetTrack(media, codec)
				if err != nil {
					continue
				}

				receiver.Replace(track)
				p.receivers[i] = track
				break
			}

		case core.DirectionSendonly:
			for _, sender := range p.senders {
				codec := media.MatchCodec(sender.Codec)
				if codec == nil {
					continue
				}

				_ = conn.(core.Consumer).AddTrack(media, codec, sender)
			}
		}
	}

	// swap connections
	previous := p.conn
	p.conn = conn
	p.standing.Store(p.standIn() != nil)
	// stop previous connection after moving tracks (fix ghost exec/ffmpeg)
	return previous.Stop()
}

// watched is true while somebody takes or sends media.
func (p *Producer) watched() bool {
	for _, track := range p.receivers {
		if len(track.Senders()) > 0 {
			return true
		}
	}
	for _, track := range p.senders {
		if len(track.Senders()) > 0 {
			return true
		}
	}
	return false
}

func (p *Producer) stop() (running bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	switch p.state {
	case stateExternal:
		log.Trace().Msgf("[streams] skip stop external producer")
		return
	case stateNone:
		log.Trace().Msgf("[streams] skip stop none producer")
		return
	case stateStart:
		p.workerID++
		running = true
	}

	if standIn := p.standIn(); standIn == nil {
		log.Debug().Msgf("[streams] stop producer url=%s", p.url)
	} else {
		log.Debug().Msgf("[streams] stop stand-in url=%s", p.url)
		if running {
			standIn.Left(time.Since(p.startedAt))
			running = false // the source itself was not
		}
	}

	if p.conn != nil {
		if err := p.conn.Stop(); err != nil {
			log.Warn().Err(err).Msg("[streams] stop producer failed")
		}
		p.conn = nil
		p.standing.Store(false)
	}

	p.state = stateNone
	p.receivers = nil
	p.senders = nil
	p.idleAt = time.Time{}
	return
}
