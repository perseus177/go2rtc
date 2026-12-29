package xiaomi

import (
	"bytes"
	"embed"
	"encoding/binary"
	"errors"
	"net/url"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/pion/rtp"
)

// Pictures by language and height, see make.py for what is in them.
//
//go:embed standin/*.bin
var standInFiles embed.FS

// standInLanguage is the one of the text in the picture. English is used when
// there is no picture in it.
var standInLanguage = "en"

const (
	standInFrame = 500 * time.Millisecond // as in make.py
	standInTick  = 40 * time.Millisecond

	audioRate   = 8000
	audioPacket = 320  // samples, as from the camera
	audioSilent = 0xD5 // zero in A-law
)

// standIn is a picture that says why there is no video, with silence. It is what
// the viewers of a camera get after the time limit, while the camera sleeps. The
// formats are those of the camera, so that a player does not notice the change.
type standIn struct {
	core.Connection
	key    string // of the camera, see pauseKey
	frames [][]byte

	done chan struct{}
	stop sync.Once
}

// newStandIn returns nil if there is no picture to show.
func newStandIn(rawURL string) *standIn {
	key, _, _ := pauseKey(rawURL)
	if key == "" {
		return nil
	}

	size := "1080"
	if u, err := url.Parse(rawURL); err == nil && u.Query().Get("subtype") == "1" {
		size = "720"
	}
	data, err := standInFiles.ReadFile("standin/" + standInLanguage + "-" + size + ".bin")
	if err != nil {
		data, _ = standInFiles.ReadFile("standin/en-" + size + ".bin")
	}
	frames := splitFrames(data)
	if len(frames) == 0 {
		return nil
	}

	return &standIn{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "standin", // the Home Assistant integration looks for this
			Medias: []*core.Media{
				{
					Kind:      core.KindVideo,
					Direction: core.DirectionRecvonly,
					Codecs:    []*core.Codec{h264.AVCCToCodec(frames[0])},
				},
				{
					Kind:      core.KindAudio,
					Direction: core.DirectionRecvonly,
					Codecs:    []*core.Codec{{Name: core.CodecPCMA, ClockRate: audioRate}},
				},
			},
		},
		key:    key,
		frames: frames,
		done:   make(chan struct{}),
	}
}

// splitFrames undoes pack from make.py.
func splitFrames(data []byte) (frames [][]byte) {
	for len(data) >= 4 {
		size := int(binary.BigEndian.Uint32(data))
		data = data[4:]
		if size == 0 || size > len(data) {
			return nil
		}
		frames = append(frames, data[:size])
		data = data[size:]
	}
	return
}

func (s *standIn) Start() error {
	ticker := time.NewTicker(standInTick)
	defer ticker.Stop()

	started := time.Now()
	// The sound of the camera goes by the clock as well, so it goes on from there.
	audioStart := audioClock(started)

	var frame int
	var sent int64 // samples
	for {
		elapsed := time.Since(started)

		if due := int(elapsed / standInFrame); due >= frame {
			// Never more than one at a time, even if this has been held up.
			s.write(core.CodecH264, rtp.Header{
				SequenceNumber: uint16(frame),
				Timestamp:      core.Now90000(),
			}, bytes.Clone(s.frames[frame%len(s.frames)]))
			frame++
		}

		due := elapsed.Milliseconds() * audioRate / 1000
		if due-sent > audioRate {
			sent = due - audioPacket
		}
		for ; due-sent >= audioPacket; sent += audioPacket {
			s.write(core.CodecPCMA, rtp.Header{
				Version:        2,
				Marker:         true,
				SequenceNumber: uint16(sent / audioPacket),
				Timestamp:      audioStart + uint32(sent),
			}, bytes.Repeat([]byte{audioSilent}, audioPacket))
		}

		select {
		case <-s.done:
			return errors.New("xiaomi: stand-in stopped")
		case <-ticker.C:
		}
	}
}

func (s *standIn) write(codec string, header rtp.Header, payload []byte) {
	for _, receiver := range s.Receivers {
		if receiver.Codec.Name == codec {
			receiver.WriteRTP(&core.Packet{Header: header, Payload: payload})
			return
		}
	}
}

func (s *standIn) Stop() error {
	s.stop.Do(func() { close(s.done) })
	return s.Connection.Stop()
}

// Left makes the camera available again, see viewersLeft.
func (s *standIn) Left(shown time.Duration) {
	viewersLeft(s.key, shown, time.Now())
}

func audioClock(now time.Time) uint32 {
	return uint32(now.UnixMilli() * audioRate / 1000)
}
