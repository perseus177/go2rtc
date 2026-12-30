package xiaomi

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/legacy"
)

// The gateway serves one client at a time. Whoever wants to see the camera live
// goes first: the SD card can wait, and what is being read from it is dropped.

type cardReader struct {
	cancel context.CancelFunc
	done   chan struct{}
}

var (
	cardReaders   = map[string]*cardReader{} // by did
	cardReadersMu sync.Mutex
)

var errCardBusy = errors.New("the gateway is busy with another recording")

// takeCard reserves the gateway for reading its card.
func takeCard(ctx context.Context, did string) (context.Context, func(), error) {
	cardReadersMu.Lock()
	defer cardReadersMu.Unlock()

	if cardReaders[did] != nil {
		return nil, nil, errCardBusy
	}
	ctx, cancel := context.WithCancel(ctx)
	reader := &cardReader{cancel: cancel, done: make(chan struct{})}
	cardReaders[did] = reader

	return ctx, func() {
		cancel()
		cardReadersMu.Lock()
		delete(cardReaders, did)
		cardReadersMu.Unlock()
		close(reader.done)
	}, nil
}

// leaveCard ends the reading of the card for somebody who wants the live video.
func leaveCard(rawURL string) {
	_, did, _ := pauseKey(rawURL)

	cardReadersMu.Lock()
	reader := cardReaders[did]
	cardReadersMu.Unlock()

	if reader == nil {
		return
	}
	reader.cancel()
	select {
	case <-reader.done:
	case <-time.After(3 * time.Second):
	}
}

// cameraURL is the source of the camera, whatever the quality.
func cameraURL(mac string) string {
	match := sameCamera(mac)
	for _, sources := range streams.GetAllSources() {
		for _, source := range sources {
			if match(source) {
				return source
			}
		}
	}
	return ""
}

// readCard runs read with the address of the gateway once nobody else needs it,
// and answers the request if that does not work out.
func readCard(w http.ResponseWriter, r *http.Request, read func(ctx context.Context, rawURL string) error) {
	mac := r.URL.Query().Get("mac")
	source := cameraURL(mac)
	if mac == "" || source == "" {
		http.Error(w, "no such camera", http.StatusNotFound)
		return
	}

	match := sameCamera(mac)
	streams.StopIdle(match)
	if streams.Running(match) {
		http.Error(w, "somebody is watching the camera", http.StatusConflict)
		return
	}

	_, did, _ := pauseKey(source)
	ctx, release, err := takeCard(r.Context(), did)
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	defer release()

	started := time.Now()
	err = func() error {
		u, err := url.Parse(source)
		if err != nil {
			return err
		}
		rawURL, _, err := getCameraURL(u)
		if err != nil {
			return err
		}
		if err = read(ctx, rawURL); err != nil && ctx.Err() == nil && gatewayBusy(err) {
			err = read(ctx, rawURL)
		}
		return err
	}()

	path := r.URL.Path
	switch {
	case err == nil:
		log.Debug().Msgf("xiaomi: %s did=%s after=%.1fs", path, did, time.Since(started).Seconds())
	case r.Context().Err() != nil:
		log.Debug().Msgf("xiaomi: %s did=%s given up after=%.1fs", path, did, time.Since(started).Seconds())
	default:
		log.Warn().Msgf("xiaomi: %s did=%s failed after=%.1fs: %s", path, did, time.Since(started).Seconds(), err)
		code := http.StatusBadGateway
		if errors.Is(err, legacy.ErrNoRecording) {
			code = http.StatusNotFound
		} else if ctx.Err() != nil {
			code = http.StatusConflict
		}
		// Once a video has begun, all there is to do is to break it off, so that
		// nobody takes it for the whole one.
		if w.Header().Get("Content-Type") == mimeMP4 {
			panic(http.ErrAbortHandler)
		}
		http.Error(w, err.Error(), code)
	}
}

const mimeMP4 = "video/mp4"

// apiCard lists the recordings on the card as [start, seconds], both in seconds.
func apiCard(w http.ResponseWriter, r *http.Request) {
	readCard(w, r, func(ctx context.Context, rawURL string) error {
		list, err := legacy.Recordings(ctx, rawURL)
		if err != nil {
			return err
		}
		reply := make([][2]uint32, len(list))
		for i, recording := range list {
			reply[i] = [2]uint32{recording.Start, uint32(recording.Seconds)}
		}
		api.ResponseJSON(w, reply)
		return nil
	})
}

// apiCardClip sends one recording as it is being played.
func apiCardClip(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	start, err1 := strconv.ParseUint(query.Get("start"), 10, 32)
	seconds, err2 := strconv.ParseUint(query.Get("seconds"), 10, 8)
	if err1 != nil || err2 != nil || start == 0 || seconds == 0 {
		http.Error(w, "start or seconds is wrong", http.StatusBadRequest)
		return
	}
	recording := legacy.Recording{Start: uint32(start), Seconds: uint8(seconds)}

	readCard(w, r, func(ctx context.Context, rawURL string) error {
		prod, err := legacy.PlayRecording(ctx, rawURL, recording)
		if err != nil {
			return err
		}

		cons := mp4.NewConsumer([]*core.Media{
			{Kind: core.KindVideo, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecH264}}},
			// Browsers don't play it like this, so it is turned into FLAC.
			{Kind: core.KindAudio, Direction: core.DirectionSendonly, Codecs: []*core.Codec{{Name: core.CodecPCMA}}},
		})
		for _, media := range prod.Medias {
			track, err := prod.GetTrack(media, media.Codecs[0])
			if err == nil {
				err = cons.AddTrack(media, nil, track)
			}
			if err != nil {
				_ = prod.Stop()
				return err
			}
		}

		w.Header().Set("Content-Type", mimeMP4)

		ended := make(chan error, 1)
		go func() {
			err := prod.Start()
			// Let the last pictures through.
			for _, sender := range cons.Senders {
				sender.Close()
				sender.Wait()
			}
			_ = cons.Stop()
			ended <- err
		}()

		_, err = cons.WriteTo(w)
		if err != nil {
			_ = prod.Stop()
		}
		return errors.Join(<-ended, err)
	})
}
