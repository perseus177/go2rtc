package xiaomi

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/xiaomi/legacy"
)

// A viewer left open on a battery camera that sends no video asks for it again
// and again, and every attempt tries to wake the camera for half a minute. So
// after a few failures in a row the camera is left alone for a while.
//
// Only a camera that stayed silent counts. When the cloud or the gateway fails,
// the camera has not been bothered, and trying again soon is what helps.
const (
	pauseAfter  = 3 // failures in a row
	pauseFirst  = time.Minute
	pauseMax    = 5 * time.Minute
	pauseForget = 15 * time.Minute // failures this far apart are not in a row
)

type pauseState struct {
	failures int
	last     time.Time
	until    time.Time
	reason   string
}

var (
	pauses   = map[string]*pauseState{} // by did and mac
	pausesMu sync.Mutex
)

func pauseKey(rawURL string) (key, did, mac string) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return
	}
	query := u.Query()
	if !sleeps(query.Get("model")) {
		return
	}
	did, mac = query.Get("did"), query.Get("mac")
	return did + "/" + mac, did, mac
}

// checkPause returns an error while the camera is left alone.
func checkPause(rawURL string, now time.Time) error {
	key, _, _ := pauseKey(rawURL)

	pausesMu.Lock()
	defer pausesMu.Unlock()

	state := pauses[key]
	if state == nil || !now.Before(state.until) {
		return nil
	}
	return fmt.Errorf(
		"xiaomi: %s, next attempt in %s", state.reason, state.until.Sub(now).Round(time.Second),
	)
}

// setPause leaves the camera alone until then.
func setPause(key string, until time.Time, reason string) {
	pausesMu.Lock()
	defer pausesMu.Unlock()

	pauses[key] = &pauseState{until: until, reason: reason}
}

// notePause counts the outcome of an attempt.
func notePause(rawURL string, err error, now time.Time) {
	key, did, mac := pauseKey(rawURL)
	if key == "" {
		return
	}

	pausesMu.Lock()
	defer pausesMu.Unlock()

	if err == nil {
		delete(pauses, key)
		return
	}

	var startErr *legacy.StartError
	if !errors.As(err, &startErr) || !strings.HasPrefix(err.Error(), "xiaomi: no ") {
		return
	}

	state := pauses[key]
	if state == nil || now.Sub(state.last) > pauseForget {
		state = &pauseState{}
		pauses[key] = state
	}
	state.failures++
	state.last = now

	if state.failures < pauseAfter {
		return
	}

	pause := pauseFirst
	for i := pauseAfter; i < state.failures && pause < pauseMax; i++ {
		pause *= 2
	}
	pause = min(pause, pauseMax)
	state.until = now.Add(pause)
	state.reason = fmt.Sprintf("no video from the camera %d times in a row", state.failures)

	// The format is read by the Home Assistant integration.
	log.Debug().Msgf(
		"xiaomi: pause did=%s mac=%s for=%.0fs failures=%d", did, mac, pause.Seconds(), state.failures,
	)
}
