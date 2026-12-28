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

// After the time limit the camera stays off until its viewers have let go. One
// that was left open asks again by itself, forever, and would otherwise start
// one round after the other. Players ask less and less often (go2rtc up to every
// minute, Home Assistant 10 seconds later every time), so the silence that
// counts as letting go has to be longer than the last gap.
const (
	limitQuiet     = time.Minute     // when nobody has asked at all since the limit
	limitQuietOpen = 2 * time.Minute // when somebody has
	limitQuietMore = 30 * time.Second
	limitQuietMax  = 5 * time.Minute
)

type pauseState struct {
	failures int
	last     time.Time
	until    time.Time
	reason   string

	quiet time.Duration // set after the time limit: opens after this much silence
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
	key, did, mac := pauseKey(rawURL)

	pausesMu.Lock()
	defer pausesMu.Unlock()

	state := pauses[key]
	if state == nil {
		return nil
	}

	if state.quiet > 0 {
		gap := now.Sub(state.last)
		if gap >= state.quiet {
			delete(pauses, key)
			return nil
		}
		if state.quiet == limitQuiet {
			// The format is read by the Home Assistant integration.
			log.Info().Msgf("xiaomi: hold did=%s mac=%s quiet=%.0fs", did, mac, limitQuietOpen.Seconds())
		}
		state.last = now
		state.quiet = min(max(state.quiet, limitQuietOpen, gap+limitQuietMore), limitQuietMax)
		return fmt.Errorf(
			"xiaomi: the time limit for one viewing was reached, close the camera and open it again in %s, or press Allow viewing",
			state.quiet.Round(time.Second),
		)
	}

	if !now.Before(state.until) {
		return nil
	}
	return fmt.Errorf(
		"xiaomi: %s, next attempt in %s", state.reason, state.until.Sub(now).Round(time.Second),
	)
}

// holdCamera keeps the camera off until its viewers have let go.
func holdCamera(key string, now time.Time) {
	pausesMu.Lock()
	defer pausesMu.Unlock()

	pauses[key] = &pauseState{last: now, quiet: limitQuiet}
}

// allowCamera ends every pause of the camera, whatever the reason. Only a person
// asks for this; a player that was left open does not.
func allowCamera(mac string) (n int) {
	pausesMu.Lock()
	defer pausesMu.Unlock()

	for key := range pauses {
		if _, other, _ := strings.Cut(key, "/"); strings.EqualFold(other, mac) {
			delete(pauses, key)
			n++
		}
	}
	return
}

// notePause counts the outcome of an attempt.
func notePause(rawURL string, err error, now time.Time) {
	key, did, mac := pauseKey(rawURL)
	if key == "" {
		return
	}

	pausesMu.Lock()
	defer pausesMu.Unlock()

	if state := pauses[key]; state != nil && state.quiet > 0 {
		return // the limit was reached while this attempt was under way
	}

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
