package xiaomi

import (
	"errors"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
)

// The credentials in p2pcache.go work without the cloud until the gateway
// changes its key, which an IMILAB EC2 gateway does after about an hour and a
// half. They used to be fetched only when somebody opened a camera, so when the
// internet went down they were hours old and worthless. Asking for them
// regularly means that every outage starts with ones that work. The cloud
// answers on its own: neither the gateway nor the camera notices.
const (
	freshRetry    = time.Minute      // while the cloud cannot be reached
	freshPatience = 4 * time.Second  // for the cloud, when there are credentials
	freshSave     = 30 * time.Minute // between writes while the key is the same
)

// cloudDown is set while the last call failed to reach the cloud at all.
var cloudDown atomic.Bool

// askCloud is getCloudCameraURL, replaced in the tests.
var askCloud = getCloudCameraURL

func keepP2PFresh(every time.Duration) {
	if every <= 0 {
		return
	}
	go func() {
		time.Sleep(10 * time.Second) // the streams have to be there
		for {
			renewP2P()
			if cloudDown.Load() {
				time.Sleep(min(freshRetry, every))
			} else {
				time.Sleep(every)
			}
		}
	}()
}

// renewP2P fetches credentials for every gateway with a battery camera.
func renewP2P() {
	seen := map[string]bool{}
	for _, sources := range streams.GetAllSources() {
		for _, source := range sources {
			key, did, _ := pauseKey(source)
			if key == "" || did == "" || seen[did] {
				continue
			}
			u, err := url.Parse(source)
			if err != nil || u.User == nil {
				continue
			}
			seen[did] = true
			if _, err = freshCameraURL(u); err != nil {
				log.Debug().Msgf("xiaomi: did=%s no fresh P2P credentials: %s", did, err)
			}
		}
	}
}

// freshCameraURL asks the cloud, keeps what it issues, and notes whether it could
// be reached. The URL passed in is left alone.
func freshCameraURL(u *url.URL) (string, error) {
	asked := *u
	rawURL, err := askCloud(&asked)

	var netErr *url.Error
	down := errors.As(err, &netErr)
	if cloudDown.Swap(down) != down {
		if down {
			log.Warn().Msg("xiaomi: the cloud cannot be reached, cameras are opened with the P2P credentials it issued last")
		} else {
			log.Info().Msg("xiaomi: the cloud can be reached again")
		}
	}
	if err == nil {
		rememberP2P(u.Query().Get("did"), rawURL)
	}
	return rawURL, err
}

var (
	errCloudDown = errors.New("not reachable")
	errCloudSlow = errors.New("no answer yet")
)

// patientCameraURL is freshCameraURL for somebody who is waiting for the picture
// of a camera we have credentials for.
func patientCameraURL(u *url.URL) (string, error) {
	if cloudDown.Load() {
		return "", errCloudDown
	}

	type answer struct {
		rawURL string
		err    error
	}
	ch := make(chan answer, 1)
	asked := *u
	go func() {
		rawURL, err := freshCameraURL(&asked)
		ch <- answer{rawURL, err}
	}()

	timer := time.NewTimer(freshPatience)
	defer timer.Stop()
	select {
	case a := <-ch:
		return a.rawURL, a.err
	case <-timer.C:
		return "", errCloudSlow
	}
}
