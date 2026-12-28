package xiaomi

import (
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/streams"
)

// initBattery applies the limits from the config (seconds, 0 is off) to the
// cameras that sleep, and to no other source.
func initBattery(linger, max int) {
	battery := streams.Battery{
		Linger: time.Duration(linger) * time.Second,
		Max:    time.Duration(max) * time.Second,
	}

	streams.HandleBattery(
		func(rawURL string) streams.Battery {
			if key, _, _ := pauseKey(rawURL); key != "" {
				return battery
			}
			return streams.Battery{}
		},
		func(rawURL string) {
			key, did, mac := pauseKey(rawURL)
			holdCamera(key, time.Now())

			// The format is read by the Home Assistant integration.
			log.Info().Msgf("xiaomi: limit did=%s mac=%s after=%.0fs", did, mac, battery.Max.Seconds())
		},
	)

	api.HandleFunc("api/xiaomi/stop", apiStop)
	api.HandleFunc("api/xiaomi/allow", apiAllow)
}

// sameCamera matches every quality of the camera.
func sameCamera(mac string) func(rawURL string) bool {
	return func(rawURL string) bool {
		if !strings.HasPrefix(rawURL, "xiaomi:") {
			return false
		}
		_, _, other := pauseKey(rawURL)
		return other != "" && strings.EqualFold(other, mac)
	}
}

// stopOtherQualities ends what only lingers after a switch of quality. The
// gateway should not have to serve the old one next to the new one.
func stopOtherQualities(rawURL string) {
	_, _, mac := pauseKey(rawURL)
	if mac == "" {
		return
	}
	match := sameCamera(mac)
	streams.StopIdle(func(other string) bool {
		return other != rawURL && match(other)
	})
}

// postedMac is the camera a request is about. Without one the request has been
// answered already.
func postedMac(w http.ResponseWriter, r *http.Request) string {
	if r.Method != "POST" {
		http.Error(w, "", http.StatusMethodNotAllowed)
		return ""
	}
	mac := r.URL.Query().Get("mac")
	if mac == "" {
		http.Error(w, "mac is empty", http.StatusBadRequest)
	}
	return mac
}

// apiAllow lets one camera be opened again at once.
func apiAllow(w http.ResponseWriter, r *http.Request) {
	mac := postedMac(w, r)
	if mac == "" {
		return
	}
	n := allowCamera(mac)
	log.Debug().Msgf("xiaomi: viewing allowed for mac=%s, %d pause(s) ended", url.QueryEscape(mac), n)
	api.ResponseJSON(w, map[string]int{"allowed": n})
}

// apiStop ends all streams of one camera, whoever watches them.
func apiStop(w http.ResponseWriter, r *http.Request) {
	mac := postedMac(w, r)
	if mac == "" {
		return
	}
	n := streams.StopAll(sameCamera(mac))
	log.Debug().Msgf("xiaomi: stop requested for mac=%s, %d stream(s) running", url.QueryEscape(mac), n)
	api.ResponseJSON(w, map[string]int{"stopped": n})
}

// gatewayBusy is true when the gateway did not answer in time. That happens now
// and then, mostly shortly after a previous stream, and the next try works. The
// camera has not been asked for anything yet.
func gatewayBusy(err error) bool {
	text := err.Error()
	return strings.HasPrefix(text, "tutk: connect:") || strings.HasPrefix(text, "tutk: login:")
}
