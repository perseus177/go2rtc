package xiaomi

import (
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/rtsp"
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
		func(rawURL string) streams.StandIn {
			key, did, mac := pauseKey(rawURL)
			holdCamera(key, time.Now())

			// The format is read by the Home Assistant integration.
			log.Info().Msgf("xiaomi: limit did=%s mac=%s after=%.0fs", did, mac, battery.Max.Seconds())

			return insteadOf(rawURL, standInLimit)
		},
	)

	api.HandleFunc("api/xiaomi/stop", apiStop)
	api.HandleFunc("api/xiaomi/allow", apiAllow)
	api.HandleFunc("api/xiaomi/card", apiCard)
	api.HandleFunc("api/xiaomi/card/clip", apiCardClip)
}

// insteadOf is newStandIn for the streams package, which can't tell a nil *standIn
// from a real one.
func insteadOf(rawURL, why string) streams.StandIn {
	if standIn := newStandIn(rawURL, why); standIn != nil {
		return standIn
	}
	return nil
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

// apiAllow lets one camera be opened again at once, and does so for viewers who
// have been told that the time is up. If the camera is running already, its time
// starts again: whoever asks now gets as much of it as the first viewer.
func apiAllow(w http.ResponseWriter, r *http.Request) {
	mac := postedMac(w, r)
	if mac == "" {
		return
	}
	allowed := allowCamera(mac)
	renewed := streams.Renew(sameCamera(mac))
	resumed := streams.Resume(sameCamera(mac))
	log.Debug().Msgf(
		"xiaomi: viewing allowed for mac=%s, %d pause(s) ended, %d stream(s) renewed, %d resumed",
		url.QueryEscape(mac), allowed, renewed, resumed,
	)
	api.ResponseJSON(w, map[string]int{"allowed": allowed, "renewed": renewed})
}

// apiStop stops one camera, whoever watches it. The viewers are told so. With
// keep=players the camera goes on for external players, if there are any.
func apiStop(w http.ResponseWriter, r *http.Request) {
	mac := postedMac(w, r)
	if mac == "" {
		return
	}
	var keep func(cons core.Consumer) bool
	if r.URL.Query().Get("keep") == "players" {
		keep = externalPlayer
	}
	stopped, kept := streams.StopAll(sameCamera(mac), keep, func(rawURL string) streams.StandIn {
		return insteadOf(rawURL, standInStopped)
	})
	log.Debug().Msgf(
		"xiaomi: stop requested for mac=%s, %d stream(s) ended, %d player(s) kept",
		url.QueryEscape(mac), stopped, kept,
	)
	api.ResponseJSON(w, map[string]int{"stopped": stopped, "kept": kept})
}

// externalPlayer is a viewer that takes the stream over RTSP from another
// machine, for example Kodi on a TV. Those of Home Assistant come over WebRTC, or
// over RTSP from this machine.
func externalPlayer(cons core.Consumer) bool {
	conn, ok := cons.(*rtsp.Conn)
	if !ok {
		return false
	}
	remote, err := netip.ParseAddrPort(conn.Connection.RemoteAddr)
	if err != nil {
		return false
	}
	ip := remote.Addr().Unmap().WithZone("")
	if ip.IsLoopback() {
		return false
	}
	own, err := net.InterfaceAddrs()
	if err != nil {
		return false
	}
	for _, addr := range own {
		if prefix, err := netip.ParsePrefix(addr.String()); err == nil && prefix.Addr().Unmap() == ip {
			return false
		}
	}
	return true
}

// gatewayBusy is true when the gateway did not answer in time. That happens now
// and then, mostly shortly after a previous stream, and the next try works. The
// camera has not been asked for anything yet.
func gatewayBusy(err error) bool {
	text := err.Error()
	return strings.HasPrefix(text, "tutk: connect:") || strings.HasPrefix(text, "tutk: login:")
}
