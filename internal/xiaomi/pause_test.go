package xiaomi

import (
	"errors"
	"net"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/rtsp"
	"github.com/AlexxIT/go2rtc/pkg/webrtc"
	"github.com/AlexxIT/go2rtc/pkg/xiaomi/legacy"
	"github.com/stretchr/testify/require"
)

func TestPause(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=1&mac=AA&model=chuangmi.gateway.ipc011"
	const other = "xiaomi://1:cn@192.168.1.2?did=1&mac=BB&model=chuangmi.gateway.ipc011"
	const wired = "xiaomi://1:cn@192.168.1.3?did=2&model=chuangmi.camera.v2"

	silent := &legacy.StartError{Err: errors.New("xiaomi: no media: EOF")}
	gateway := &legacy.StartError{Err: errors.New("xiaomi: start media: tutk: can't send command 1")}
	offline := errors.New("tutk: connect: i/o timeout")

	now := time.Now()
	fail := func(err error) {
		now = now.Add(35 * time.Second)
		notePause(camera, err, now)
	}

	fail(silent)
	fail(silent)
	require.NoError(t, checkPause(camera, now))

	// not the camera's fault, so they don't count
	fail(offline)
	fail(gateway)
	require.NoError(t, checkPause(camera, now))

	fail(silent)
	require.EqualError(t, checkPause(camera, now.Add(10*time.Second)),
		"xiaomi: no video from the camera 3 times in a row, next attempt in 50s")
	require.NoError(t, checkPause(other, now))
	require.NoError(t, checkPause(camera, now.Add(time.Minute)))

	// longer every time, up to the maximum
	for _, minutes := range []time.Duration{2, 4, 5, 5} {
		now = now.Add(5 * time.Minute)
		fail(silent)
		require.Error(t, checkPause(camera, now.Add(minutes*time.Minute-time.Second)))
		require.NoError(t, checkPause(camera, now.Add(minutes*time.Minute)))
	}

	// a success clears it
	notePause(camera, nil, now)
	require.NoError(t, checkPause(camera, now))
	fail(silent)
	fail(silent)
	require.NoError(t, checkPause(camera, now))

	// failures far apart are not in a row
	now = now.Add(time.Hour)
	fail(silent)
	require.NoError(t, checkPause(camera, now))

	// a wired camera is never left alone
	for i := 0; i < 5; i++ {
		notePause(wired, silent, now)
	}
	require.NoError(t, checkPause(wired, now))
}

func TestSameCamera(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=1&mac=AABB&model=chuangmi.gateway.ipc011&subtype=1"

	require.True(t, sameCamera("aabb")(camera))
	require.False(t, sameCamera("CCDD")(camera))
	require.False(t, sameCamera("")("rtsp://192.168.1.3/stream"))
	require.False(t, sameCamera("")("xiaomi://1:cn@192.168.1.3?did=2&model=chuangmi.camera.v2"))
}

func TestLimit(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=EE&model=chuangmi.gateway.ipc011"
	const low = camera + "&subtype=1"

	key, _, _ := pauseKey(camera)
	now := time.Now()
	ask := func(url string, after time.Duration) error {
		now = now.Add(after)
		return checkPause(url, now)
	}

	// everybody left at the limit: a minute later it can be opened again
	holdCamera(key, now)
	require.NoError(t, ask(camera, time.Minute))
	require.NoError(t, ask(camera, 0))

	// too early, in any quality
	holdCamera(key, now)
	require.EqualError(t, ask(low, 50*time.Second),
		"xiaomi: the time limit for one viewing was reached, close the camera and open it again in 2m0s, or press Allow viewing")
	require.Error(t, ask(camera, 2*time.Minute-time.Second))
	require.NoError(t, ask(camera, 2*time.Minute+29*time.Second+time.Second))

	// an attempt that was under way does not lift it, whatever its outcome
	holdCamera(key, now)
	notePause(low, nil, now)
	notePause(low, &legacy.StartError{Err: errors.New("xiaomi: no media: EOF")}, now)
	require.Error(t, ask(camera, time.Second))
}

func TestAllow(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=ABCD&model=chuangmi.gateway.ipc011"
	const other = "xiaomi://1:cn@192.168.1.2?did=9&mac=ABCE&model=chuangmi.gateway.ipc011"

	post := func(method, query string) (int, string) {
		w := httptest.NewRecorder()
		apiAllow(w, httptest.NewRequest(method, "/api/xiaomi/allow"+query, nil))
		return w.Code, strings.TrimSpace(w.Body.String())
	}

	now := time.Now()
	for _, url := range []string{camera, other} {
		key, _, _ := pauseKey(url)
		holdCamera(key, now)
		require.Error(t, checkPause(url, now))
	}

	code, body := post("POST", "?mac=abcd")
	require.Equal(t, 200, code)
	require.JSONEq(t, `{"allowed":1,"renewed":0}`, body)
	require.NoError(t, checkPause(camera, now))
	require.Error(t, checkPause(other, now)) // only the one that was asked for

	// a camera that failed several times in a row can be tried at once as well
	for i := 0; i < pauseAfter; i++ {
		notePause(camera, &legacy.StartError{Err: errors.New("xiaomi: no media: EOF")}, now)
	}
	require.Error(t, checkPause(camera, now))
	require.Equal(t, 1, allowCamera("ABCD"))
	require.NoError(t, checkPause(camera, now))
	require.Equal(t, 0, allowCamera("ABCD"))

	code, _ = post("GET", "?mac=abcd")
	require.Equal(t, 405, code)
	code, _ = post("POST", "")
	require.Equal(t, 400, code)
}

// Closing the picture in Home Assistant must not end the one on the TV.
func TestExternalPlayer(t *testing.T) {
	over := func(remote string) core.Consumer {
		return &rtsp.Conn{Connection: core.Connection{RemoteAddr: remote}}
	}

	require.True(t, externalPlayer(over("203.0.113.7:39586")))
	require.True(t, externalPlayer(over("[2001:db8::7]:39586")))

	// Home Assistant itself, by whatever address of this machine
	require.False(t, externalPlayer(over("127.0.0.1:39586")))
	require.False(t, externalPlayer(over("[::1]:39586")))
	require.False(t, externalPlayer(over("[::ffff:127.0.0.1]:39586")))
	own, err := net.InterfaceAddrs()
	require.NoError(t, err)
	for _, addr := range own {
		ip := netip.MustParsePrefix(addr.String()).Addr()
		require.False(t, externalPlayer(over(netip.AddrPortFrom(ip, 39586).String())), ip)
	}

	// a browser is never one, and neither is what can't be told
	require.False(t, externalPlayer(&webrtc.Conn{Connection: core.Connection{RemoteAddr: "203.0.113.7:39586"}}))
	require.False(t, externalPlayer(over("")))
}

// Viewers left open never get the camera back, but whoever closes them waits
// five minutes at most.
func TestLimitViewerLeftOpen(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=FF&model=chuangmi.gateway.ipc011"
	key, _, _ := pauseKey(camera)

	viewers := map[string]func(try int) time.Duration{
		"card": func(int) time.Duration { return 15 * time.Second },
		"go2rtc": func(try int) time.Duration {
			switch {
			case try < 5:
				return time.Second
			case try < 10:
				return 5 * time.Second
			case try < 20:
				return 10 * time.Second
			}
			return time.Minute
		},
	}
	for name, wait := range viewers {
		now := time.Now()
		holdCamera(key, now)
		for try := 0; try < 1000; try++ {
			now = now.Add(wait(try))
			require.Error(t, checkPause(camera, now), "%s, try %d", name, try)
		}
		require.NoError(t, checkPause(camera, now.Add(limitQuietOpen)), name)
	}

	// Home Assistant waits 10 seconds longer every time, without an end
	now := time.Now()
	holdCamera(key, now)
	started, wait := now, time.Duration(0)
	for {
		wait += 10 * time.Second
		now = now.Add(wait)
		if checkPause(camera, now) == nil {
			break
		}
	}
	require.Equal(t, limitQuietMax, wait)
	require.Greater(t, now.Sub(started), time.Hour)
}

// Whoever has read that the time is up, and closes the picture, can open the
// camera again. A player that can't show the picture can't.
func TestLimitPictureClosed(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=AF&model=chuangmi.gateway.ipc011"
	key, _, _ := pauseKey(camera)
	now := time.Now()

	holdCamera(key, now)
	for i := 0; i < 10; i++ {
		// Kodi opens a stream twice, and closes the first one at once
		viewersLeft(key, 90*time.Millisecond, now)
		now = now.Add(30 * time.Second)
		var limit *limitError
		require.ErrorAs(t, checkPause(camera, now), &limit, "nobody can have read it")
	}

	viewersLeft(key, limitRead, now)
	require.NoError(t, checkPause(camera, now), "a person, with a quick finger")
	require.NoError(t, checkPause(camera, now), "over for good")

	// without a limit there is nothing to end
	viewersLeft(key, time.Hour, now)
	require.NoError(t, checkPause(camera, now))
}

func TestStandIn(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=AF&model=chuangmi.gateway.ipc011"
	defer func() { standInLanguage = "en" }()

	seen := map[string]bool{}
	for _, standInLanguage = range []string{"en", "sk"} {
		for subtype, height := range map[string]uint16{"0": 1080, "1": 720, "2": 1080} {
			for _, why := range []string{standInLimit, standInStopped} {
				standIn := newStandIn(camera+"&subtype="+subtype, why)
				require.NotNil(t, standIn)
				require.Len(t, standIn.pictures, 3)
				for _, frames := range standIn.pictures {
					require.Len(t, frames, 8)
					require.Equal(t, []byte{
						h264.NALUTypeSPS, h264.NALUTypePPS, h264.NALUTypeIFrame,
					}, h264.NALUTypes(frames[0]))
					for _, frame := range frames[1:] {
						require.Equal(t, []byte{h264.NALUTypePFrame}, h264.NALUTypes(frame))
					}
					sps, pps := h264.GetParameterSet(h264.AVCCToCodec(frames[0]).FmtpLine)
					require.Equal(t, height, h264.DecodeSPS(sps).Height())
					require.NotEmpty(t, pps)
					seen[string(frames[0])] = true
				}
			}
		}
	}
	require.Len(t, seen, 16, "4 pictures in 2 languages and 2 sizes")

	standInLanguage = "xx"
	require.NotNil(t, newStandIn(camera, standInLimit), "in English")
	require.Nil(t, newStandIn(camera, "no such picture"))
	require.Nil(t, insteadOf("xiaomi://1:cn@192.168.1.3?did=2&model=chuangmi.camera.v2", standInLimit))
	require.Nil(t, splitFrames([]byte("\x00\x00\x00\x09short")))
}

func TestStandInPlays(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=AF&model=chuangmi.gateway.ipc011"
	standIn := newStandIn(camera, standInLimit)

	var mu sync.Mutex
	got := map[string][]*core.Packet{}
	for _, media := range standIn.Medias {
		track, err := standIn.GetTrack(media, media.Codecs[0])
		require.NoError(t, err)
		track.Input = func(packet *core.Packet) {
			mu.Lock()
			got[track.Codec.Name] = append(got[track.Codec.Name], packet)
			mu.Unlock()
		}
	}

	done := make(chan error, 1)
	go func() { done <- standIn.Start() }()
	time.Sleep(800 * time.Millisecond)
	standIn.Say(streams.StandInStarting)
	time.Sleep(500 * time.Millisecond)
	require.NoError(t, standIn.Stop())
	require.NoError(t, standIn.Stop())
	require.Error(t, <-done)

	video, audio := got[core.CodecH264], got[core.CodecPCMA]
	off, starting := standIn.pictures[streams.StandInOff], standIn.pictures[streams.StandInStarting]
	require.GreaterOrEqual(t, len(video), 3)
	require.Equal(t, off[0], video[0].Payload)
	require.Equal(t, off[1], video[1].Payload)
	require.InDelta(t, 45000, video[1].Timestamp-video[0].Timestamp, 9000)
	// something new does not have to wait for its turn
	require.Equal(t, starting[0], video[2].Payload)
	require.InDelta(t, 72000, video[2].Timestamp-video[0].Timestamp, 9000)

	require.InDelta(t, 31, len(audio), 4)
	for i, packet := range audio {
		require.Len(t, packet.Payload, audioPacket)
		require.EqualValues(t, audioPacket*i, packet.Timestamp-audio[0].Timestamp)
	}
}

func TestGatewayBusy(t *testing.T) {
	require.True(t, gatewayBusy(errors.New("tutk: connect: i/o timeout")))
	require.True(t, gatewayBusy(errors.New("tutk: login: i/o timeout")))
	require.False(t, gatewayBusy(errors.New("xiaomi: no media: EOF")))
}
