package xiaomi

import (
	"errors"
	"testing"
	"time"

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

func TestLimitPause(t *testing.T) {
	const camera = "xiaomi://1:cn@192.168.1.2?did=9&mac=EE&model=chuangmi.gateway.ipc011"

	now := time.Now()
	key, _, _ := pauseKey(camera)
	setPause(key, now.Add(limitPause), "limit")
	require.EqualError(t, checkPause(camera, now), "xiaomi: limit, next attempt in 1m0s")
	require.NoError(t, checkPause(camera, now.Add(limitPause)))
}

func TestGatewayBusy(t *testing.T) {
	require.True(t, gatewayBusy(errors.New("tutk: connect: i/o timeout")))
	require.True(t, gatewayBusy(errors.New("tutk: login: i/o timeout")))
	require.False(t, gatewayBusy(errors.New("xiaomi: no media: EOF")))
}
