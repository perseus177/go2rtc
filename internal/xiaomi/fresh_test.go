package xiaomi

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

const ec2Source = "xiaomi://1:cn@192.168.1.2?did=77&mac=AABBCCDDEEFF&model=chuangmi.gateway.ipc011&subtype=0"

// fakeCloud replaces the cloud and starts with nothing remembered.
func fakeCloud(t *testing.T, answer func(u *url.URL) (string, error)) (path string) {
	log = zerolog.Nop()
	path = filepath.Join(t.TempDir(), "xiaomi_p2p_cache.json")
	config, ask := app.ConfigPath, askCloud
	app.ConfigPath = filepath.Join(filepath.Dir(path), "go2rtc.yaml")
	askCloud = answer
	reset := func() {
		p2pCacheMu.Lock()
		p2pCache = map[string]*p2pCreds{}
		p2pCacheMu.Unlock()
		cloudDownAt.Store(0)
	}
	reset()
	t.Cleanup(func() {
		app.ConfigPath, askCloud = config, ask
		reset()
	})
	return path
}

func issued(u *url.URL, deviceKey, sign string) string {
	query := u.Query()
	query.Set("device_public", deviceKey)
	query.Set("sign", sign)
	u.RawQuery = query.Encode()
	return u.String()
}

func field(t *testing.T, rawURL, name string) string {
	u, err := url.Parse(rawURL)
	require.NoError(t, err)
	return u.Query().Get(name)
}

var errNoInternet = &url.Error{Op: "Get", URL: "https://x", Err: errors.New("no such host")}

func TestOutage(t *testing.T) {
	sign, calls := "a", 0
	var fail error
	fakeCloud(t, func(u *url.URL) (string, error) {
		calls++
		if fail != nil {
			return "", fail
		}
		return issued(u, "key1", sign), nil
	})
	u, err := url.Parse(ec2Source)
	require.NoError(t, err)

	// Nobody has opened the camera, the renewal alone has the credentials.
	_, err = freshCameraURL(u)
	require.NoError(t, err)
	require.Equal(t, ec2Source, u.String())
	sign = "b"
	_, err = freshCameraURL(u)
	require.NoError(t, err)

	// The first one to notice the outage still gets the camera.
	fail = errNoInternet
	rawURL, age, err := getCameraURL(u)
	require.NoError(t, err)
	require.Positive(t, age)
	require.Equal(t, "b", field(t, rawURL, "sign"))
	require.True(t, cloudDown())

	// From then on nobody waits for the cloud, not even for the wake-up call.
	calls = 0
	_, _, err = getCameraURL(u)
	require.NoError(t, err)
	require.Zero(t, calls)
	require.Nil(t, wakeUpCamera(u))

	// Without a renewal, somebody who opens a camera later finds out.
	cloudDownAt.Store(time.Now().Add(-3 * freshRetry).UnixNano())
	calls = 0
	_, age, err = getCameraURL(u)
	require.NoError(t, err)
	require.Positive(t, age)
	require.Equal(t, 1, calls)
	require.True(t, cloudDown())

	// The renewal finds out that it is over.
	fail, sign = nil, "c"
	_, err = freshCameraURL(u)
	require.NoError(t, err)
	require.False(t, cloudDown())
	rawURL, age, err = getCameraURL(u)
	require.NoError(t, err)
	require.Zero(t, age)
	require.Equal(t, "c", field(t, rawURL, "sign"))
}

func TestRefusalIsNoOutage(t *testing.T) {
	fakeCloud(t, func(*url.URL) (string, error) {
		return "", errors.New("xiaomi: cloud issued no P2P credentials")
	})
	u, _ := url.Parse(ec2Source)
	_, _, err := getCameraURL(u)
	require.ErrorContains(t, err, "no P2P credentials")
	require.False(t, cloudDown())
}

func TestSlowCloud(t *testing.T) {
	release := make(chan struct{})
	slow := false
	fakeCloud(t, func(u *url.URL) (string, error) {
		if slow {
			<-release
			return issued(u, "key1", "late"), nil
		}
		return issued(u, "key1", "a"), nil
	})
	u, _ := url.Parse(ec2Source)
	_, err := freshCameraURL(u)
	require.NoError(t, err)

	slow = true
	started := time.Now()
	rawURL, _, err := getCameraURL(u)
	require.NoError(t, err)
	require.Equal(t, "a", field(t, rawURL, "sign"))
	require.Less(t, time.Since(started), freshPatience+2*time.Second)

	// The answer is not lost when it does come.
	close(release)
	require.Eventually(t, func() bool {
		p2pCacheMu.Lock()
		defer p2pCacheMu.Unlock()
		return p2pCache["77"].Query["sign"] == "late"
	}, 2*time.Second, 10*time.Millisecond)
}

func TestSavedWhenTheKeyChanges(t *testing.T) {
	key, sign := "key1", "a"
	path := fakeCloud(t, func(u *url.URL) (string, error) { return issued(u, key, sign), nil })
	u, _ := url.Parse(ec2Source)
	saved := func() string {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		return string(b)
	}

	_, _ = freshCameraURL(u)
	require.Contains(t, saved(), `"sign": "a"`)
	sign = "b"
	_, _ = freshCameraURL(u)
	require.Contains(t, saved(), `"sign": "a"`)
	key, sign = "key2", "c"
	_, _ = freshCameraURL(u)
	require.Contains(t, saved(), `"sign": "c"`)

	p2pCache["77"].saved = time.Now().Add(-freshSave)
	sign = "d"
	_, _ = freshCameraURL(u)
	require.Contains(t, saved(), `"sign": "d"`)
}

func TestRenewAsksOncePerGateway(t *testing.T) {
	var asked []string
	fakeCloud(t, func(u *url.URL) (string, error) {
		asked = append(asked, u.Query().Get("did"))
		return issued(u, "key1", "a"), nil
	})
	streams.HandleFunc("xiaomi", nil)
	for name, source := range map[string]string{
		"hd": ec2Source, "low": ec2Source + "&x=1",
		"mains": "xiaomi://1:cn@192.168.1.3?did=88&model=chuangmi.camera.ipc019",
	} {
		_, err := streams.New(name, source)
		require.NoError(t, err)
	}
	renewP2P()
	require.Equal(t, []string{"77"}, asked)
}
