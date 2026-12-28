package xiaomi

import (
	"bytes"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestDevicePassParams(t *testing.T) {
	params, err := devicePassParams("123", []byte{0xab, 0xcd}, "")
	require.NoError(t, err)
	require.JSONEq(t, `{"did":"123","toSignAppData":"abcd"}`, params)

	params, err = devicePassParams("123", []byte{0xab, 0xcd}, "0042")
	require.NoError(t, err)
	require.JSONEq(t, `{"did":"123","toSignAppData":"abcd","pincode":"0042"}`, params)
}

func TestWakeUpOnlySleepers(t *testing.T) {
	u, err := url.Parse("xiaomi://1:cn@192.168.1.2?did=123&model=chuangmi.camera.v2")
	require.NoError(t, err)
	require.Nil(t, wakeUpCamera(u))
}

// The Home Assistant integration parses these lines.
func TestLogOpen(t *testing.T) {
	var buf bytes.Buffer
	log = zerolog.New(zerolog.ConsoleWriter{
		Out: &buf, NoColor: true, PartsOrder: []string{"level", "message"},
	})

	const rawURL = "xiaomi://1:cn@192.168.1.2?did=123&mac=AABBCCDDEEFF&model=chuangmi.gateway.ipc011"

	logOpen(
		rawURL, stageDevice, 31*time.Second, "user ack timeout", `+15.1s 0x0321 {"a":1}`, "connect 0.2s",
		errors.Join(errors.New("one"), errors.New("two")),
	)
	require.Equal(t,
		`WRN xiaomi: open failed did=123 mac=AABBCCDDEEFF stage=device after=31.0s `+
			`wakeup="user ack timeout" messages="+15.1s 0x0321 {\"a\":1}" steps="connect 0.2s" error="one\ntwo"`+"\n",
		buf.String(),
	)

	buf.Reset()
	logOpen(rawURL, stageDevice, 16400*time.Millisecond, "answered 0", "", "", nil)
	require.Equal(t,
		`DBG xiaomi: opened did=123 mac=AABBCCDDEEFF after=16.4s wakeup="answered 0" messages="" steps=""`+"\n",
		buf.String(),
	)

	buf.Reset()
	logWakeUp("123", "AABBCCDDEEFF", 6*time.Second, `no result: {"code":0}`)
	require.Equal(t,
		`DBG xiaomi: wakeup did=123 mac=AABBCCDDEEFF after=6.0s answer="no result: {\"code\":0}"`+"\n",
		buf.String(),
	)
}
