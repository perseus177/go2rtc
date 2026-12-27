package xiaomi

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseReply(t *testing.T) {
	res, err := parseReply([]byte(`{"code":0,"message":"ok","result":{"ret":0}}`))
	require.NoError(t, err)
	require.Equal(t, `{"ret":0}`, string(res))

	// null is a result, some calls have nothing more to say
	res, err = parseReply([]byte(`{"code":0,"message":"ok","result":null}`))
	require.NoError(t, err)
	require.Equal(t, "null", string(res))

	_, err = parseReply([]byte(`{"code":-2,"message":"device offline"}`))
	require.EqualError(t, err, "xiaomi: device offline")

	const reply = `{"code":0,"error":{"code":-9999,"message":"user ack timeout"},"id":1}`
	_, err = parseReply([]byte(reply))
	require.EqualError(t, err, "xiaomi: no result: "+reply)
}
