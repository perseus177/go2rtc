package legacy

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h264/annexb"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	"github.com/AlexxIT/go2rtc/pkg/tutk"
	"github.com/pion/rtp"
)

func Dial(rawURL string) (*Producer, error) {
	client, err := NewClient(rawURL)
	if err != nil {
		return nil, err
	}

	u, _ := url.Parse(rawURL)
	query := u.Query()

	started := time.Now()
	err = client.StartMedia(query.Get("subtype"), "")
	client.step("start", time.Since(started))
	if err != nil {
		// Some of the start commands may have been delivered already.
		abort(client)
		return nil, &StartError{
			Err:      fmt.Errorf("xiaomi: start media: %w", err),
			Messages: client.Messages(),
			Steps:    client.steps,
		}
	}

	started = time.Now()
	medias, err := probe(client)
	client.step("video", time.Since(started))
	if err != nil {
		// StartMedia has already woken the camera; without a stop it would
		// stay up after a failed probe.
		abort(client)
		return nil, &StartError{Err: err, Messages: client.Messages(), Steps: client.steps}
	}

	c := &Producer{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "xiaomi/legacy",
			Protocol:   "tutk+udp",
			RemoteAddr: client.RemoteAddr().String(),
			UserAgent:  client.Version(),
			Medias:     medias,
			Transport:  client,
		},
		client: client,
	}
	return c, nil
}

// StartError is a failed start, with what the gateway said in the meantime and
// how long each step took.
type StartError struct {
	Err      error
	Messages string
	Steps    string
}

func (e *StartError) Error() string {
	return e.Err.Error()
}

func (e *StartError) Unwrap() error {
	return e.Err
}

// abort stops the media and closes a client whose start failed. The deadline
// of the failed step has usually expired by now, and an expired deadline fails
// writes as well, so without a new one the stop would never leave this host.
func abort(client *Client) {
	_ = client.SetDeadline(time.Now().Add(2500 * time.Millisecond))
	_ = client.StopMedia()
	_ = client.Close()
}

type Producer struct {
	core.Connection
	client *Client
}

// Messages is what the gateway has said on its own since the login.
func (c *Producer) Messages() string {
	return c.client.Messages()
}

// Steps says how long each step of opening the camera took.
func (c *Producer) Steps() string {
	return c.client.steps
}

const codecXiaobaiPCMA = 1 // chuangmi.camera.xiaobai

func probe(client *Client) ([]*core.Media, error) {
	_ = client.SetDeadline(time.Now().Add(30 * time.Second))

	var vcodec, acodec *core.Codec
	var videoAt time.Time
	var packets int

	for {
		// 0   5000      codec
		// 2   0000      codec params
		// 4   01        active clients
		// 5   34        unknown const
		// 6   0600      unknown seq(s)
		// 8   80026801  unknown fixed
		// 12  ed8d5c69  time in sec
		// 16  4c03      time in 1/1000
		// 18  0000
		hdr, payload, err := client.ReadPacket()
		if err != nil {
			// Tell a silent camera from one that sends something unusable.
			if packets == 0 {
				return nil, fmt.Errorf("xiaomi: no media: %w", err)
			}
			return nil, fmt.Errorf("xiaomi: no video in %d packets: %w", packets, err)
		}
		packets++

		switch codec := hdr[0]; codec {
		case tutk.CodecH264, tutk.CodecH265:
			if vcodec == nil {
				avcc := annexb.EncodeToAVCC(payload)
				if len(avcc) < 5 {
					continue
				}
				if codec == tutk.CodecH264 {
					if h264.NALUType(avcc) == h264.NALUTypeSPS {
						vcodec = h264.AVCCToCodec(avcc)
					}
				} else {
					if h265.NALUType(avcc) == h265.NALUTypeVPS {
						vcodec = h265.AVCCToCodec(avcc)
					}
				}
			}
		case tutk.CodecPCMA, codecXiaobaiPCMA:
			if acodec == nil {
				acodec = &core.Codec{Name: core.CodecPCMA, ClockRate: 8000}
			}
		case tutk.CodecPCML:
			if acodec == nil {
				acodec = &core.Codec{Name: core.CodecPCML, ClockRate: 8000}
			}
		case tutk.CodecAACLATM:
			if acodec == nil {
				acodec = aac.ADTSToCodec(payload)
				if acodec != nil {
					acodec.PayloadType = core.PayloadTypeRAW
				}
			}
		}

		if vcodec != nil {
			if acodec != nil {
				break
			}
			// Some cameras (IMILAB EC2) send audio only on demand. Don't fail
			// the whole probe just because no audio arrived.
			if videoAt.IsZero() {
				videoAt = time.Now()
			} else if time.Since(videoAt) > 3*time.Second {
				break
			}
		}
	}

	medias := []*core.Media{
		{
			Kind:      core.KindVideo,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{vcodec},
		},
	}
	if acodec != nil {
		medias = append(medias, &core.Media{
			Kind:      core.KindAudio,
			Direction: core.DirectionRecvonly,
			Codecs:    []*core.Codec{acodec},
		})
	}
	return medias, nil
}

func (c *Producer) Protocol() string {
	return "tutk+udp"
}

func (c *Producer) Start() error {
	// The time of the video goes by the clock. With the sound doing the same, both
	// go on where they were when the camera is opened again for the same viewers.
	audioTS := uint32(time.Now().UnixMilli() * 8) // for 8 kHz
	var videoSeq, audioSeq uint16
	var started bool

	for {
		_ = c.client.SetDeadline(time.Now().Add(5 * time.Second))
		hdr, payload, err := c.client.ReadPacket()
		if err != nil {
			return err
		}

		n := len(payload)
		c.Recv += n

		// TODO: rewrite this
		var name string
		var pkt *core.Packet

		switch codec := hdr[0]; codec {
		case tutk.CodecH264, tutk.CodecH265:
			avcc := annexb.EncodeToAVCC(payload)
			if len(avcc) < 5 {
				continue // no picture inside, and nobody down the line expects that
			}
			// Until the first whole picture there is nothing to see. For viewers who
			// have been looking at something else it would be garbage.
			if started = started || hasKeyframe(codec, avcc); !started {
				continue
			}
			pkt = &core.Packet{
				Header: rtp.Header{
					SequenceNumber: videoSeq,
					Timestamp:      core.Now90000(),
				},
				Payload: avcc,
			}
			videoSeq++

			if codec == tutk.CodecH264 {
				name = core.CodecH264
			} else {
				name = core.CodecH265
			}

		case tutk.CodecPCMA, tutk.CodecPCML, codecXiaobaiPCMA:
			pkt = &core.Packet{
				Header: rtp.Header{
					Version:        2,
					Marker:         true,
					SequenceNumber: audioSeq,
					Timestamp:      audioTS,
				},
				Payload: payload,
			}
			audioSeq++

			switch codec {
			case tutk.CodecPCMA, codecXiaobaiPCMA:
				name = core.CodecPCMA
				audioTS += uint32(n)
			case tutk.CodecPCML:
				name = core.CodecPCML
				audioTS += uint32(n / 2) // because 16bit
			}

		case tutk.CodecAACLATM:
			pkt = &core.Packet{
				Header: rtp.Header{
					SequenceNumber: audioSeq,
					Timestamp:      audioTS,
				},
				Payload: payload,
			}
			audioSeq++

			name = core.CodecAAC
			audioTS += 1024
		}

		for _, recv := range c.Receivers {
			if recv.Codec.Name == name {
				recv.WriteRTP(pkt)
				break
			}
		}
	}
}

// hasKeyframe looks for a whole picture. The data can be damaged.
func hasKeyframe(codec byte, avcc []byte) bool {
	for len(avcc) > 4 {
		if codec == tutk.CodecH264 {
			if h264.NALUType(avcc) == h264.NALUTypeIFrame {
				return true
			}
		} else {
			switch h265.NALUType(avcc) {
			case h265.NALUTypeIFrame, h265.NALUTypeIFrame2, h265.NALUTypeIFrame3:
				return true
			}
		}

		size := int64(binary.BigEndian.Uint32(avcc)) + 4
		if size == 4 || size > int64(len(avcc)) {
			break
		}
		avcc = avcc[size:]
	}
	return false
}

func (c *Producer) Stop() error {
	// Close the connection in any case, but don't hide a failed stop: it can
	// leave a battery camera streaming with nobody watching.
	return errors.Join(c.client.StopMedia(), c.Connection.Stop())
}
