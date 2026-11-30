package gortsplib

import (
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/rtp"
	"github.com/stretchr/testify/require"

	"github.com/bluenviron/gortsplib/v4/pkg/base"
	"github.com/bluenviron/gortsplib/v4/pkg/conn"
	"github.com/bluenviron/gortsplib/v4/pkg/description"
	"github.com/bluenviron/gortsplib/v4/pkg/format"
	"github.com/bluenviron/gortsplib/v4/pkg/headers"
)

// TestClientPlayPauseStragglerFrame reproduces servers (seen on MDX/Uniview-OEM
// cameras, "Customer RTSP Server/1.0.0") that send one more interleaved frame
// right after answering PAUSE with 200 OK. The frame was already in flight; the
// session itself pauses and resumes fine. The client must drop it instead of
// tearing the whole session down with ErrClientUnexpectedFrame, so the next PLAY
// on the same session succeeds and media flows again.
func TestClientPlayPauseStragglerFrame(t *testing.T) {
	l, err := net.Listen("tcp", "localhost:8554")
	require.NoError(t, err)
	defer l.Close()

	writeFrames := func(c *conn.Conn) (chan struct{}, chan struct{}) {
		terminate := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			ti := time.NewTicker(50 * time.Millisecond)
			defer ti.Stop()
			for {
				select {
				case <-ti.C:
					err2 := c.WriteInterleavedFrame(&base.InterleavedFrame{
						Channel: 0,
						Payload: testRTPPacketMarshaled,
					}, make([]byte, 1024))
					if err2 != nil {
						return
					}
				case <-terminate:
					return
				}
			}
		}()
		return terminate, done
	}

	serverDone := make(chan struct{})
	defer func() { <-serverDone }()
	go func() {
		defer close(serverDone)

		nconn, err2 := l.Accept()
		require.NoError(t, err2)
		defer nconn.Close()
		c := conn.NewConn(nconn)

		req, err2 := c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Options, req.Method)
		err2 = c.WriteResponse(&base.Response{
			StatusCode: base.StatusOK,
			Header: base.Header{
				"Public": base.HeaderValue{strings.Join([]string{
					string(base.Describe), string(base.Setup), string(base.Play), string(base.Pause),
				}, ", ")},
			},
		})
		require.NoError(t, err2)

		req, err2 = c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Describe, req.Method)
		err2 = c.WriteResponse(&base.Response{
			StatusCode: base.StatusOK,
			Header: base.Header{
				"Content-Type": base.HeaderValue{"application/sdp"},
				"Content-Base": base.HeaderValue{"rtsp://localhost:8554/teststream/"},
			},
			Body: mediasToSDP([]*description.Media{testH264Media}),
		})
		require.NoError(t, err2)

		req, err2 = c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Setup, req.Method)
		var inTH headers.Transport
		require.NoError(t, inTH.Unmarshal(req.Header["Transport"]))
		err2 = c.WriteResponse(&base.Response{
			StatusCode: base.StatusOK,
			Header: base.Header{
				"Transport": headers.Transport{
					Delivery:       deliveryPtr(headers.TransportDeliveryUnicast),
					Protocol:       headers.TransportProtocolTCP,
					InterleavedIDs: inTH.InterleavedIDs,
				}.Marshal(),
			},
		})
		require.NoError(t, err2)

		req, err2 = c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Play, req.Method)
		require.NoError(t, c.WriteResponse(&base.Response{StatusCode: base.StatusOK}))

		terminate, done := writeFrames(c)

		req, err2 = c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Pause, req.Method)
		close(terminate)
		<-done
		require.NoError(t, c.WriteResponse(&base.Response{StatusCode: base.StatusOK}))

		// The straggler: one more frame after the PAUSE response. The camera sends it
		// ~30 ms later; sent back-to-back, the reader would consume it before
		// doPause() turns interleaved frames off and the bug would not show.
		time.Sleep(50 * time.Millisecond)
		require.NoError(t, c.WriteInterleavedFrame(&base.InterleavedFrame{
			Channel: 0,
			Payload: testRTPPacketMarshaled,
		}, make([]byte, 1024)))

		req, err2 = c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Play, req.Method)
		require.NoError(t, c.WriteResponse(&base.Response{StatusCode: base.StatusOK}))

		terminate, done = writeFrames(c)

		req, err2 = c.ReadRequest()
		require.NoError(t, err2)
		require.Equal(t, base.Teardown, req.Method)
		close(terminate)
		<-done
		require.NoError(t, c.WriteResponse(&base.Response{StatusCode: base.StatusOK}))
	}()

	var received atomic.Int32
	v := TransportTCP
	c := Client{Transport: &v}
	err = readAll(&c, "rtsp://localhost:8554/teststream",
		func(_ *description.Media, _ format.Format, _ *rtp.Packet) {
			received.Add(1)
		})
	require.NoError(t, err)
	defer c.Close()

	require.Eventually(t, func() bool { return received.Load() > 0 }, 2*time.Second, 10*time.Millisecond)

	_, err = c.Pause()
	require.NoError(t, err)

	// Give the straggler time to arrive while the client is paused.
	time.Sleep(200 * time.Millisecond)

	before := received.Load()
	_, err = c.Play(nil)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return received.Load() > before }, 2*time.Second, 10*time.Millisecond,
		"no media after resuming the paused session")
}
