package gortsplib

import (
	"sync"

	"github.com/bluenviron/gortsplib/v4/pkg/base"
)

type clientReader struct {
	c *Client

	mutex                  sync.Mutex
	allowInterleavedFrames bool

	chResponse chan *base.Response
	chRequest  chan *base.Request
	chError    chan error
}

func (r *clientReader) start() {
	r.chResponse = make(chan *base.Response)
	r.chRequest = make(chan *base.Request)
	r.chError = make(chan error)

	go r.run()
}

func (r *clientReader) setAllowInterleavedFrames(v bool) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.allowInterleavedFrames = v
}

func (r *clientReader) wait() {
	for {
		select {
		case <-r.chError:
			return

		case <-r.chResponse:
		case <-r.chRequest:
		}
	}
}

func (r *clientReader) run() {
	r.chError <- r.runInner()
}

func (r *clientReader) runInner() error {
	for {
		what, err := r.c.conn.Read()
		if err != nil {
			return err
		}

		switch what := what.(type) {
		case *base.Response:
			r.chResponse <- what

		case *base.Request:
			r.chRequest <- what

		case *base.InterleavedFrame:
			r.mutex.Lock()

			if !r.allowInterleavedFrames {
				// Not playing or recording (e.g. right after PAUSE): drop the frame.
				// Some servers (MDX/Uniview-OEM "Customer RTSP Server/1.0.0") send one
				// more frame after answering PAUSE with 200 OK; it was already in flight,
				// and failing here would tear down a session that resumes fine.
				r.mutex.Unlock()
				continue
			}

			if cb, ok := r.c.tcpCallbackByChannel[what.Channel]; ok {
				cb(what.Payload)
			}
			r.mutex.Unlock()
		}
	}
}
