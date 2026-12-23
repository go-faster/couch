package main

import (
	"context"
	"io"
	"net/http"

	"golang.org/x/time/rate"
)

type pacedResponse struct {
	http.ResponseWriter
	ctx     context.Context
	limiter *rate.Limiter
}

func (w *pacedResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *pacedResponse) Write(p []byte) (int, error) {
	sent := 0
	for len(p) > 0 {
		size := min(len(p), w.limiter.Burst())
		if err := w.limiter.WaitN(w.ctx, size); err != nil {
			return sent, err
		}
		n, err := w.ResponseWriter.Write(p[:size])
		sent += n
		if err != nil {
			return sent, err
		}
		if n != size {
			return sent, io.ErrShortWrite
		}
		p = p[n:]
	}
	return sent, nil
}
