package main

import (
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
)

func TestFallbackResponsesShareRate(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		limiter := rate.NewLimiter(10, 4)
		start := time.Now()
		for _, data := range []string{"abcd", "efghij"} {
			recorder := httptest.NewRecorder()
			response := &pacedResponse{ResponseWriter: recorder, ctx: t.Context(), limiter: limiter}
			n, err := response.Write([]byte(data))
			require.NoError(t, err)
			require.Equal(t, len(data), n)
			require.Equal(t, data, recorder.Body.String())
		}
		require.Equal(t, 600*time.Millisecond, time.Since(start))
	})
}
