package jobsetcd

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestElectionSettings(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"", "/", "jobs", "/jobs/", "/" + strings.Repeat("a", 256)} {
		require.ErrorContains(t, Run(t.Context(), nil, prefix, 5, nil), "prefix")
	}
	for _, ttl := range []int{0, 2, 61} {
		require.ErrorContains(t, Run(t.Context(), nil, "/jobs", ttl, nil), "TTL")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, Run(ctx, nil, "/jobs", 3, nil))
}
