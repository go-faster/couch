package jobs

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJobURLs(t *testing.T) {
	t.Parallel()

	const address = "https://example.test/couch"
	for _, id := range []string{"..", ".", "../other", "a/b", "%2e%2e"} {
		t.Run(id, func(t *testing.T) {
			_, err := JobURL(address, id)
			require.Error(t, err)
			_, err = (Offer{ID: "job", Attempt: id}).JobURL(address)
			require.Error(t, err)
			_, err = (Client{}).Next(t.Context(), address, id, "")
			require.Error(t, err)
		})
	}
	url, err := (Offer{ID: "job", Attempt: "attempt"}).JobURL(address)
	require.NoError(t, err)
	require.Equal(t, address+"/v1/jobs/job/attempts/attempt", url)
}
