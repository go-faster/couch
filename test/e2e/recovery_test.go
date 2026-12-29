//go:build integration

package e2e

import (
	"context"
	"strings"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-faster/couch/internal/jobs"
)

func (s *scenario) restartPreparation() {
	s.t.Helper()
	// Use a disposable tag so the original fixture remains available.
	tag := s.lab.endpoint + "/sample:recovery"
	mustCommand(s.t, "docker", "tag", s.lab.endpoint+"/sample:latest", tag)
	cleanupCommand(s.t, "docker", "image", "rm", tag)
	fixture := s.lab.pushFixture(s.t, tag, "recovery", s.lab.receivers)
	require.NotEmpty(s.t, fixture.manifest.Layers)
	s.startRegistryProxy("COUCH_TEST_HOLD_DIGEST=" + fixture.manifest.Layers[0].Digest.String())
	want := strings.Replace(fixture.image, s.lab.origin, s.origin, 1)
	daemon := s.startDaemon("daemon", "4s", "24", "45s", false)
	var ids []string
	for _, r := range s.lab.receivers {
		ids = append(ids, r.id)
	}
	job := s.submitImage(s.origin+"/sample:recovery", ids, true)
	waitFor(s.t, 15*time.Second, "held layer request", func(ctx context.Context) (bool, error) {
		_, err := nodeCommand(ctx, s.lab.sender, "curl", "--silent", "--fail", "http://"+s.origin+"/held")
		return err == nil, err
	})
	saved := s.journalRecord(job)
	require.Equal(s.t, jobs.Preparing, saved.Status.Phase)
	require.Equal(s.t, want, saved.Status.ResolvedImage)
	require.Nil(s.t, saved.Attempt)
	require.NoError(s.t, daemon.stop("KILL"))

	// Move the tag while the daemon is offline. The replacement deliberately
	// prints a different result so the runtime check also distinguishes it.
	container := mustCommand(s.t, "docker", "create", s.lab.endpoint+"/sample:latest")
	cleanupCommand(s.t, "docker", "rm", "-f", container)
	mustCommand(s.t, "docker", "commit", "--change", `CMD ["/bin/sh", "-ec", "echo changed"]`, container, tag)
	replacement := s.lab.pushFixture(s.t, tag, "replacement", s.lab.receivers)
	require.NotEqual(s.t, fixture.image, replacement.image)
	s.startDaemon("recovered", "4s", "24", "45s", false)
	status := s.awaitStatus(job)
	require.Equal(s.t, jobs.Complete, status.Phase, "%+v", status)
	require.Equal(s.t, want, status.ResolvedImage)
	require.Equal(s.t, saved.Status.Request, status.Request)
	require.Len(s.t, status.Attempts, 2)
	require.Equal(s.t, jobs.Interrupted, status.Attempts[0].Phase)
	require.Equal(s.t, jobs.Complete, status.Attempts[1].Phase)
	require.Equal(s.t, 2, s.journalRecord(job).Runs)
	s.runImageRef(want)
}
