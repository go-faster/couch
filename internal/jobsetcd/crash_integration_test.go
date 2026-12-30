//go:build integration

package jobsetcd

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/planner"
)

const crashPrefix = "COUCH_TEST_ETCD_CRASH_PREFIX"

type startBarrier struct{ *Journal }

func (j startBarrier) Save(ctx context.Context, state jobs.Checkpoint) error {
	if err := j.Journal.Save(ctx, state); err != nil {
		return err
	}
	// Hold Start inside the successful write until the parent kills us.
	if state.Shared != nil && len(state.Shared.Deliveries) == 1 && state.Shared.Deliveries[0].Running {
		fmt.Println("start-committed")
		select {}
	}
	return nil
}

// TestEtcdStartWorker runs only in the subprocess owned by TestEtcdCrashDuringStart.
func TestEtcdStartWorker(t *testing.T) {
	prefix := os.Getenv(crashPrefix)
	if prefix == "" {
		t.Skip("subprocess for TestEtcdCrashDuringStart")
	}
	client := testClient(t)
	err := Run(t.Context(), client, prefix, 3, func(ctx context.Context, j *Journal) error {
		s := openShared(t, ctx, startBarrier{j})
		now := time.Now().UTC()
		job, obs := sharedWork(now)
		require.NoError(t, s.Subscribe(ctx, now, job))
		sender := obs.Domain.Nodes["sender"]
		sender.Cached = []planner.Blob{job.Blobs[0].Blob}
		obs.Domain.Nodes["sender"] = sender
		batch, err := s.Reconcile(ctx, now, obs)
		require.NoError(t, err)
		require.Len(t, batch.Preparing, 1)
		_, err = s.Start(ctx, now, batch.Preparing[0], sender.Cached)
		return err
	})
	require.NoError(t, err)
	t.Fatal("worker returned without stopping at the committed start")
}

func TestEtcdCrashDuringStart(t *testing.T) {
	c := testCluster(t)
	cmd := exec.CommandContext(c.ctx, os.Args[0], "-test.run=^TestEtcdStartWorker$")
	cmd.Env = append(os.Environ(), crashPrefix+"="+c.prefix)
	cmd.Stderr = os.Stderr
	stdout, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	scanner := bufio.NewScanner(stdout)
	ready := scanner.Scan() && scanner.Text() == "start-committed"
	// Read the actual holder before killing it, while its lease is still renewed.
	keys, err := c.client.Get(c.ctx, c.prefix+"/election/", clientv3.WithPrefix())
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	require.True(t, ready, "worker did not reach the committed start: %s", scanner.Text())
	require.NoError(t, killErr)
	var exit *exec.ExitError
	require.ErrorAs(t, waitErr, &exit)
	require.NoError(t, c.ctx.Err())
	require.NoError(t, err)
	require.Len(t, keys.Kvs, 1)
	oldEpoch := keys.Kvs[0].CreateRevision

	// No graceful shutdown or explicit revocation. The standby must wait
	// for the dead process's lease to expire before taking ownership.
	standby := c.campaign(t)
	raw, err := c.client.Get(c.ctx, c.prefix+"/checkpoint")
	require.NoError(t, err)
	require.Len(t, raw.Kvs, 1)
	var committed jobs.Checkpoint
	require.NoError(t, json.Unmarshal(raw.Kvs[0].Value, &committed))
	require.NotNil(t, committed.Shared)
	require.Len(t, committed.Shared.Deliveries, 1)
	require.True(t, committed.Shared.Deliveries[0].Running)
	delivery := committed.Shared.Deliveries[0].Delivery

	next := c.leader(t, standby)
	require.Greater(t, next.Epoch(), oldEpoch)
	require.ErrorIs(t, next.CheckCast(c.ctx, oldEpoch, delivery), ErrLeadershipLost)
	s := openShared(t, c.ctx, next.Journal)
	claims, err := s.Checkpoint(c.ctx)
	require.NoError(t, err)
	require.Equal(t, *committed.Shared, claims)
	now := time.Now().UTC()
	_, obs := sharedWork(now)
	sender := obs.Domain.Nodes["sender"]
	sender.Cached = []planner.Blob{delivery.Blob}
	obs.Domain.Nodes["sender"] = sender
	started, err := s.Start(c.ctx, now, delivery, sender.Cached)
	require.NoError(t, err)
	require.False(t, started, "replayed start authorized a second cast")
	batch, err := s.Reconcile(c.ctx, now, obs)
	require.NoError(t, err)
	require.Empty(t, batch.Preparing)
	require.Empty(t, batch.Fetches)
	require.Equal(t, delivery.ExpiresAt, batch.WakeAt)

	// Advance the planner clock without waiting for the cast deadline.
	batch, err = s.Reconcile(c.ctx, delivery.ExpiresAt, obs)
	require.NoError(t, err)
	require.Equal(t, []planner.Delivery{delivery}, batch.Stopped)
	require.Equal(t, []string{"A"}, batch.Expired)
}
