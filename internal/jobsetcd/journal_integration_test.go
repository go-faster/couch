//go:build integration

package jobsetcd

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/go-faster/couch/internal/jobs"
	"github.com/go-faster/couch/planner"
)

type cluster struct {
	client *clientv3.Client
	prefix string
	ctx    context.Context
}

func testClient(t *testing.T) *clientv3.Client {
	t.Helper()
	endpoints := os.Getenv("COUCH_TEST_ETCD_ENDPOINTS")
	if endpoints == "" {
		t.Skip("set COUCH_TEST_ETCD_ENDPOINTS to a disposable etcd cluster")
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: strings.Split(endpoints, ","), DialTimeout: 5 * time.Second})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

func testCluster(t *testing.T) cluster {
	t.Helper()
	client := testClient(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	prefix := "/couch-test/" + rand.Text()
	t.Cleanup(func() {
		cancel()
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		_, err := client.Delete(cleanup, prefix+"/", clientv3.WithPrefix())
		require.NoError(t, err)
	})
	return cluster{client: client, prefix: prefix, ctx: ctx}
}

type elected struct {
	*Journal
	term context.Context
}

func (c cluster) campaign(t *testing.T) <-chan elected {
	t.Helper()
	ctx, cancel := context.WithCancel(c.ctx)
	ready := make(chan elected, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, c.client, c.prefix, 5, func(term context.Context, j *Journal) error {
			ready <- elected{Journal: j, term: term}
			<-term.Done()
			cancel()
			return term.Err()
		})
		close(ready)
	}()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-done)
	})
	return ready
}

func (c cluster) leader(t *testing.T, ready <-chan elected) elected {
	t.Helper()
	select {
	case j, ok := <-ready:
		require.True(t, ok, "campaign ended without leadership")
		return j
	case <-c.ctx.Done():
		t.Fatal(c.ctx.Err())
		return elected{}
	}
}

func (c cluster) replace(t *testing.T, old elected) elected {
	t.Helper()
	standby := c.campaign(t)
	key, err := c.client.Get(c.ctx, old.leader)
	require.NoError(t, err)
	require.Len(t, key.Kvs, 1)
	_, err = c.client.Revoke(c.ctx, clientv3.LeaseID(key.Kvs[0].Lease))
	require.NoError(t, err)
	next := c.leader(t, standby)
	require.Greater(t, next.Epoch(), old.Epoch())
	select {
	case <-old.term.Done():
	case <-c.ctx.Done():
		t.Fatal("revocation did not stop the old term")
	}
	return next
}

type lostReply struct {
	*Journal
	drop bool
}

func (j *lostReply) Save(ctx context.Context, state jobs.Checkpoint) error {
	err := j.Journal.Save(ctx, state)
	if err == nil && j.drop {
		j.drop = false
		return errors.New("lost transaction reply")
	}
	return err
}

func TestEtcdTransactions(t *testing.T) {
	c := testCluster(t)
	first := c.leader(t, c.campaign(t))
	w := httptest.NewRecorder()
	first.Guard(http.NotFoundHandler()).ServeHTTP(w, httptest.NewRequestWithContext(c.ctx, http.MethodGet, "/", nil))
	require.Equal(t, http.StatusNotFound, w.Code)
	initial, err := first.Load(c.ctx)
	require.NoError(t, err)
	outcomes := make(chan error, 2)
	for _, owner := range []string{"a", "b"} {
		go func() {
			state := initial
			state.Commit = owner
			outcomes <- first.Save(c.ctx, state)
		}()
	}
	results := []error{<-outcomes, <-outcomes}
	require.ElementsMatch(t, []error{nil, jobs.ErrConflict}, results)
	current, err := first.Load(c.ctx)
	require.NoError(t, err)
	require.Contains(t, []string{"a", "b"}, current.Commit)
	ambiguous := &lostReply{Journal: first.Journal, drop: true}
	calls := 0
	commit, err := jobs.CommitJournal(c.ctx, ambiguous, func(state *jobs.Checkpoint) error {
		calls++
		state.Jobs = append(state.Jobs, jobs.Record{Key: "one"})
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	state, err := first.Load(c.ctx)
	require.NoError(t, err)
	require.Equal(t, commit, state.Commit)
	next := c.replace(t, first)
	require.ErrorIs(t, first.Save(c.ctx, state), ErrLeadershipLost)
	require.ErrorIs(t, next.Save(c.ctx, state), ErrLeadershipLost)
	recovered, err := next.Load(c.ctx)
	require.NoError(t, err)
	require.Equal(t, state.Jobs, recovered.Jobs)
	require.Equal(t, commit, recovered.Commit)
	w = httptest.NewRecorder()
	first.Guard(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("stale handler executed") })).
		ServeHTTP(w, httptest.NewRequestWithContext(c.ctx, http.MethodGet, "/", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code)
}

func TestEtcdCheckpointLimits(t *testing.T) {
	c := testCluster(t)
	j := c.leader(t, c.campaign(t))
	state, err := j.Load(c.ctx)
	require.NoError(t, err)
	require.ErrorContains(t, j.CheckFetch(c.ctx, j.Epoch(), planner.Fetch{}), "missing shared scheduler")
	state.Commit = strings.Repeat("x", maxCheckpointSize)
	require.ErrorIs(t, j.Save(c.ctx, state), errCheckpointSize)
	unchanged, err := j.Load(c.ctx)
	require.NoError(t, err)
	require.Empty(t, unchanged.Commit)
	require.Equal(t, state.Version, unchanged.Version)
	state.Version = j.version(-1)
	require.ErrorContains(t, j.Save(c.ctx, state), "invalid etcd checkpoint revision")

	for _, invalid := range []string{"{", state.Commit} {
		_, err = c.client.Put(c.ctx, j.key, invalid)
		require.NoError(t, err)
		_, err = j.Load(c.ctx)
		require.Error(t, err)
	}
}

func TestEtcdReelection(t *testing.T) {
	c := testCluster(t)
	ctx, stop := context.WithCancel(c.ctx)
	ready := make(chan elected, 1)
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, c.client, c.prefix, 5, func(term context.Context, j *Journal) error {
			ready <- elected{Journal: j, term: term}
			<-term.Done()
			return term.Err()
		})
		close(ready)
	}()
	t.Cleanup(func() {
		stop()
		require.NoError(t, <-done)
	})
	first := c.leader(t, ready)
	// An operator can remove the election key while the lease is healthy.
	// The watch must stop the old workers before this replica serves again.
	_, err := c.client.Delete(c.ctx, first.leader)
	require.NoError(t, err)
	second := c.leader(t, ready)
	require.ErrorIs(t, first.term.Err(), context.Canceled)
	require.Greater(t, second.Epoch(), first.Epoch())
	require.ErrorIs(t, first.Check(c.ctx), ErrLeadershipLost)
	require.NoError(t, second.Check(c.ctx))
}
