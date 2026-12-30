package jobsetcd

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
)

// Run campaigns for one authority per prefix. Only the elected replica runs
// serve. It must stop all its workers before returning. A lost session starts
// a new election with a fresh lease and a fresh journal.
func Run(ctx context.Context, client *clientv3.Client, prefix string, ttl int, serve func(context.Context, *Journal) error) error {
	if !strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") || len(prefix) > 256 {
		return errors.New("etcd prefix must be an absolute key prefix without a trailing slash, at most 256 bytes")
	}
	if ttl < 3 || ttl > 60 {
		return errors.New("etcd election TTL must be between 3 and 60 seconds")
	}
	for ctx.Err() == nil {
		err := campaign(ctx, client, prefix, ttl, serve)
		if ctx.Err() != nil {
			return nil
		}
		if !errors.Is(err, ErrLeadershipLost) {
			return err
		}
	}
	return nil
}

func campaign(ctx context.Context, client *clientv3.Client, prefix string, ttl int, serve func(context.Context, *Journal) error) error {
	session, err := concurrency.NewSession(client, concurrency.WithContext(ctx), concurrency.WithTTL(ttl))
	if err != nil {
		return fmt.Errorf("open etcd session: %w", err)
	}
	defer func() {
		session.Orphan()
		revoke, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_, _ = client.Revoke(revoke, session.Lease())
	}()
	election := concurrency.NewElection(session, prefix+"/election")
	if err := election.Campaign(session.Ctx(), rand.Text()); err != nil {
		if session.Ctx().Err() != nil {
			return ErrLeadershipLost
		}
		return fmt.Errorf("campaign for etcd leadership: %w", err)
	}
	term, cancel := context.WithCancel(session.Ctx())
	journal := &Journal{kv: client, leader: election.Key(), key: prefix + "/checkpoint", epoch: election.Rev(), cancel: cancel}
	defer cancel()
	if err := journal.Check(term); err != nil {
		return err
	}
	// A watch also notices an explicit key deletion while the lease is alive.
	watch := client.Watch(term, election.Key(), clientv3.WithRev(election.Rev()+1))
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer cancel()
		for response := range watch {
			if response.Err() != nil || len(response.Events) != 0 {
				return
			}
		}
	}()
	err = serve(term, journal)
	lost := term.Err() != nil
	cancel()
	<-done
	if lost {
		return ErrLeadershipLost
	}
	return err
}
