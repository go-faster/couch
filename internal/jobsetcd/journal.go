// Package jobsetcd provides an elected, fenced Couch journal backed by etcd.
package jobsetcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/go-faster/couch/internal/jobs"
)

// Keep one atomic checkpoint below etcd's default request size, including
// room for the transaction envelope and comparisons.
const maxCheckpointSize = 1 << 20

var errCheckpointSize = errors.New("etcd checkpoint exceeds 1 MiB")

// ErrLeadershipLost indicates that this authority can no longer issue work.
var ErrLeadershipLost = errors.New("etcd leadership lost")

// Journal is valid only for the election term that opened it.
type Journal struct {
	kv     clientv3.KV
	key    string
	leader string
	epoch  int64
	cancel context.CancelFunc
}

var _ jobs.Journal = (*Journal)(nil)

// Epoch is the creation revision of the elected lease key.
func (j *Journal) Epoch() int64 { return j.epoch }

func (j *Journal) owner() clientv3.Cmp {
	return clientv3.Compare(clientv3.ModRevision(j.leader), "=", j.epoch)
}

func (j *Journal) lost() error {
	j.cancel()
	return ErrLeadershipLost
}

// Check verifies the current term with a linearizable read. Use it at the
// point of dispatch, not just when receiving a command.
func (j *Journal) Check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	resp, err := j.kv.Txn(ctx).If(j.owner()).Then(clientv3.OpGet(j.leader)).Commit()
	if err != nil {
		return fmt.Errorf("check etcd authority: %w", err)
	}
	if !resp.Succeeded {
		return j.lost()
	}
	return nil
}

func (j *Journal) version(revision int64) string {
	return strconv.FormatInt(j.epoch, 10) + ":" + strconv.FormatInt(revision, 10)
}

// Load reads the checkpoint and validates leadership in one transaction.
func (j *Journal) Load(ctx context.Context) (jobs.Checkpoint, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	resp, err := j.kv.Txn(ctx).If(j.owner()).Then(clientv3.OpGet(j.key)).Commit()
	if err != nil {
		return jobs.Checkpoint{}, fmt.Errorf("load etcd checkpoint: %w", err)
	}
	if !resp.Succeeded {
		return jobs.Checkpoint{}, j.lost()
	}
	var state jobs.Checkpoint
	var revision int64
	if records := resp.Responses[0].GetResponseRange().Kvs; len(records) != 0 {
		if len(records[0].Value) > maxCheckpointSize {
			return jobs.Checkpoint{}, errCheckpointSize
		}
		revision = records[0].ModRevision
		if err := json.Unmarshal(records[0].Value, &state); err != nil {
			return jobs.Checkpoint{}, fmt.Errorf("decode etcd checkpoint: %w", err)
		}
	}
	state.Version = j.version(revision)
	return state, nil
}

// Save fences both the elected owner and the exact snapshot read by the
// caller. The durable checkpoint deliberately has no lease attached.
func (j *Journal) Save(ctx context.Context, state jobs.Checkpoint) error {
	term, version, ok := strings.Cut(state.Version, ":")
	if !ok || term != strconv.FormatInt(j.epoch, 10) {
		return ErrLeadershipLost
	}
	revision, err := strconv.ParseInt(version, 10, 64)
	if err != nil || revision < 0 {
		return errors.New("invalid etcd checkpoint revision")
	}
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("encode etcd checkpoint: %w", err)
	}
	if len(data) > maxCheckpointSize {
		return errCheckpointSize
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	resp, err := j.kv.Txn(ctx).
		If(j.owner(), clientv3.Compare(clientv3.ModRevision(j.key), "=", revision)).
		Then(clientv3.OpPut(j.key, string(data))).
		Else(clientv3.OpGet(j.leader)).Commit()
	if err != nil {
		return fmt.Errorf("save etcd checkpoint: %w", err)
	}
	if !resp.Succeeded {
		owners := resp.Responses[0].GetResponseRange().Kvs
		if len(owners) != 1 || owners[0].ModRevision != j.epoch {
			return j.lost()
		}
		return jobs.ErrConflict
	}
	return nil
}
