// Transaction retries. Send and Group run their transaction through runTxn,
// which reports each run after the first, and each repeated commit, to
// Config.OnRetry. The hook is the only way out: msgstore imports no
// Prometheus package, the caller decides what to count.
package msgstore

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Operations and causes of a retry, for Config.OnRetry.
const (
	OpSend  = "send"
	OpGroup = "group"

	RetryWriteConflict = "write_conflict"
	RetryDupKey        = "dup_key"
	RetryCommitUnknown = "commit_unknown"
	RetryOther         = "other"
)

// RetryOps and RetryCauses list every value the hook can get.
var (
	RetryOps    = []string{OpSend, OpGroup}
	RetryCauses = []string{RetryWriteConflict, RetryDupKey, RetryCommitUnknown, RetryOther}
)

type tallyKey struct{}

// txnTally counts the runs of one runTxn call. No lock: the callback, the
// commit and the command monitor run on the caller's goroutine, one after
// another.
type txnTally struct {
	op        string
	hook      func(op, cause string)
	run       int // callback runs so far
	commitRun int // the run that last started a commitTransaction
}

func tallyFrom(ctx context.Context) *txnTally {
	tl, _ := ctx.Value(tallyKey{}).(*txnTally)
	return tl
}

// retryCause names why the run before ended: err is that run's error, nil
// when the callback succeeded and the commit failed.
func retryCause(err error) string {
	var se mongo.ServerError
	if errors.As(err, &se) && se.HasErrorCode(112) {
		return RetryWriteConflict
	}
	return RetryOther
}

// runTxn runs fn in a transaction on sess, like sess.WithTransaction, and
// reports every run after the first to the hook.
func (s *Store) runTxn(ctx context.Context, sess *mongo.Session, op string, fn func(context.Context) (any, error)) (any, error) {
	tl := &txnTally{op: op, hook: s.cfg.OnRetry}
	ctx = context.WithValue(ctx, tallyKey{}, tl)
	txn := options.Transaction().
		SetReadConcern(readconcern.Snapshot()).
		SetWriteConcern(writeconcern.Majority())
	var last error
	return sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		tl.run++
		if tl.run > 1 && tl.hook != nil {
			tl.hook(op, retryCause(last))
		}
		res, err := fn(ctx)
		last = err
		return res, err
	}, txn)
}

// onCommandStarted counts a second commitTransaction in the same run: the
// driver repeats a commit whose outcome it does not know.
func onCommandStarted(ctx context.Context, e *event.CommandStartedEvent) {
	if e.CommandName != "commitTransaction" {
		return
	}
	tl := tallyFrom(ctx)
	if tl == nil {
		return
	}
	if tl.commitRun == tl.run && tl.hook != nil {
		tl.hook(tl.op, RetryCommitUnknown)
	}
	tl.commitRun = tl.run
}

// CommandMonitor returns the monitor to install with
// options.Client().SetMonitor. Without it commit_unknown is never counted.
func CommandMonitor() *event.CommandMonitor {
	return &event.CommandMonitor{Started: onCommandStarted}
}
