package msgstore

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Decision 3: a re-run's cause comes from the error that ended the run before it.
func TestRetryCause(t *testing.T) {
	wc := mongo.CommandError{Code: 112, Labels: []string{"TransientTransactionError"}}
	other := mongo.CommandError{Code: 251, Labels: []string{"TransientTransactionError"}}
	for name, c := range map[string]struct {
		err  error
		want string
	}{
		"write conflict":         {wc, RetryWriteConflict},
		"wrapped write conflict": {fmt.Errorf("x: %w", wc), RetryWriteConflict},
		"other code":             {other, RetryOther},
		"commit failed":          {nil, RetryOther},
	} {
		if got := retryCause(c.err); got != c.want {
			t.Errorf("%s: retryCause = %q, want %q", name, got, c.want)
		}
	}
}

// Decision 2: the monitor counts a second commitTransaction in the same run, not the first.
func TestCommandMonitorCountsRepeatedCommits(t *testing.T) {
	var got []string
	tl := &txnTally{op: OpSend, hook: func(op, cause string) { got = append(got, op+"/"+cause) }, run: 1}
	ctx := context.WithValue(context.Background(), tallyKey{}, tl)
	commit := &event.CommandStartedEvent{CommandName: "commitTransaction"}
	onCommandStarted(ctx, commit)                                            // first commit of run 1: nothing
	onCommandStarted(ctx, &event.CommandStartedEvent{CommandName: "insert"}) // other commands: ignored
	onCommandStarted(ctx, commit)                                            // repeated: one commit_unknown
	tl.run = 2
	onCommandStarted(ctx, commit)                  // first commit of run 2: nothing
	onCommandStarted(context.Background(), commit) // no tally: nothing, no panic
	if want := []string{"send/commit_unknown"}; !reflect.DeepEqual(got, want) {
		t.Errorf("hook calls = %v, want %v", got, want)
	}
}

// The monitor sees the real driver's commit through the context.
func TestRunTxnSeesOneCommit(t *testing.T) {
	s, log := newCountingStore(t)
	sess, err := s.msgs.Database().Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(context.Background())
	var tl *txnTally
	_, err = s.runTxn(context.Background(), sess, OpSend, func(ctx context.Context) (any, error) {
		tl = tallyFrom(ctx)
		_, err := s.msgs.InsertOne(ctx, bson.D{{Key: "conv", Value: "t:1"}, {Key: "seq", Value: int64(1)}})
		return nil, err
	})
	if err != nil {
		t.Fatal(err)
	}
	if tl == nil || tl.run != 1 || tl.commitRun != 1 {
		t.Fatalf("tally = %+v, want run 1 and commitRun 1", tl)
	}
	if c := log.counts(); len(c) != 0 {
		t.Errorf("retries = %v, want none", c)
	}
}

// holdConflict makes a write conflict for do: it holds a transaction that
// updates conv's head, starts do in a goroutine, waits for the first write
// conflict (10 s cap), and commits.
func holdConflict(t *testing.T, s *Store, log *retryLog, conv string, do func()) {
	t.Helper()
	ctx := context.Background()
	sess, err := s.msgs.Database().Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(ctx)
	if err := sess.StartTransaction(); err != nil {
		t.Fatal(err)
	}
	sctx := mongo.NewSessionContext(ctx, sess)
	if _, err := s.msgs.UpdateOne(sctx, bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: 0}},
		bson.D{{Key: "$set", Value: bson.D{{Key: "hold", Value: 1}}}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { defer close(done); do() }()
	seen := true
	select {
	case <-log.firstConflict():
	case <-time.After(10 * time.Second):
		seen = false
	}
	if err := sess.CommitTransaction(ctx); err != nil {
		t.Fatalf("holder commit: %v", err)
	}
	<-done
	if !seen {
		t.Fatal("no write conflict seen in 10s")
	}
}

// Review Focus 1: a run that ends in a write conflict is counted, by op.
func TestSendCountsAWriteConflict(t *testing.T) {
	s, log := newCountingStore(t)
	conv, a, _ := single(t)
	send(t, s, conv, a, []byte("x"))
	var res SendResult
	var err error
	holdConflict(t, s, log, conv, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		res, err = s.Send(ctx, SendReq{AppID: "app", From: a, Conv: conv, Cmid: uid(), Body: []byte("y")})
	})
	if err != nil || res.Seq != 2 {
		t.Fatalf("Send = %+v, %v; want seq 2", res, err)
	}
	if n := log.counts()["send/write_conflict"]; n < 1 {
		t.Errorf("send/write_conflict = %d, counts %v", n, log.counts())
	}
	log.checkKeys(t)
}

func TestGroupCountsAWriteConflict(t *testing.T) {
	s, log := newCountingStore(t)
	conv := group(t)
	a, b := uid(), uid()
	putGroupHead(t, s, conv, map[string]int64{a: 0})
	var res GroupResult
	var err error
	holdConflict(t, s, log, conv, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		res, err = s.Group(ctx, GroupReq{AppID: "app", Actor: a, ActorDev: "d", Op: clientpb.GroupOp_GROUP_OP_ADD, Conv: conv, UIDs: []string{b}})
	})
	if err != nil || res.Seq != 1 {
		t.Fatalf("Group = %+v, %v; want seq 1", res, err)
	}
	if n := log.counts()["group/write_conflict"]; n < 1 {
		t.Errorf("group/write_conflict = %d, counts %v", n, log.counts())
	}
	log.checkKeys(t)
}

// BenchmarkSendMonitor measures what the command monitor costs a Send.
func BenchmarkSendMonitor(b *testing.B) {
	if os.Getenv("GOIM_MONGO_URI") == "" {
		b.Skip("needs a real mongod: set GOIM_MONGO_URI")
	}
	body := make([]byte, 100)
	for name, mk := range map[string]func(testing.TB) *Store{
		"off": newStore,
		"on":  func(t testing.TB) *Store { return newMonitoredStore(t, DefaultConfig()) },
	} {
		b.Run(name, func(b *testing.B) {
			s := mk(b)
			conv, a, _ := single(b)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := s.Send(context.Background(), SendReq{AppID: "app", From: a, Conv: conv, Cmid: uid(), Body: body}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
