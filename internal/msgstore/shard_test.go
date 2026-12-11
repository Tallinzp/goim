package msgstore

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/testmongo"
)

// commitCounts holds mongos's transaction commit counters.
type commitCounts struct {
	twoPhase    int64 // twoPhaseCommit.initiated
	singleShard int64 // successful: singleShard + singleWriteShard + readOnly
}

// commitTypes reads serverStatus.transactions.commitTypes on mongos.
func commitTypes(t *testing.T, s *Store) commitCounts {
	t.Helper()
	type counter struct {
		Initiated  int64 `bson:"initiated"`
		Successful int64 `bson:"successful"`
	}
	var status struct {
		Transactions struct {
			CommitTypes map[string]counter `bson:"commitTypes"`
		} `bson:"transactions"`
	}
	err := s.msgs.Database().Client().Database("admin").
		RunCommand(context.Background(), bson.D{{Key: "serverStatus", Value: 1}}).Decode(&status)
	if err != nil {
		t.Fatalf("serverStatus: %v", err)
	}
	ct := status.Transactions.CommitTypes
	if ct == nil {
		t.Fatal("serverStatus has no transactions.commitTypes: not a mongos?")
	}
	return commitCounts{
		twoPhase:    ct["twoPhaseCommit"].Initiated,
		singleShard: ct["singleShard"].Successful + ct["singleWriteShard"].Successful + ct["readOnly"].Successful,
	}
}

// The spec's single-shard transactions, counted by mongos (O5 of the 6a
// review): with msgs spread over both shards, a Send, its resend (a dedup
// hit), a group CREATE and an ADD commit as single-shard transactions.
// Skips unless testmongo.Sharded(). make test-mongo-cluster-local runs one
// package at a time (-p 1) and msgstore has no parallel tests, so the
// counters move only by this test.
func TestTransactionsAreSingleShard(t *testing.T) {
	if !testmongo.Sharded() {
		t.Skip("needs the local sharded cluster (make test-mongo-cluster-local)")
	}
	s := newStore(t)
	ctx := context.Background()
	if err := testmongo.SpreadChunks(ctx, s.msgs.Database().Client(), s.msgs.Database().Name()); err != nil {
		t.Fatalf("SpreadChunks: %v", err)
	}

	// Control: a transaction that writes a group and a one-to-one document
	// (on different shards) commits in two phases, so the counter can fail
	// this test.
	ctl := commitTypes(t, s)
	sess, err := s.msgs.Database().Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(ctx)
	g := group(t)
	one, _, _ := single(t)
	_, err = sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		for _, conv := range []string{g, one} {
			if _, err := s.msgs.InsertOne(ctx, bson.D{{Key: "conv", Value: conv}, {Key: "seq", Value: int64(1)}}); err != nil {
				return nil, err
			}
		}
		return nil, nil
	})
	if err != nil {
		t.Fatalf("control transaction: %v", err)
	}
	if got := commitTypes(t, s).twoPhase - ctl.twoPhase; got != 1 {
		t.Fatalf("control: twoPhaseCommit.initiated rose by %d, want 1", got)
	}

	before := commitTypes(t, s)
	conv, a, b := single(t)
	req := SendReq{AppID: "app", From: a, FromDev: "d-" + a, Conv: conv, Cmid: uid(), Body: []byte("hi")}
	if _, err := s.Send(ctx, req); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if r, err := s.Send(ctx, req); err != nil || !r.Dup {
		t.Fatalf("resend: %+v, %v; want a dedup hit", r, err)
	}
	gr := create(t, s, a, b)
	grp(t, s, GroupReq{Actor: a, Conv: gr.Conv, Op: clientpb.GroupOp_GROUP_OP_ADD, UIDs: []string{uid()}})
	after := commitTypes(t, s)

	if got := after.twoPhase - before.twoPhase; got != 0 {
		t.Errorf("twoPhaseCommit.initiated rose by %d, want 0", got)
	}
	if got := after.singleShard - before.singleShard; got < 4 {
		t.Errorf("single-shard commits rose by %d, want >= 4", got)
	}
}
