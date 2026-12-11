package testmongo

import (
	"context"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// A transaction commits: the local mongod is a replica set, which
// transactions need (spec, Verification).
func TestReplicaSetRunsATransaction(t *testing.T) {
	db := DB(t)
	ctx := context.Background()
	if err := db.CreateCollection(ctx, "probe"); err != nil {
		t.Fatal(err)
	}
	sess, err := db.Client().StartSession()
	if err != nil {
		t.Fatal(err)
	}
	defer sess.EndSession(ctx)
	_, err = sess.WithTransaction(ctx, func(ctx context.Context) (any, error) {
		return db.Collection("probe").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
	})
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
	err = db.Collection("probe").FindOne(ctx, bson.D{{Key: "_id", Value: 1}}).Err()
	if err == mongo.ErrNoDocuments {
		t.Fatal("the committed document is missing")
	} else if err != nil {
		t.Fatal(err)
	}
}

// Two DB calls in one test give two different database names.
func TestDBNamesAreUnique(t *testing.T) {
	if a, b := DB(t).Name(), DB(t).Name(); a == b {
		t.Fatalf("both databases are named %s", a)
	}
}

// Sharded is true only for GOIM_MONGO_SHARDED=1.
func TestSharded(t *testing.T) {
	for v, want := range map[string]bool{"1": true, "": false, "0": false} {
		t.Setenv("GOIM_MONGO_SHARDED", v)
		if got := Sharded(); got != want {
			t.Errorf("GOIM_MONGO_SHARDED=%q: Sharded() = %v, want %v", v, got, want)
		}
	}
}
