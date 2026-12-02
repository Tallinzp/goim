// Package testmongo gives tests a MongoDB database.
//
// Tests that need MongoDB run only when GOIM_MONGO_URI is set: on the dev
// machine `make test-mongo-local` starts a one-node replica set (one mongod
// process, no Docker) and sets it. Without it they are skipped, so `make test`
// needs no MongoDB. Each DB call returns a fresh database, dropped when the
// test ends.
package testmongo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Real reports whether tests run against a real mongod (GOIM_MONGO_URI is set).
func Real() bool { return os.Getenv("GOIM_MONGO_URI") != "" }

// Require skips t when GOIM_MONGO_URI is unset.
func Require(t testing.TB) {
	t.Helper()
	if !Real() {
		t.Skip("needs a real mongod: set GOIM_MONGO_URI (make test-mongo-local)")
	}
}

// DB returns a database that no other test uses, named t_<12 hex>. It is
// dropped and its client disconnected when the test ends.
func DB(t testing.TB) *mongo.Database {
	t.Helper()
	Require(t)
	uri := os.Getenv("GOIM_MONGO_URI")
	c, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("test MongoDB at %s (make test-mongo-local): %v", uri, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Ping(ctx, nil); err != nil {
		_ = c.Disconnect(context.Background())
		t.Fatalf("test MongoDB not reachable at %s (make test-mongo-local): %v", uri, err)
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	db := c.Database("t_" + hex.EncodeToString(b))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = db.Drop(ctx)
		_ = c.Disconnect(ctx)
	})
	return db
}
