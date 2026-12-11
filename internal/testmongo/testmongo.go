// Package testmongo gives tests a MongoDB database.
//
// Tests that need MongoDB run only when GOIM_MONGO_URI is set: on the dev
// machine `make test-mongo-local` starts a one-node replica set (one mongod
// process, no Docker) and sets it. Without it they are skipped, so `make test`
// needs no MongoDB. Each DB call returns a fresh database, dropped when the
// test ends.
//
// `make test-mongo-cluster-local` runs the same tests on a local sharded
// cluster (two shards, a config server set and mongos): GOIM_MONGO_URI names
// the mongos and GOIM_MONGO_SHARDED is 1, so tests of the sharded layout run
// (Sharded) and can spread a collection's chunks over both shards
// (SpreadChunks).
package testmongo

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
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

// Sharded reports whether GOIM_MONGO_URI names a mongos (GOIM_MONGO_SHARDED=1).
func Sharded() bool { return os.Getenv("GOIM_MONGO_SHARDED") == "1" }

// SpreadChunks puts chunks of <db>.msgs and <db>.uconv (both sharded) on
// both shards. When every chunk of a collection is on one shard, it splits
// at the middle (msgs: {conv: "s:"}, the bound between group and one-to-one
// IDs; uconv: {_id: NumberLong(0)}, the middle of the hashed range), unless
// that is already a chunk bound, and moves the chunk that starts there to
// the other shard. A collection whose chunks are already on both shards is
// left as it is, so a second call changes nothing.
func SpreadChunks(ctx context.Context, c *mongo.Client, db string) error {
	shards, err := shardNames(ctx, c)
	if err != nil {
		return fmt.Errorf("testmongo: spread: %w", err)
	}
	for _, x := range []struct {
		coll   string
		middle bson.D
	}{
		{"msgs", bson.D{{Key: "conv", Value: "s:"}}},
		{"uconv", bson.D{{Key: "_id", Value: int64(0)}}},
	} {
		if err := spread(ctx, c, db+"."+x.coll, x.middle, shards); err != nil {
			return fmt.Errorf("testmongo: spread %s: %w", x.coll, err)
		}
	}
	return nil
}

func spread(ctx context.Context, c *mongo.Client, ns string, middle bson.D, shards []string) error {
	var coll struct {
		UUID bson.Binary `bson:"uuid"`
	}
	err := c.Database("config").Collection("collections").FindOne(ctx, bson.D{{Key: "_id", Value: ns}}).Decode(&coll)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return errors.New("not sharded")
	} else if err != nil {
		return err
	}
	cur, err := c.Database("config").Collection("chunks").Find(ctx, bson.D{{Key: "uuid", Value: coll.UUID}})
	if err != nil {
		return err
	}
	var chunks []struct {
		Shard string `bson:"shard"`
		Min   bson.D `bson:"min"`
	}
	if err := cur.All(ctx, &chunks); err != nil {
		return err
	}
	if len(chunks) == 0 {
		return errors.New("no chunks")
	}
	owner, bound := chunks[0].Shard, false
	for _, ch := range chunks {
		if ch.Shard != owner {
			return nil // on both shards already
		}
		bound = bound || reflect.DeepEqual(ch.Min, middle)
	}
	other := ""
	for _, s := range shards {
		if s != owner {
			other = s
			break
		}
	}
	if other == "" {
		return fmt.Errorf("no shard other than %s", owner)
	}
	admin := c.Database("admin")
	if !bound {
		if err := admin.RunCommand(ctx, bson.D{{Key: "split", Value: ns}, {Key: "middle", Value: middle}}).Err(); err != nil {
			return fmt.Errorf("split: %w", err)
		}
	}
	err = admin.RunCommand(ctx, bson.D{{Key: "moveRange", Value: ns}, {Key: "min", Value: middle}, {Key: "toShard", Value: other}}).Err()
	if err != nil {
		return fmt.Errorf("moveRange: %w", err)
	}
	return nil
}

// shardNames returns the cluster's shard names (listShards).
func shardNames(ctx context.Context, c *mongo.Client) ([]string, error) {
	var res struct {
		Shards []struct {
			ID string `bson:"_id"`
		} `bson:"shards"`
	}
	if err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "listShards", Value: 1}}).Decode(&res); err != nil {
		return nil, fmt.Errorf("listShards: %w", err)
	}
	names := make([]string, 0, len(res.Shards))
	for _, s := range res.Shards {
		names = append(names, s.ID)
	}
	return names, nil
}
