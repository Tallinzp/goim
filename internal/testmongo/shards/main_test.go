package main

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Tallinzp/goim/internal/msgstore"
	"github.com/Tallinzp/goim/internal/testmongo"
)

// A shard argument is NAME/HOST[,HOST...]; any other form is an error that
// names it.
func TestParseShard(t *testing.T) {
	name, hosts, err := parseShard("s0/127.0.0.1:1,127.0.0.1:2")
	if err != nil || name != "s0" || !reflect.DeepEqual(hosts, []string{"127.0.0.1:1", "127.0.0.1:2"}) {
		t.Errorf(`parseShard("s0/127.0.0.1:1,127.0.0.1:2") = %q, %q, %v`, name, hosts, err)
	}
	for _, arg := range []string{"s0", "/127.0.0.1:1", "s0/", "s0/127.0.0.1:1,"} {
		if _, _, err := parseShard(arg); err == nil || !strings.Contains(err.Error(), arg) {
			t.Errorf("parseShard(%q): error %v, want one naming the argument", arg, err)
		}
	}
}

// On the local cluster: after a store's EnsureIndexes and SpreadChunks in a
// fresh database, info lists 2 shards, both collections, and chunks of each
// collection on each shard; a one-to-one and a group conversation sit on
// different shards.
func TestInfoOnTheLocalCluster(t *testing.T) {
	if !testmongo.Sharded() {
		t.Skip("needs the local sharded cluster (make test-mongo-cluster-local)")
	}
	db := testmongo.DB(t)
	c := db.Client()
	ctx := context.Background()
	if err := msgstore.New(db, msgstore.DefaultConfig()).EnsureIndexes(ctx); err != nil {
		t.Fatalf("EnsureIndexes: %v", err)
	}
	before, err := readInfo(ctx, c, db.Name())
	if err != nil {
		t.Fatalf("info before spread: %v", err)
	}
	t.Logf("chunks before spread: msgs %v, uconv %v", before.Collections["msgs"].Chunks, before.Collections["uconv"].Chunks)
	if err := testmongo.SpreadChunks(ctx, c, db.Name()); err != nil {
		t.Fatalf("SpreadChunks: %v", err)
	}
	info, err := readInfo(ctx, c, db.Name())
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	if err := testmongo.SpreadChunks(ctx, c, db.Name()); err != nil {
		t.Fatalf("second SpreadChunks: %v", err)
	}
	if again, err := readInfo(ctx, c, db.Name()); err != nil {
		t.Fatalf("info: %v", err)
	} else if !reflect.DeepEqual(again, info) {
		t.Errorf("the second SpreadChunks changed the layout: %+v, then %+v", info, again)
	}
	t.Logf("chunks after spread: msgs %v, uconv %v", info.Collections["msgs"].Chunks, info.Collections["uconv"].Chunks)

	if len(info.Shards) != 2 || info.Shards["s0"] == nil || info.Shards["s1"] == nil {
		t.Errorf("shards %v, want s0 and s1", info.Shards)
	}
	for coll, key := range map[string]string{"msgs": "conv:1", "uconv": "_id:hashed"} {
		got, ok := info.Collections[coll]
		if !ok {
			t.Errorf("%s is not sharded", coll)
			continue
		}
		if got.Key != key {
			t.Errorf("%s key %q, want %q", coll, got.Key, key)
		}
		if got.Chunks["s0"] < 1 || got.Chunks["s1"] < 1 {
			t.Errorf("%s chunks %v, want some on s0 and on s1", coll, got.Chunks)
		}
	}

	single, group := "s:im:a:b", "g:im:0123456789abcdef01234567"
	if a, b := convShard(t, c, db.Name(), single), convShard(t, c, db.Name(), group); a == b {
		t.Errorf("%s and %s both sit on %s", single, group, a)
	}
}

// convShard returns the shard of the msgs chunk whose min <= conv < max.
func convShard(t *testing.T, c *mongo.Client, db, conv string) string {
	t.Helper()
	ctx := context.Background()
	var coll struct {
		UUID bson.Binary `bson:"uuid"`
	}
	if err := c.Database("config").Collection("collections").
		FindOne(ctx, bson.D{{Key: "_id", Value: db + ".msgs"}}).Decode(&coll); err != nil {
		t.Fatalf("config.collections %s.msgs: %v", db, err)
	}
	cur, err := c.Database("config").Collection("chunks").Find(ctx, bson.D{{Key: "uuid", Value: coll.UUID}})
	if err != nil {
		t.Fatal(err)
	}
	var chunks []struct {
		Shard string `bson:"shard"`
		Min   bson.D `bson:"min"`
		Max   bson.D `bson:"max"`
	}
	if err := cur.All(ctx, &chunks); err != nil {
		t.Fatal(err)
	}
	// below reports whether bound v is below conv; MinKey is below all, MaxKey none.
	below := func(v any, orEqual bool) bool {
		switch b := v.(type) {
		case bson.MinKey:
			return true
		case bson.MaxKey:
			return false
		case string:
			return b < conv || orEqual && b == conv
		}
		t.Fatalf("chunk bound %v (%T)", v, v)
		return false
	}
	for _, ch := range chunks {
		if below(ch.Min[0].Value, true) && !below(ch.Max[0].Value, true) {
			return ch.Shard
		}
	}
	t.Fatalf("no msgs chunk holds %s: %v", conv, chunks)
	return ""
}

// A rerun of add compares the listed hosts as a set: mongos may list a
// set's members in another order than the arguments.
func TestSameHosts(t *testing.T) {
	hosts := []string{"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"}
	for listed, want := range map[string]bool{
		"s0/127.0.0.1:1,127.0.0.1:2,127.0.0.1:3": true,
		"s0/127.0.0.1:3,127.0.0.1:1,127.0.0.1:2": true,
		"s0/127.0.0.1:1,127.0.0.1:2":             false,
		"s0/127.0.0.1:1,127.0.0.1:2,127.0.0.1:4": false,
		"s0/127.0.0.1:1,127.0.0.1:1,127.0.0.1:2": false,
		"127.0.0.1:1,127.0.0.1:2,127.0.0.1:3":    false,
	} {
		if got := sameHosts(listed, hosts); got != want {
			t.Errorf("sameHosts(%q) = %v, want %v", listed, got, want)
		}
	}
}

func TestFormatOps(t *testing.T) {
	got := formatOps(ShardOps{Shard: "s0", Primary: "127.0.0.1:1", Insert: 1, Query: 2, Update: 3, Delete: 4, Getmore: 5, Command: 6})
	if want := "s0 127.0.0.1:1 1 2 3 4 5 6"; got != want {
		t.Errorf("formatOps = %q, want %q", got, want)
	}
}

// A shard without a primary is a line, not a failure.
func TestFormatOpsNoPrimary(t *testing.T) {
	if got := formatOps(ShardOps{Shard: "s1"}); got != "s1 none" {
		t.Errorf("formatOps = %q, want %q", got, "s1 none")
	}
}

// On the local cluster: two shards, each with a primary, and inserts show up.
func TestOpsOnTheLocalCluster(t *testing.T) {
	if !testmongo.Sharded() {
		t.Skip("needs the local sharded cluster (make test-mongo-cluster-local)")
	}
	db := testmongo.DB(t)
	c := db.Client()
	ctx := context.Background()
	before, err := readOps(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if _, err := db.Collection("ops").InsertOne(ctx, bson.D{{Key: "i", Value: i}}); err != nil {
			t.Fatal(err)
		}
	}
	after, err := readOps(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != 2 || len(after) != 2 || after[0].Shard != "s0" || after[1].Shard != "s1" {
		t.Fatalf("shards = %+v, want s0 and s1", after)
	}
	var inserts int64
	for i, a := range after {
		if a.Primary == "" {
			t.Errorf("shard %s has no primary", a.Shard)
		}
		inserts += a.Insert - before[i].Insert
	}
	if inserts < 5 {
		t.Errorf("inserts grew by %d, want >= 5", inserts)
	}
}
