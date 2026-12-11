package msgstore

import (
	"context"
	"strconv"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/Tallinzp/goim/internal/testmongo"
)

// The four indexes of the spec's Data model, with their options; calling
// EnsureIndexes again changes nothing.
func TestEnsureIndexesCreatesTheSpecIndexes(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	if err := s.EnsureIndexes(ctx); err != nil {
		t.Fatalf("second EnsureIndexes: %v", err)
	}
	cur, err := s.msgs.Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []bson.M
	if err := cur.All(ctx, &got); err != nil {
		t.Fatal(err)
	}
	byKey := map[string]bson.M{}
	for _, ix := range got {
		byKey[keyString(ix["key"])] = ix
	}
	if len(got) != 5 { // the four and _id
		t.Errorf("msgs has %d indexes, want 5: %v", len(got), got)
	}

	if ix := byKey["conv:1,seq:1"]; ix == nil || ix["unique"] != true {
		t.Errorf("{conv, seq}: %v, want unique", ix)
	}
	if ix := byKey["conv:1,from:1,cmid:1"]; ix == nil || ix["unique"] != true ||
		keyString(ix["partialFilterExpression"]) != "kind:user" {
		t.Errorf("{conv, from, cmid}: %v, want unique, partial kind: user", ix)
	}
	if ix := byKey["exp:1"]; ix == nil || !isZero(ix["expireAfterSeconds"]) {
		t.Errorf("{exp}: %v, want expireAfterSeconds 0", ix)
	}
	if ix := byKey["fanned:1,ts:1"]; ix == nil || keyString(ix["partialFilterExpression"]) != "fanned:false" {
		t.Errorf("{fanned, ts}: %v, want partial fanned: false", ix)
	}
	// On mongos the shard key {conv: 1} uses {conv: 1, seq: 1}: no index of its own.
	if ix := byKey["conv:1"]; testmongo.Sharded() && ix != nil {
		t.Errorf("{conv}: %v, want no such index", ix)
	}
}

// On mongos both collections are sharded with the spec's keys; a second
// call (another msg pod, a restart) changes nothing.
func TestEnsureIndexesShardsTheCollections(t *testing.T) {
	if !testmongo.Sharded() {
		t.Skip("needs the local sharded cluster (make test-mongo-cluster-local)")
	}
	s := newStore(t)
	ctx := context.Background()
	if err := s.EnsureIndexes(ctx); err != nil {
		t.Fatalf("second EnsureIndexes: %v", err)
	}
	db := s.msgs.Database()
	for coll, want := range map[string]string{"msgs": "conv:1", "uconv": "_id:hashed"} {
		var got bson.M
		err := db.Client().Database("config").Collection("collections").
			FindOne(ctx, bson.D{{Key: "_id", Value: db.Name() + "." + coll}}).Decode(&got)
		if err != nil {
			t.Errorf("config.collections %s: %v", coll, err)
			continue
		}
		if k := keyString(got["key"]); k != want {
			t.Errorf("%s shard key %q, want %q", coll, k, want)
		}
		if got["unique"] == true {
			t.Errorf("%s: unique shard key, want not unique", coll)
		}
	}
}

// keyString renders a key or filter document as "k:v,k:v" in order.
func keyString(v any) string {
	d, ok := v.(bson.D)
	if !ok {
		return ""
	}
	s := ""
	for i, e := range d {
		if i > 0 {
			s += ","
		}
		s += e.Key + ":" + bsonScalar(e.Value)
	}
	return s
}

func bsonScalar(v any) string {
	switch x := v.(type) {
	case int32:
		return itoa(int64(x))
	case int64:
		return itoa(x)
	case float64:
		return itoa(int64(x))
	case string:
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	}
	return "?"
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func isZero(v any) bool { return bsonScalar(v) == "0" }
