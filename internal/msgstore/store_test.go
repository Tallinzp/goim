package msgstore

import (
	"context"
	"strconv"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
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
