package main

import (
	"reflect"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// replConfig numbers the members from 0 in order; a config server set
// carries configsvr: true, a shard set no configsvr field.
func TestReplConfig(t *testing.T) {
	got := replConfig("s0", []string{"127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"}, false)
	want := bson.D{{Key: "_id", Value: "s0"}, {Key: "members", Value: bson.A{
		bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: "127.0.0.1:1"}},
		bson.D{{Key: "_id", Value: 1}, {Key: "host", Value: "127.0.0.1:2"}},
		bson.D{{Key: "_id", Value: 2}, {Key: "host", Value: "127.0.0.1:3"}},
	}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("replConfig(s0) = %v, want %v", got, want)
	}

	got = replConfig("cfg", []string{"127.0.0.1:4"}, true)
	want = bson.D{{Key: "_id", Value: "cfg"}, {Key: "configsvr", Value: true}, {Key: "members", Value: bson.A{
		bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: "127.0.0.1:4"}},
	}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("replConfig(cfg) = %v, want %v", got, want)
	}
}
