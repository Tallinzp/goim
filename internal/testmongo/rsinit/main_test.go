package main

import (
	"context"
	"fmt"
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

// fakeSet answers hello and replSetGetStatus per member address.
type fakeSet struct {
	hello  map[string]bson.M // addr → hello reply
	status bson.M            // replSetGetStatus reply, the same on every member
}

func (f fakeSet) run(_ context.Context, addr string, cmd bson.D, out any) error {
	reply := f.status
	if cmd[0].Key == "hello" {
		var ok bool
		if reply, ok = f.hello[addr]; !ok {
			return fmt.Errorf("no member at %s", addr)
		}
	}
	b, err := bson.Marshal(reply)
	if err != nil {
		return err
	}
	return bson.Unmarshal(b, out)
}

// ready holds until the primary itself takes writes. With 3 members, -addr
// may be a secondary while the elected primary still drains: replSetGetStatus
// shows PRIMARY, but the primary's hello is not yet isWritablePrimary.
func TestReadyWaitsForAWritablePrimary(t *testing.T) {
	a, b, c := "127.0.0.1:1", "127.0.0.1:2", "127.0.0.1:3"
	status := bson.M{"members": bson.A{
		bson.M{"name": a, "stateStr": "SECONDARY"},
		bson.M{"name": b, "stateStr": "PRIMARY"},
		bson.M{"name": c, "stateStr": "SECONDARY"},
	}}
	secondary := bson.M{"isWritablePrimary": false, "secondary": true}
	draining := bson.M{"isWritablePrimary": false, "secondary": false}
	writable := bson.M{"isWritablePrimary": true, "secondary": false}

	f := fakeSet{hello: map[string]bson.M{a: secondary, b: draining, c: secondary}, status: status}
	if err := ready(context.Background(), f.run, a, 3); err == nil {
		t.Error("ready with a draining primary = nil, want an error")
	}
	f.hello[b] = writable
	if err := ready(context.Background(), f.run, a, 3); err != nil {
		t.Errorf("ready with a writable primary: %v", err)
	}

	// One member: -addr is the primary.
	one := fakeSet{hello: map[string]bson.M{a: draining},
		status: bson.M{"members": bson.A{bson.M{"name": a, "stateStr": "PRIMARY"}}}}
	if err := ready(context.Background(), one.run, a, 1); err == nil {
		t.Error("ready with one draining member = nil, want an error")
	}
	one.hello[a] = writable
	if err := ready(context.Background(), one.run, a, 1); err != nil {
		t.Errorf("ready with one writable member: %v", err)
	}
}

// movedConfig moves a one-member set (members as bson.D, as the driver decodes them) to the new address and keeps the other
// fields; it leaves a set that is not moved, or has more members, alone.
func TestMovedConfig(t *testing.T) {
	cfg := func(hosts ...string) bson.M {
		ms := bson.A{}
		for i, h := range hosts {
			ms = append(ms, bson.D{{Key: "_id", Value: int32(i)}, {Key: "host", Value: h}})
		}
		return bson.M{"_id": "rs0", "version": int32(1), "members": ms}
	}
	got, ok := movedConfig(cfg("127.0.0.1:1"), "127.0.0.1:2")
	if !ok {
		t.Fatal("one member on another host: not moved")
	}
	want := cfg("127.0.0.1:2")
	if !reflect.DeepEqual(got, want) {
		t.Errorf("movedConfig = %v, want %v", got, want)
	}
	if _, ok := movedConfig(cfg("127.0.0.1:2"), "127.0.0.1:2"); ok {
		t.Error("same host: moved")
	}
	if _, ok := movedConfig(cfg("127.0.0.1:1", "127.0.0.1:3"), "127.0.0.1:2"); ok {
		t.Error("two members: moved")
	}
}
