// Command rsinit initiates a MongoDB replica set and waits until it has one
// primary and every other member is a secondary. scripts/mongo-local.sh runs
// it for its one-node set (tests need a replica set because the store uses
// transactions); scripts/mongo-cluster.sh runs it for the sharded cluster's
// config server set and shard sets.
//
// With one member and no -members, a set that is already initiated on another
// port is moved to -addr (make deploy after a new GOIM_PORT_BASE).
//
// Usage: go run ./internal/testmongo/rsinit -addr 127.0.0.1:27717 -set rs0
//
//	[-members HOST:PORT,...] [-configsvr]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// codeAlreadyInitialized is MongoDB's AlreadyInitialized error code.
const codeAlreadyInitialized = 23

func main() {
	addr := flag.String("addr", "127.0.0.1:27717", "address of the member rsinit talks to")
	set := flag.String("set", "rs0", "replica set name")
	members := flag.String("members", "", "comma-separated member addresses (default: -addr alone)")
	configsvr := flag.Bool("configsvr", false, "a config server replica set")
	flag.Parse()
	hosts := []string{*addr}
	if *members != "" {
		hosts = strings.Split(*members, ",")
	}
	if err := run(*addr, *set, hosts, *configsvr, *members != ""); err != nil {
		fmt.Fprintln(os.Stderr, "rsinit:", err)
		os.Exit(1)
	}
}

// replConfig is the replSetInitiate document: members numbered from 0 in order.
func replConfig(set string, members []string, configsvr bool) bson.D {
	ms := bson.A{}
	for i, h := range members {
		ms = append(ms, bson.D{{Key: "_id", Value: i}, {Key: "host", Value: h}})
	}
	cfg := bson.D{{Key: "_id", Value: set}}
	if configsvr {
		cfg = append(cfg, bson.E{Key: "configsvr", Value: true})
	}
	return append(cfg, bson.E{Key: "members", Value: ms})
}

func run(addr, set string, members []string, configsvr, explicit bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr + "/?directConnection=true"))
	if err != nil {
		return err
	}
	defer func() { _ = c.Disconnect(context.Background()) }()
	admin := c.Database("admin")

	cfg := replConfig(set, members, configsvr)
	var last error
	for {
		err := admin.RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: cfg}}).Err()
		var ce mongo.CommandError
		if err == nil || errors.As(err, &ce) && ce.Code == codeAlreadyInitialized {
			break
		}
		// mongod may still be starting: retry until the deadline.
		last = err
		if !sleep(ctx) {
			return fmt.Errorf("replSetInitiate: %w", last)
		}
	}
	if !explicit {
		if err := moveIfRestarted(ctx, admin, addr); err != nil {
			return err
		}
	}
	cmd := newMembers()
	defer cmd.close()
	for {
		last = ready(ctx, cmd.run, addr, len(members))
		if last == nil {
			return nil
		}
		if !sleep(ctx) {
			return fmt.Errorf("waiting for a writable primary and %d secondaries: %w", len(members)-1, last)
		}
	}
}

// movedConfig reads a one-member set's config after a restart: a config of
// exactly one member whose host is not addr (the node came back on a new
// port) is returned with that host set to addr, and true. Anything else:
// nil, false. cfg is not changed.
func movedConfig(cfg bson.M, addr string) (bson.M, bool) {
	ms, _ := cfg["members"].(bson.A)
	if len(ms) != 1 {
		return nil, false
	}
	var nm any
	switch m := ms[0].(type) {
	case bson.M: // as the unit test builds it
		if m["host"] == addr {
			return nil, false
		}
		c := bson.M{}
		for k, v := range m {
			c[k] = v
		}
		c["host"] = addr
		nm = c
	case bson.D: // as the driver decodes a nested document
		c := bson.D{}
		moved := false
		for _, e := range m {
			if e.Key == "host" {
				if e.Value == addr {
					return nil, false
				}
				e.Value, moved = addr, true
			}
			c = append(c, e)
		}
		if !moved {
			return nil, false
		}
		nm = c
	default:
		return nil, false
	}
	out := bson.M{}
	for k, v := range cfg {
		out[k] = v
	}
	out["members"] = bson.A{nm}
	return out, true
}

// hostOf is the host of a member document, as bson.M or bson.D.
func hostOf(m any) any {
	switch m := m.(type) {
	case bson.M:
		return m["host"]
	case bson.D:
		for _, e := range m {
			if e.Key == "host" {
				return e.Value
			}
		}
	}
	return nil
}

// moveIfRestarted reconfigures a one-member set that came back on a new port
// (make deploy with a new GOIM_PORT_BASE). The force is safe: one member.
func moveIfRestarted(ctx context.Context, admin *mongo.Database, addr string) error {
	var reply struct {
		Config bson.M `bson:"config"`
	}
	for {
		err := admin.RunCommand(ctx, bson.D{{Key: "replSetGetConfig", Value: 1}}).Decode(&reply)
		if err == nil {
			break
		}
		if !sleep(ctx) {
			return fmt.Errorf("replSetGetConfig: %w", err)
		}
	}
	cfg, moved := movedConfig(reply.Config, addr)
	if !moved {
		return nil
	}
	oldHost := hostOf(reply.Config["members"].(bson.A)[0])
	err := admin.RunCommand(ctx, bson.D{{Key: "replSetReconfig", Value: cfg}, {Key: "force", Value: true}}).Err()
	if err != nil {
		return fmt.Errorf("move %v to %s: %w", oldHost, addr, err)
	}
	return nil
}

// ready returns nil when replSetGetStatus on addr shows n members, one
// PRIMARY and every other SECONDARY, and hello on that primary says it is a
// writable primary: a new primary is not writable until it has drained, and
// with 3 members addr may be a secondary meanwhile.
func ready(ctx context.Context, run runFunc, addr string, n int) error {
	var status struct {
		Members []struct {
			Name     string `bson:"name"`
			StateStr string `bson:"stateStr"`
		} `bson:"members"`
	}
	if err := run(ctx, addr, bson.D{{Key: "replSetGetStatus", Value: 1}}, &status); err != nil {
		return err
	}
	if len(status.Members) != n {
		return fmt.Errorf("%d members, want %d", len(status.Members), n)
	}
	var primaries []string
	for _, m := range status.Members {
		switch m.StateStr {
		case "PRIMARY":
			primaries = append(primaries, m.Name)
		case "SECONDARY":
		default:
			return fmt.Errorf("member %s is %s", m.Name, m.StateStr)
		}
	}
	if len(primaries) != 1 {
		return fmt.Errorf("%d primaries", len(primaries))
	}
	var hello struct {
		IsWritablePrimary bool `bson:"isWritablePrimary"`
	}
	if err := run(ctx, primaries[0], bson.D{{Key: "hello", Value: 1}}, &hello); err != nil {
		return fmt.Errorf("primary %s: %w", primaries[0], err)
	}
	if !hello.IsWritablePrimary {
		return fmt.Errorf("primary %s is not writable yet", primaries[0])
	}
	return nil
}

// runFunc runs one admin command on the member at addr and decodes its
// reply into out.
type runFunc func(ctx context.Context, addr string, cmd bson.D, out any) error

// members runs commands on any member, each by a direct connection of its
// own, opened at its first command.
type members struct{ clients map[string]*mongo.Client }

func newMembers() *members { return &members{clients: map[string]*mongo.Client{}} }

func (m *members) run(ctx context.Context, addr string, cmd bson.D, out any) error {
	c, ok := m.clients[addr]
	if !ok {
		var err error
		if c, err = mongo.Connect(options.Client().ApplyURI("mongodb://" + addr + "/?directConnection=true")); err != nil {
			return err
		}
		m.clients[addr] = c
	}
	return c.Database("admin").RunCommand(ctx, cmd).Decode(out)
}

func (m *members) close() {
	for _, c := range m.clients {
		_ = c.Disconnect(context.Background())
	}
}

// sleep waits 100ms; false when ctx ended first.
func sleep(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(100 * time.Millisecond):
		return true
	}
}
