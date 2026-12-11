// Command rsinit initiates a MongoDB replica set and waits until it has one
// primary and every other member is a secondary. scripts/mongo-local.sh runs
// it for its one-node set (tests need a replica set because the store uses
// transactions); scripts/mongo-cluster.sh runs it for the sharded cluster's
// config server set and shard sets.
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
	if err := run(*addr, *set, hosts, *configsvr); err != nil {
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

func run(addr, set string, members []string, configsvr bool) error {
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
	for {
		last = ready(ctx, admin, len(members))
		if last == nil {
			return nil
		}
		if !sleep(ctx) {
			return fmt.Errorf("waiting for a primary and %d secondaries: %w", len(members)-1, last)
		}
	}
}

// ready returns nil when replSetGetStatus shows n members, one PRIMARY and
// every other SECONDARY, and hello says this member is a writable primary
// or a secondary (a new primary is not writable until it has drained).
func ready(ctx context.Context, admin *mongo.Database, n int) error {
	var hello struct {
		IsWritablePrimary bool `bson:"isWritablePrimary"`
		Secondary         bool `bson:"secondary"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return err
	}
	if !hello.IsWritablePrimary && !hello.Secondary {
		return errors.New("not a writable primary or a secondary yet")
	}
	var status struct {
		Members []struct {
			Name     string `bson:"name"`
			StateStr string `bson:"stateStr"`
		} `bson:"members"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "replSetGetStatus", Value: 1}}).Decode(&status); err != nil {
		return err
	}
	if len(status.Members) != n {
		return fmt.Errorf("%d members, want %d", len(status.Members), n)
	}
	primaries := 0
	for _, m := range status.Members {
		switch m.StateStr {
		case "PRIMARY":
			primaries++
		case "SECONDARY":
		default:
			return fmt.Errorf("member %s is %s", m.Name, m.StateStr)
		}
	}
	if primaries != 1 {
		return fmt.Errorf("%d primaries", primaries)
	}
	return nil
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
