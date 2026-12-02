// Command rsinit initiates a one-node MongoDB replica set and waits until its
// member is a writable primary. scripts/mongo-local.sh runs it after it starts
// mongod; tests need a replica set because the store uses transactions.
//
// Usage: go run ./internal/testmongo/rsinit -addr 127.0.0.1:27717 -set rs0
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// codeAlreadyInitialized is MongoDB's AlreadyInitialized error code.
const codeAlreadyInitialized = 23

func main() {
	addr := flag.String("addr", "127.0.0.1:27717", "mongod address")
	set := flag.String("set", "rs0", "replica set name")
	flag.Parse()
	if err := run(*addr, *set); err != nil {
		fmt.Fprintln(os.Stderr, "rsinit:", err)
		os.Exit(1)
	}
}

func run(addr, set string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr + "/?directConnection=true"))
	if err != nil {
		return err
	}
	defer func() { _ = c.Disconnect(context.Background()) }()
	admin := c.Database("admin")

	cfg := bson.D{{Key: "_id", Value: set}, {Key: "members", Value: bson.A{
		bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: addr}},
	}}}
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
		var hello struct {
			IsWritablePrimary bool `bson:"isWritablePrimary"`
		}
		err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
		if err == nil && hello.IsWritablePrimary {
			return nil
		}
		if err != nil {
			last = err
		} else {
			last = errors.New("not a writable primary yet")
		}
		if !sleep(ctx) {
			return fmt.Errorf("waiting for a primary: %w", last)
		}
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
