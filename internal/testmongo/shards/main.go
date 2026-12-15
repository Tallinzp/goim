// Command shards manages the local sharded MongoDB cluster through mongos:
// scripts/mongo-cluster.sh adds the shard sets with it, and the Tier 2
// stack spreads and inspects the store's collections.
//
// Usage:
//
//	shards add    -mongos HOST:PORT NAME/HOST:PORT[,HOST:PORT...]...
//	shards spread -mongos HOST:PORT -db DB    # testmongo.SpreadChunks
//	shards info   -mongos HOST:PORT -db DB    # one JSON object on stdout
//	shards ops    -mongos HOST:PORT    # SHARD PRIMARY insert query update delete getmore command, per shard
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Tallinzp/goim/internal/testmongo"
)

// deadline bounds each command, the wait for mongos included.
const deadline = 60 * time.Second

// Info is what shards info prints.
type Info struct {
	Shards      map[string][]string `json:"shards"`      // shard name → member hosts
	Collections map[string]Coll     `json:"collections"` // "msgs", "uconv"; absent: not sharded
}

// Coll is one sharded collection.
type Coll struct {
	Key    string         `json:"key"`    // "conv:1", "_id:hashed" (field:value, in order)
	Chunks map[string]int `json:"chunks"` // shard name → chunk count
}

const usage = `usage:
  shards add    -mongos HOST:PORT NAME/HOST:PORT[,HOST:PORT...]...
  shards spread -mongos HOST:PORT -db DB
  shards info   -mongos HOST:PORT -db DB
  shards ops    -mongos HOST:PORT`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	cmd := os.Args[1]
	fs := flag.NewFlagSet("shards "+cmd, flag.ExitOnError)
	addr := fs.String("mongos", "127.0.0.1:27720", "mongos address")
	db := fs.String("db", "", "database (spread, info)")
	_ = fs.Parse(os.Args[2:])
	if cmd != "add" && cmd != "spread" && cmd != "info" && cmd != "ops" ||
		(cmd == "spread" || cmd == "info") && *db == "" ||
		cmd == "add" && fs.NArg() == 0 || cmd == "ops" && (*db != "" || fs.NArg() != 0) {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(cmd, *addr, *db, fs.Args()); err != nil {
		fmt.Fprintf(os.Stderr, "shards %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func run(cmd, addr, db string, args []string) error {
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	c, err := mongo.Connect(options.Client().ApplyURI("mongodb://" + addr + "/").
		SetServerSelectionTimeout(time.Second))
	if err != nil {
		return err
	}
	defer func() { _ = c.Disconnect(context.Background()) }()
	// mongos may still be starting: retry until the deadline.
	for {
		err := c.Ping(ctx, nil)
		if err == nil {
			break
		}
		if !sleep(ctx) {
			return fmt.Errorf("mongos at %s: %w", addr, err)
		}
	}
	switch cmd {
	case "add":
		return add(ctx, c, args)
	case "spread":
		return testmongo.SpreadChunks(ctx, c, db)
	case "ops":
		ops, err := readOps(ctx, c)
		if err != nil {
			return err
		}
		for _, o := range ops {
			fmt.Println(formatOps(o))
		}
		return nil
	}
	info, err := readInfo(ctx, c, db)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(info)
}

// parseShard splits NAME/HOST[,HOST...].
func parseShard(arg string) (name string, hosts []string, err error) {
	name, list, ok := strings.Cut(arg, "/")
	if !ok || name == "" || list == "" {
		return "", nil, fmt.Errorf("shard %q: want NAME/HOST:PORT[,HOST:PORT...]", arg)
	}
	hosts = strings.Split(list, ",")
	for _, h := range hosts {
		if h == "" {
			return "", nil, fmt.Errorf("shard %q: an empty host", arg)
		}
	}
	return name, hosts, nil
}

// add runs addShard for each shard argument not already there with the
// same hosts, then waits until listShards names them all.
func add(ctx context.Context, c *mongo.Client, args []string) error {
	want := map[string][]string{} // name → hosts
	for _, a := range args {
		name, hosts, err := parseShard(a)
		if err != nil {
			return err
		}
		want[name] = hosts
	}
	have, err := listShards(ctx, c)
	if err != nil {
		return err
	}
	admin := c.Database("admin")
	for name, hosts := range want {
		host := name + "/" + strings.Join(hosts, ",")
		if h, ok := have[name]; ok {
			if !sameHosts(h, hosts) {
				return fmt.Errorf("shard %s is already there as %s, not %s", name, h, host)
			}
			continue
		}
		err := admin.RunCommand(ctx, bson.D{{Key: "addShard", Value: host}, {Key: "name", Value: name}}).Err()
		if err != nil {
			return fmt.Errorf("addShard %s: %w", host, err)
		}
	}
	for {
		have, err := listShards(ctx, c)
		missing := ""
		for name := range want {
			if _, ok := have[name]; !ok {
				missing = name
			}
		}
		if err == nil && missing == "" {
			return nil
		}
		if err == nil {
			err = fmt.Errorf("shard %s is not listed", missing)
		}
		if !sleep(ctx) {
			return err
		}
	}
}

// sameHosts reports whether listed (NAME/HOST,HOST... as listShards gives
// it) names the same hosts, in any order: mongos may list a set's members
// in another order than add's arguments.
func sameHosts(listed string, hosts []string) bool {
	_, have, err := parseShard(listed)
	if err != nil {
		return false
	}
	return slices.Equal(slices.Sorted(slices.Values(have)), slices.Sorted(slices.Values(hosts)))
}

// listShards returns shard name → its host string (NAME/HOST,HOST...).
func listShards(ctx context.Context, c *mongo.Client) (map[string]string, error) {
	var res struct {
		Shards []struct {
			ID   string `bson:"_id"`
			Host string `bson:"host"`
		} `bson:"shards"`
	}
	if err := c.Database("admin").RunCommand(ctx, bson.D{{Key: "listShards", Value: 1}}).Decode(&res); err != nil {
		return nil, fmt.Errorf("listShards: %w", err)
	}
	m := make(map[string]string, len(res.Shards))
	for _, s := range res.Shards {
		m[s.ID] = s.Host
	}
	return m, nil
}

// readInfo reads the shards and the sharding of <db>.msgs and <db>.uconv.
func readInfo(ctx context.Context, c *mongo.Client, db string) (Info, error) {
	shards, err := listShards(ctx, c)
	if err != nil {
		return Info{}, err
	}
	info := Info{Shards: map[string][]string{}, Collections: map[string]Coll{}}
	for name, host := range shards {
		_, hosts, err := parseShard(host)
		if err != nil {
			return Info{}, err
		}
		info.Shards[name] = hosts
	}
	config := c.Database("config")
	for _, coll := range []string{"msgs", "uconv"} {
		var doc struct {
			Key  bson.D      `bson:"key"`
			UUID bson.Binary `bson:"uuid"`
		}
		err := config.Collection("collections").FindOne(ctx, bson.D{{Key: "_id", Value: db + "." + coll}}).Decode(&doc)
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		} else if err != nil {
			return Info{}, fmt.Errorf("config.collections %s: %w", coll, err)
		}
		cur, err := config.Collection("chunks").Find(ctx, bson.D{{Key: "uuid", Value: doc.UUID}})
		if err != nil {
			return Info{}, fmt.Errorf("config.chunks %s: %w", coll, err)
		}
		var chunks []struct {
			Shard string `bson:"shard"`
		}
		if err := cur.All(ctx, &chunks); err != nil {
			return Info{}, fmt.Errorf("config.chunks %s: %w", coll, err)
		}
		ci := Coll{Key: keyString(doc.Key), Chunks: map[string]int{}}
		for _, ch := range chunks {
			ci.Chunks[ch.Shard]++
		}
		info.Collections[coll] = ci
	}
	return info, nil
}

// keyString renders a shard key as "field:value,..." in order.
func keyString(key bson.D) string {
	parts := make([]string, len(key))
	for i, e := range key {
		parts[i] = fmt.Sprintf("%s:%v", e.Key, e.Value)
	}
	return strings.Join(parts, ",")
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

// opsTimeout bounds one shard's connect and serverStatus.
const opsTimeout = 2 * time.Second

// ShardOps is one shard primary's opcounters since it started.
type ShardOps struct {
	Shard, Primary                                  string // Primary "" when none answered
	Insert, Query, Update, Delete, Getmore, Command int64
}

// readOps asks each shard's primary for its serverStatus opcounters, shards
// sorted by name. A shard whose primary does not answer is a ShardOps with
// no Primary.
func readOps(ctx context.Context, c *mongo.Client) ([]ShardOps, error) {
	shards, err := listShards(ctx, c)
	if err != nil {
		return nil, err
	}
	var out []ShardOps
	for _, name := range slices.Sorted(maps.Keys(shards)) {
		out = append(out, shardOps(ctx, name, shards[name]))
	}
	return out, nil
}

// shardOps connects to the shard's replica set and reads its primary.
func shardOps(ctx context.Context, name, host string) ShardOps {
	res := ShardOps{Shard: name}
	_, hosts, err := parseShard(host)
	if err != nil {
		return res
	}
	ctx, cancel := context.WithTimeout(ctx, opsTimeout)
	defer cancel()
	sc, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://" + strings.Join(hosts, ",") + "/?replicaSet=" + name).
		SetServerSelectionTimeout(opsTimeout))
	if err != nil {
		return res
	}
	defer func() { _ = sc.Disconnect(context.Background()) }()
	var st struct {
		Opcounters struct {
			Insert, Query, Update, Delete, Getmore, Command int64
		} `bson:"opcounters"`
		Repl struct {
			Me string `bson:"me"`
		} `bson:"repl"`
	}
	if err := sc.Database("admin").RunCommand(ctx, bson.D{{Key: "serverStatus", Value: 1}}).Decode(&st); err != nil || st.Repl.Me == "" {
		return res
	}
	o := st.Opcounters
	return ShardOps{Shard: name, Primary: st.Repl.Me, Insert: o.Insert, Query: o.Query,
		Update: o.Update, Delete: o.Delete, Getmore: o.Getmore, Command: o.Command}
}

// formatOps renders one shard as "SHARD PRIMARY insert query update delete
// getmore command", or "SHARD none" without a primary.
func formatOps(o ShardOps) string {
	if o.Primary == "" {
		return o.Shard + " none"
	}
	return fmt.Sprintf("%s %s %d %d %d %d %d %d", o.Shard, o.Primary, o.Insert, o.Query, o.Update, o.Delete, o.Getmore, o.Command)
}
