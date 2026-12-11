// Command msgprobe proves messaging on a running stack (messaging core plan
// 6a): two SDK clients <prefix>-a and <prefix>-b log in through the stack's
// gateways; A sends B a small message, which comes inline, then one above
// the inline limit, which B pulls. It prints one JSON line and exits 0 when
// every step passed, 1 when one failed, 2 on bad arguments or env file.
//
// Usage: msgprobe -env STACK_ENV [-timeout 30s] [-uid-prefix msgprobe-<8 hex>]
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/Tallinzp/goim/api/clientpb"
	"github.com/Tallinzp/goim/internal/auth"
	"github.com/Tallinzp/goim/internal/loadgen"
	"github.com/Tallinzp/goim/internal/sdk"
)

// Body sizes: the first fits the gateway's inline limit (msg InlineMax,
// 1,024 bytes); the second is above it and below the 6KB body limit.
const (
	smallBody = 32
	largeBody = 2048
)

func main() { os.Exit(run(os.Args[1:], os.Stdout)) }

// passed is the line of a probe whose steps all passed.
type passed struct {
	OK         bool   `json:"ok"`
	UIDPrefix  string `json:"uid_prefix"`
	Conv       string `json:"conv"`
	FirstSeq   int64  `json:"first_seq"`
	InlinePath string `json:"inline_path"`
	InlineMs   int64  `json:"inline_ms"`
	PullMs     int64  `json:"pull_ms"`
}

// failed is the line of a probe whose step failed.
type failed struct {
	OK    bool   `json:"ok"`
	Step  string `json:"step"`
	Error string `json:"error"`
}

// stepError is a failed step.
type stepError struct {
	step string
	err  error
}

func (e *stepError) Error() string { return e.step + ": " + e.err.Error() }

func run(args []string, stdout io.Writer) int {
	fs := flag.NewFlagSet("msgprobe", flag.ContinueOnError)
	envPath := fs.String("env", "", "stack.env of the stack (required)")
	timeout := fs.Duration("timeout", 30*time.Second, "bound of the whole probe")
	prefix := fs.String("uid-prefix", "msgprobe-"+randomHex(4), "uid prefix: the clients are PREFIX-a and PREFIX-b")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var bad error
	switch {
	case *envPath == "":
		bad = errors.New("-env is required")
	case *timeout <= 0:
		bad = fmt.Errorf("-timeout %v must be positive", *timeout)
	case *prefix == "":
		bad = errors.New("-uid-prefix must not be empty")
	}
	if bad != nil {
		fmt.Fprintln(os.Stderr, "msgprobe:", bad)
		return 2
	}
	env, err := loadgen.LoadEnv(*envPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "msgprobe:", err)
		return 2
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	res, err := probe(ctx, env, *prefix)
	enc := json.NewEncoder(stdout)
	var se *stepError
	if errors.As(err, &se) {
		enc.Encode(failed{Step: se.step, Error: se.err.Error()})
		return 1
	} else if err != nil {
		fmt.Fprintln(os.Stderr, "msgprobe:", err)
		return 2
	}
	enc.Encode(res)
	return 0
}

// inlineOK reports whether the small message came by an allowed path: inline
// always; by pull only in an old conversation (first > 1), where the new
// device holds nothing and its first notify starts a pull (the SDK gap rule).
func inlineOK(first int64, byPull bool) bool { return !byPull || first > 1 }

// device is one SDK client and its events.
type device struct {
	uid    string
	c      *sdk.Client
	events chan sdk.Event
}

func newDevice(env loadgen.Env, uid string) (*device, error) {
	d := &device{uid: uid, events: make(chan sdk.Event, 256)}
	c, err := sdk.New(sdk.Config{Addrs: env.GatewayAddrs, KeyID: env.NoiseKeyID, ServerKey: env.NoisePublic,
		AppID: loadgen.AppID, Platform: clientpb.Platform_PLATFORM_MOBILE, Store: &sdk.MemStore{},
		Token: func(context.Context, bool) (string, error) {
			now := time.Now().UnixMilli()
			return auth.Sign(env.JWTKey, auth.Claims{UID: uid, AppID: loadgen.AppID, Platform: "mobile",
				IatMs: now - 1000, ExpMs: now + 24*3_600_000})
		},
		OnEvent: func(e sdk.Event) {
			select { // OnEvent must not block: a full channel drops
			case d.events <- e:
			default:
			}
		}})
	d.c = c
	return d, err
}

// await returns d's first event for which match is true; on ctx's end an
// error naming what and the last event seen.
func (d *device) await(ctx context.Context, what string, match func(sdk.Event) (bool, error)) (sdk.Event, error) {
	last := "none"
	for {
		select {
		case e := <-d.events:
			ok, err := match(e)
			if err != nil || ok {
				return e, err
			}
			last = e.Kind.String()
			if e.Err != nil {
				last += " (" + e.Err.Error() + ")"
			}
		case <-ctx.Done():
			return sdk.Event{}, fmt.Errorf("%s: %s not within the timeout (last event: %s)", d.uid, what, last)
		}
	}
}

// message waits for d's EventMessages of conv that holds seq, and returns
// it and the message; events for lower seqs (catch-up of an old
// conversation) are skipped.
func (d *device) message(ctx context.Context, conv string, seq int64) (sdk.Event, *clientpb.Message, error) {
	var m *clientpb.Message
	e, err := d.await(ctx, fmt.Sprintf("seq %d of %s", seq, conv), func(e sdk.Event) (bool, error) {
		if e.Kind != sdk.EventMessages || e.Conv != conv {
			return false, nil
		}
		for _, x := range e.Msgs {
			if x.Seq == seq {
				m = x
				return true, nil
			}
		}
		return false, nil
	})
	return e, m, err
}

func probe(ctx context.Context, env loadgen.Env, prefix string) (passed, error) {
	a, err := newDevice(env, prefix+"-a")
	if err != nil {
		return passed{}, err
	}
	defer func() { a.c.Logout(); a.c.Close() }()
	b, err := newDevice(env, prefix+"-b")
	if err != nil {
		return passed{}, err
	}
	defer func() { b.c.Logout(); b.c.Close() }()

	a.c.Connect()
	b.c.Connect()
	for _, d := range []*device{a, b} {
		if _, err := d.await(ctx, "online", func(e sdk.Event) (bool, error) { return e.Kind == sdk.EventOnline, nil }); err != nil {
			return passed{}, &stepError{"online", err}
		}
	}

	small := randomBytes(smallBody)
	t0 := time.Now() // before Send: B's notify can come before Send returns
	sent, err := a.c.Send(ctx, sdk.Outgoing{ToUID: b.uid, Body: small})
	if err != nil {
		return passed{}, &stepError{"send_inline", err}
	}
	first := sent.Seq
	e, m, err := b.message(ctx, sent.Conv, first)
	if err != nil {
		return passed{}, &stepError{"recv_inline", err}
	}
	inlineMs := time.Since(t0).Milliseconds()
	path := "inline"
	if e.ByPull {
		path = "pull"
	}
	switch {
	case !bytes.Equal(m.Body, small):
		return passed{}, &stepError{"recv_inline", fmt.Errorf("seq %d: body differs from the one sent", first)}
	case !inlineOK(first, e.ByPull):
		return passed{}, &stepError{"recv_inline", fmt.Errorf("seq %d of a fresh conversation came by pull, want inline", first)}
	}

	large := randomBytes(largeBody)
	t1 := time.Now()
	sent2, err := a.c.Send(ctx, sdk.Outgoing{ToUID: b.uid, Body: large})
	if err != nil {
		return passed{}, &stepError{"send_plain", err}
	}
	if sent2.Conv != sent.Conv || sent2.Seq != first+1 {
		return passed{}, &stepError{"send_plain", fmt.Errorf("acked %s seq %d, want %s seq %d", sent2.Conv, sent2.Seq, sent.Conv, first+1)}
	}
	e, m, err = b.message(ctx, sent.Conv, first+1)
	if err != nil {
		return passed{}, &stepError{"recv_pulled", err}
	}
	pullMs := time.Since(t1).Milliseconds()
	switch {
	case !e.ByPull:
		return passed{}, &stepError{"recv_pulled", fmt.Errorf("seq %d (%d bytes) came inline, want by pull", first+1, largeBody)}
	case !bytes.Equal(m.Body, large):
		return passed{}, &stepError{"recv_pulled", fmt.Errorf("seq %d: body differs from the one sent", first+1)}
	}
	return passed{OK: true, UIDPrefix: prefix, Conv: sent.Conv, FirstSeq: first,
		InlinePath: path, InlineMs: inlineMs, PullMs: pullMs}, nil
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

func randomHex(n int) string { return hex.EncodeToString(randomBytes(n)) }
