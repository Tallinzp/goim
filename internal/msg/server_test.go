package msg

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	pb "github.com/Tallinzp/goim/api/internalpb"
	"github.com/Tallinzp/goim/internal/testredis"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestServerServesMsgOverGRPC(t *testing.T) {
	r := newRig(t, DefaultConfig(), &fakeMsgs{})
	reg := prometheus.NewRegistry()
	r.svc.m = NewMetrics(reg)
	srv := NewServer(r.svc, ServerConfig{GRPCAddr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0"}, reg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := srv.Start(ctx); err != nil {
		t.Fatal(err)
	}
	gaddr, aaddr := srv.Addrs()
	cc, err := grpc.NewClient("passthrough:///"+gaddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	a := caller(testredis.UID())
	own(t, r.rdb, a)
	ack, err := pb.NewMsgClient(cc).Send(ctx, sendReq(a, toUID("zz")))
	if err != nil || ack.Code != cOK {
		t.Fatalf("Send over gRPC: %v %v", ack, err)
	}
	get := func(path string) (int, string) {
		resp, err := http.Get("http://" + aaddr + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	if code, _ := get("/readyz"); code != 200 {
		t.Fatalf("/readyz %d", code)
	}
	if _, body := get("/metrics"); !strings.Contains(body, "goim_msg_sends_total") || !strings.Contains(body, "goim_msg_rpc_seconds") {
		t.Fatal("/metrics lacks goim_msg_sends_total or goim_msg_rpc_seconds")
	}
	start := time.Now()
	cancel()
	srv.Stop()
	if d := time.Since(start); d > 6*time.Second {
		t.Fatalf("Stop took %v", d)
	}
}
