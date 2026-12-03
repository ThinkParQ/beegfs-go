package beegrpc

import (
	"context"
	"net"
	"testing"

	"github.com/thinkparq/protobuf/go/beewatch"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// TestLogReject checks that a rejection is logged at debug level with the caller, and with
// "unknown" when the context has no peer.
func TestLogReject(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	log := zap.New(core)
	err := status.Error(codes.Unauthenticated, "no secret")

	logReject(peerCtx(t, "10.0.0.1:1234"), log, "/svc/A", err)
	logReject(context.Background(), log, "/svc/B", err)

	entries := logs.All()
	if len(entries) != 2 {
		t.Fatalf("got %d log entries, want 2", len(entries))
	}
	for _, e := range entries {
		if e.Level != zapcore.DebugLevel {
			t.Errorf("level = %s, want debug", e.Level)
		}
	}
	if got := entries[0].ContextMap()["caller"]; got != "10.0.0.1:1234" {
		t.Errorf("caller = %v, want 10.0.0.1:1234", got)
	}
	if got := entries[1].ContextMap()["caller"]; got != "unknown" {
		t.Errorf("caller = %v, want unknown for a context without a peer", got)
	}
}

// peerCtx returns a context whose peer is the TCP address addr, as gRPC sets it for a real call.
func peerCtx(t *testing.T, addr string) context.Context {
	t.Helper()
	a, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		t.Fatalf("resolve %s: %v", addr, err)
	}
	return peer.NewContext(context.Background(), &peer.Peer{Addr: a})
}

// TestRejectHint checks that a rejected Watch event stream gets the Watch hint, and every other
// method gets the generic one.
func TestRejectHint(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	log := zap.New(core)
	err := status.Error(codes.Unauthenticated, "no secret")

	logReject(peerCtx(t, "10.0.0.1:1"), log, beewatch.Subscriber_ReceiveEvents_FullMethodName, err)
	logReject(peerCtx(t, "10.0.0.2:1"), log, "/svc/A", err)

	if got := logs.All()[0].ContextMap()["hint"]; got != authRejectWatchHint {
		t.Errorf("Watch stream: hint = %v, want the Watch hint", got)
	}
	if got := logs.All()[1].ContextMap()["hint"]; got != authRejectHint {
		t.Errorf("other method: hint = %v, want the generic hint", got)
	}
}
