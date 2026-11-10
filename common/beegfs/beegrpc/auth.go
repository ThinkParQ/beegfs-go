package beegrpc

// BeeGFS connection authentication ("ConnAuth") proves that a caller holds the file system's
// shared secret file, usually /etc/beegfs/conn.auth. The file itself never travels. Every caller
// sends a 64-bit hash of it instead (see util.GenerateAuthSecret). Over gRPC the hash travels as a
// decimal string in the AuthSecretMetadataKey metadata key of every request. The management
// service checks that key. AuthServerOptions lets a Go gRPC server check it the same way.
//
// Clients add the key with WithAuthSecret on NewClientConn. Servers that do not check the key
// ignore it, so a client may always send a secret it holds.

import (
	"context"
	"crypto/subtle"
	"strconv"

	"github.com/thinkparq/beegfs-go/common/beemsg/util"
	"github.com/thinkparq/protobuf/go/beewatch"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const (
	// AuthSecretMetadataKey is the gRPC metadata key that carries the hashed auth secret.
	AuthSecretMetadataKey = "auth-secret"
	// authMissingMessage names the likely causes, because the caller's log is where an operator
	// sees the rejection.
	authMissingMessage = "request requires authentication but no secret was provided: the caller " +
		"may be an older version that cannot send one, or may have authentication disabled"
	// authRejectHint is the hint logged for a rejected call.
	authRejectHint = "the caller must send the hash of the same auth file this service uses"
	// authRejectWatchHint is the hint logged for a rejected Watch event stream.
	authRejectWatchHint = "the caller is BeeGFS Watch delivering file system events: set " +
		"grpc-send-auth-secret = true for this subscriber in the Watch configuration, and make " +
		"sure management.auth-file there holds the same secret as this service. Older Watch " +
		"versions cannot send the secret and must be upgraded"
)

// AuthServerOptions returns the server options that make a gRPC server require secret from every
// caller, on unary and streaming calls alike. Secret is the raw content of the auth file. A nil or
// empty secret returns no options, so the server checks nothing. A call without the key, or with a
// different hash, fails with codes.Unauthenticated before it reaches the handler.
//
// Rejected calls are logged to log at debug level. Log must not be nil when secret is set.
func AuthServerOptions(secret []byte, log *zap.Logger) []grpc.ServerOption {
	if len(secret) == 0 {
		return nil
	}
	want := []byte(strconv.FormatUint(util.GenerateAuthSecret(secret), 10))
	check := func(ctx context.Context, method string) error {
		md, _ := metadata.FromIncomingContext(ctx)
		got := md.Get(AuthSecretMetadataKey)
		var err error
		if len(got) == 0 {
			err = status.Error(codes.Unauthenticated, authMissingMessage)
		} else if subtle.ConstantTimeCompare([]byte(got[0]), want) != 1 {
			err = status.Error(codes.Unauthenticated, "request requires authentication but provided secret doesn't match")
		}
		if err != nil {
			logReject(ctx, log, method, err)
		}
		return err
	}
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if err := check(ctx, info.FullMethod); err != nil {
				return nil, err
			}
			return handler(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if err := check(ss.Context(), info.FullMethod); err != nil {
				return err
			}
			return handler(srv, ss)
		}),
	}
}

// logReject logs a call that failed the auth check, without the secret or hash it sent. It logs
// at debug level only: the caller already gets a clear error, and a higher level would let any
// host that can reach the port flood the log.
func logReject(ctx context.Context, log *zap.Logger, method string, err error) {
	caller := "unknown"
	if p, ok := peer.FromContext(ctx); ok && p.Addr != nil {
		caller = p.Addr.String()
	}
	log.Debug("rejected a call that failed BeeGFS connection authentication",
		zap.String("caller", caller), zap.String("method", method),
		zap.String("reason", status.Convert(err).Message()),
		zap.String("hint", rejectHint(method)))
}

// rejectHint returns the hint for a rejected call to method. Watch sends no secret unless its
// subscriber entry opts in, so the Watch event stream gets a hint that names that setting.
func rejectHint(method string) string {
	if method == beewatch.Subscriber_ReceiveEvents_FullMethodName {
		return authRejectWatchHint
	}
	return authRejectHint
}
