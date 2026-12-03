package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-go/common/logger"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/config"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/server"
	"github.com/thinkparq/beegfs-go/rst/remote/internal/worker"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

// TestWarnDeprecatedMgmtdAuth checks that Remote warns when the deprecated management.auth-file
// or management.auth-disable setting is set, and only then. An empty auth-file and
// auth-disable = false mean unset.
func TestWarnDeprecatedMgmtdAuth(t *testing.T) {
	testCases := []struct {
		name        string
		authFile    string
		authDisable bool
		wantWarn    bool
	}{
		{"unset", "", false, false},
		{"authFile", "/etc/beegfs/conn.auth", false, true},
		{"authDisable", "", true, true},
		{"both", "/etc/beegfs/conn.auth", true, true},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			core, logs := observer.New(zapcore.DebugLevel)
			cfg := config.MgmtdConfig{}
			//lint:ignore SA1019 the test sets the deprecated settings it checks.
			cfg.AuthFile, cfg.AuthDisable = tc.authFile, tc.authDisable

			warnDeprecatedMgmtdAuth(&logger.Logger{Logger: zap.New(core)}, cfg)

			if !tc.wantWarn {
				assert.Zero(t, logs.Len())
				return
			}
			require.Equal(t, 1, logs.Len())
			entry := logs.All()[0]
			assert.Equal(t, zapcore.WarnLevel, entry.Level)
			assert.Contains(t, entry.Message, "ignoring the deprecated")
			fields := entry.ContextMap()
			assert.Equal(t, tc.authFile, fields["management.auth-file"])
			assert.Equal(t, tc.authDisable, fields["management.auth-disable"])
		})
	}
}

// TestWarnLoopbackMgmtdAddress checks that Remote warns only when a loopback management.address
// would be pushed to a Sync node on another host.
func TestWarnLoopbackMgmtdAddress(t *testing.T) {
	local := []worker.Config{{Address: "localhost:9011"}, {Address: "127.0.0.1:9012"}}
	remote := append(local, worker.Config{Address: "sync01:9011"})
	testCases := []struct {
		name     string
		address  string
		workers  []worker.Config
		wantWarn bool
	}{
		{"loopbackIPRemoteWorker", "127.0.0.1:8010", remote, true},
		{"localhostRemoteWorker", "localhost:8010", remote, true},
		{"ipv6LoopbackRemoteWorker", "[::1]:8010", remote, true},
		{"loopbackLocalWorkers", "127.0.0.1:8010", local, false},
		{"autoRemoteWorker", "auto", remote, false},
		{"explicitRemoteWorker", "mgmtd:8010", remote, false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			core, logs := observer.New(zapcore.DebugLevel)
			warnLoopbackMgmtdAddress(&logger.Logger{Logger: zap.New(core)}, tc.address, tc.workers)
			if !tc.wantWarn {
				assert.Zero(t, logs.Len())
				return
			}
			require.Equal(t, 1, logs.Len())
			assert.Equal(t, "sync01:9011", logs.All()[0].ContextMap()["worker"])
		})
	}
}

// TestNewBeeRemoteNode checks the description of Remote pushed to Sync nodes. It carries Remote's
// address and management settings, and never the secret. "auto" is pushed unchanged, so each Sync
// node uses its own client.
func TestNewBeeRemoteNode(t *testing.T) {
	cfg := &config.AppConfig{
		Server: server.Config{Address: "remote:9010"},
		Management: config.MgmtdConfig{
			Address:                "auto",
			TLSDisableVerification: true,
			UseProxy:               true,
		},
	}
	//lint:ignore SA1019 a deprecated auth-file must not leak into the pushed description.
	cfg.Management.AuthFile = "/etc/beegfs/conn.auth"

	node := newBeeRemoteNode("0", cfg, []byte("cert"))
	assert.Equal(t, "0", node.GetId())
	assert.Equal(t, "remote:9010", node.GetAddress())
	assert.Equal(t, "auto", node.GetMgmtdAddress())
	assert.Equal(t, []byte("cert"), node.GetMgmtdTlsCert())
	assert.True(t, node.GetMgmtdTlsDisableVerification())
	assert.False(t, node.GetMgmtdTlsDisable())
	assert.True(t, node.GetMgmtdUseProxy())
	assert.Empty(t, node.GetAuthSecret(), "the secret must never be pushed to Sync nodes")
	assert.False(t, node.GetAuthDisable())
}
