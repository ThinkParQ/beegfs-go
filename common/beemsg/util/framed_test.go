package util

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thinkparq/beegfs-crypto/go/beecrypt"
)

func testKeyPair(t *testing.T) *beecrypt.KeyPair {
	t.Helper()
	pem, err := beecrypt.GenerateKeyPair(beecrypt.KeyTypeP384)
	require.NoError(t, err)
	kp, err := beecrypt.LoadKeyPair(pem)
	require.NoError(t, err)
	return kp
}

func TestConnectTCPFramed(t *testing.T) {
	modes := []beecrypt.TransportMode{beecrypt.TransportModePlain, beecrypt.TransportModeAuthenticated, beecrypt.TransportModeEncrypted,
		beecrypt.TransportModeEncryptedFIPS}
	for _, mode := range modes {
		t.Run(fmt.Sprint(mode), func(t *testing.T) { testConnectTCPFramed(t, mode) })
	}
}

const testKxGroup = beecrypt.KxGroupSecP384r1MLKEM1024Fallback

func testConnectTCPFramed(t *testing.T, mode beecrypt.TransportMode) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, server := testKeyPair(t), testKeyPair(t)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				cfg := beecrypt.Config{Role: beecrypt.RoleResponder, Mode: mode, KxGroup: testKxGroup}
				tp, peerID, err := beecrypt.Handshake(ctx, conn, cfg, server,
					func(id beecrypt.KeyPairID) bool { return id == client.ID() })
				if err != nil || peerID != client.ID() {
					return
				}
				fc := NewFramedConn(conn, tp, peerID)
				req := &testMsg{}
				if ReadFrom(ctx, fc, req) == nil {
					WriteTo(ctx, fc, req)
				}
			}()
		}
	}()

	auth := ConnAuth{
		Crypto:  &ConnCrypto{KeyPair: client, Mode: mode, KxGroup: testKxGroup},
		PeerIDs: []beecrypt.KeyPairID{client.ID(), server.ID()},
	}

	conn, err := ConnectTCP(ctx, []string{ln.Addr().String()}, auth, time.Second)
	require.NoError(t, err)
	defer conn.Close()
	require.IsType(t, &FramedConn{}, conn)
	assert.Equal(t, server.ID(), conn.(*FramedConn).PeerID())

	in := testMsg{fieldA: 123, fieldB: make([]byte, beecrypt.MaxPlaintextLen), flags: 50000}
	out := testMsg{}
	require.NoError(t, WriteRead(ctx, conn, &in, &out))
	assert.Equal(t, in, out)

	auth.PeerIDs = []beecrypt.KeyPairID{client.ID()}
	_, err = ConnectTCP(ctx, []string{ln.Addr().String()}, auth, time.Second)
	assert.ErrorIs(t, err, beecrypt.ErrPeerMismatch)
}
