package p2p

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAuthenticatedHandshakeExchangesIdentity(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	initiatorHandshake, err := NewAuthenticatedHandshake("node-a", secret)
	require.NoError(t, err)
	responderHandshake, err := NewAuthenticatedHandshake("node-b", secret)
	require.NoError(t, err)

	initiatorConn, responderConn := net.Pipe()
	initiator := NewTCPPeer(initiatorConn, true)
	responder := NewTCPPeer(responderConn, false)

	results := make(chan error, 2)
	go func() { results <- initiatorHandshake(initiator) }()
	go func() { results <- responderHandshake(responder) }()
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	require.Equal(t, "node-b", initiator.AuthenticatedRemoteID())
	require.Equal(t, "node-a", responder.AuthenticatedRemoteID())
	initiator.Close()
	responder.Close()
}

func TestAuthenticatedHandshakeRejectsWrongSecret(t *testing.T) {
	initiatorHandshake, err := NewAuthenticatedHandshake("node-a", []byte("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	responderHandshake, err := NewAuthenticatedHandshake("node-b", []byte("abcdef0123456789abcdef0123456789"))
	require.NoError(t, err)

	initiatorConn, responderConn := net.Pipe()
	initiator := NewTCPPeer(initiatorConn, true)
	responder := NewTCPPeer(responderConn, false)
	results := make(chan error, 2)
	go func() { results <- initiatorHandshake(initiator) }()
	go func() { results <- responderHandshake(responder) }()
	require.Error(t, <-results)
	require.Error(t, <-results)
	require.Empty(t, initiator.AuthenticatedRemoteID())
	require.Empty(t, responder.AuthenticatedRemoteID())
	initiator.Close()
	responder.Close()
}

func TestAuthenticatedHandshakeRejectsInvalidProtocol(t *testing.T) {
	handshake, err := NewAuthenticatedHandshake("node-a", []byte("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	local, remote := net.Pipe()
	peer := NewTCPPeer(local, false)
	go func() {
		_, _ = remote.Write(make([]byte, len(authProtocol)+3))
		_ = remote.Close()
	}()
	require.Error(t, handshake(peer))
	peer.Close()
}

func TestNewAuthenticatedHandshakeValidatesConfiguration(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	for _, id := range []string{"", "node id", "node/one", string(make([]byte, maxAuthenticatedID+1))} {
		_, err := NewAuthenticatedHandshake(id, secret)
		require.Error(t, err, "ID %q should be rejected", id)
	}
	for _, shortSecret := range [][]byte{nil, make([]byte, 31)} {
		_, err := NewAuthenticatedHandshake("node-a", shortSecret)
		require.Error(t, err)
	}
}
