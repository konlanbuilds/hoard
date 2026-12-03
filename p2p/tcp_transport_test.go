package p2p

import (
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTCPTransport(t *testing.T) {
	opts := TCPTransportOpts{
		ListenAddr:    ":3000",
		HandshakeFunc: NOPHandshakeFunc,
		Decoder:       DefaultDecoder{},
	}
	tr := NewTCPTransport(opts)
	assert.Equal(t, tr.ListenAddr, ":3000")

	assert.Nil(t, tr.ListenAndAccept())

}

func TestTCPTransportCallsPeerCloseAfterConnectionEnds(t *testing.T) {
	closed := make(chan Peer, 1)
	tr := NewTCPTransport(TCPTransportOpts{
		HandshakeFunc: NOPHandshakeFunc,
		Decoder:       DefaultDecoder{},
		OnPeer:        func(Peer) error { return nil },
		OnPeerClose:   func(peer Peer) { closed <- peer },
	})
	serverConn, clientConn := net.Pipe()

	go tr.handleConn(serverConn, false)
	require.NoError(t, clientConn.Close())
	select {
	case <-closed:
	case <-time.After(time.Second):
		require.FailNow(t, "timed out waiting for peer close callback")
	}
}
