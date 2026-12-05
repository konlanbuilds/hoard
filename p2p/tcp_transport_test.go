package p2p

import (
	"io"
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

func TestTCPTransportCoordinatesStreamReads(t *testing.T) {
	connected := make(chan Peer, 1)
	tr := NewTCPTransport(TCPTransportOpts{
		HandshakeFunc: NOPHandshakeFunc,
		Decoder:       DefaultDecoder{},
		OnPeer:        func(peer Peer) error { connected <- peer; return nil },
	})
	serverConn, clientConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		tr.handleConn(serverConn, false)
		close(done)
	}()
	defer clientConn.Close()

	peer := <-connected
	frame, err := EncodeMessage([]byte("metadata"))
	require.NoError(t, err)
	_, err = clientConn.Write(frame)
	require.NoError(t, err)

	rpc := <-tr.Consume()
	require.Equal(t, []byte("metadata"), rpc.Payload)

	type streamResult struct {
		payload []byte
		err     error
	}
	readResult := make(chan streamResult, 1)
	go func() {
		payload := make([]byte, len("stream data"))
		_, err := io.ReadFull(peer, payload)
		readResult <- streamResult{payload: payload, err: err}
	}()
	_, err = clientConn.Write(append([]byte{IncomingStream}, []byte("stream data")...))
	require.NoError(t, err)
	result := <-readResult
	require.NoError(t, result.err)
	require.Equal(t, "stream data", string(result.payload))
	peer.CloseStream()

	require.NoError(t, clientConn.Close())
	select {
	case <-done:
	case <-time.After(time.Second):
		require.FailNow(t, "timed out waiting for connection handler to close")
	}
}

func TestTCPPeerCloseUnblocksStreamRead(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	peer := NewTCPPeer(local, false)
	peer.enableStreamCoordination()

	readResult := make(chan error, 1)
	go func() {
		_, err := peer.Read(make([]byte, 1))
		readResult <- err
	}()
	require.NoError(t, peer.Close())
	select {
	case err := <-readResult:
		require.ErrorIs(t, err, net.ErrClosed)
	case <-time.After(time.Second):
		require.FailNow(t, "timed out waiting for blocked stream read")
	}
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
