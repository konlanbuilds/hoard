package main

import (
	"net"
	"testing"

	"github.com/konlanbuilds/hoard/p2p"
	"github.com/stretchr/testify/require"
)

type authenticatedTestPeer struct {
	net.Conn
	id string
}

func (p *authenticatedTestPeer) Send([]byte) error { return nil }
func (p *authenticatedTestPeer) CloseStream()      {}
func (p *authenticatedTestPeer) AuthenticatedRemoteID() string {
	return p.id
}

func TestPeerIdentityDisconnectRemovesOnlyCurrentConnection(t *testing.T) {
	fs := NewFileServer(FileServerOptions{})
	firstConn, firstRemote := net.Pipe()
	defer firstRemote.Close()
	first := &authenticatedTestPeer{Conn: firstConn, id: "remote-node"}
	require.NoError(t, fs.OnPeer(first))
	require.Error(t, fs.OnPeer(first))

	fs.OnPeerClosed(first)
	_, exists := fs.getPeer("remote-node")
	require.False(t, exists)

	secondConn, secondRemote := net.Pipe()
	defer secondRemote.Close()
	second := &authenticatedTestPeer{Conn: secondConn, id: "remote-node"}
	require.NoError(t, fs.OnPeer(second))
	fs.OnPeerClosed(first)

	peer, exists := fs.getPeer("remote-node")
	require.True(t, exists)
	require.Same(t, second, peer)
	fs.OnPeerClosed(second)
}

var _ p2p.Peer = (*authenticatedTestPeer)(nil)
