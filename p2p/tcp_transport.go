package p2p

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
)

// TCPPeer wraps a TCP connection to a remote node.
type TCPPeer struct {
	net.Conn

	outbound bool

	streamMu           sync.Mutex
	streamReady        chan struct{}
	streamDone         chan struct{}
	streamCoordination bool
	streamActive       bool
	streamReadyClosed  bool
	streamDoneClosed   bool
	streamClosed       bool

	authenticatedRemoteID string
}

func NewTCPPeer(conn net.Conn, outbound bool) *TCPPeer {
	return &TCPPeer{
		Conn:     conn,
		outbound: outbound,
	}
}

func (p *TCPPeer) AuthenticatedRemoteID() string {
	return p.authenticatedRemoteID
}

func (p *TCPPeer) setAuthenticatedRemoteID(id string) {
	p.authenticatedRemoteID = id
}

func (p *TCPPeer) CloseStream() {
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	if p.streamActive && !p.streamDoneClosed {
		close(p.streamDone)
		p.streamDoneClosed = true
	}
}

func (p *TCPPeer) enableStreamCoordination() {
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	p.streamCoordination = true
	p.streamReady = make(chan struct{})
}

func (p *TCPPeer) beginStream() bool {
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	if p.streamClosed {
		return false
	}
	p.streamActive = true
	p.streamDone = make(chan struct{})
	p.streamDoneClosed = false
	if !p.streamReadyClosed {
		close(p.streamReady)
		p.streamReadyClosed = true
	}
	return true
}

func (p *TCPPeer) waitForStream() {
	p.streamMu.Lock()
	done := p.streamDone
	p.streamMu.Unlock()

	<-done

	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	if p.streamDone == done {
		p.streamActive = false
		p.streamDone = nil
		p.streamDoneClosed = false
		p.streamReady = make(chan struct{})
		p.streamReadyClosed = false
	}
}

func (p *TCPPeer) Read(b []byte) (int, error) {
	p.streamMu.Lock()
	if !p.streamCoordination {
		p.streamMu.Unlock()
		return p.Conn.Read(b)
	}
	ready := p.streamReady
	p.streamMu.Unlock()

	<-ready
	p.streamMu.Lock()
	closed := p.streamClosed
	p.streamMu.Unlock()
	if closed {
		return 0, net.ErrClosed
	}
	return p.Conn.Read(b)
}

func (p *TCPPeer) Close() error {
	p.streamMu.Lock()
	if !p.streamClosed {
		p.streamClosed = true
		if p.streamCoordination && !p.streamReadyClosed {
			close(p.streamReady)
			p.streamReadyClosed = true
		}
		if p.streamActive && !p.streamDoneClosed {
			close(p.streamDone)
			p.streamDoneClosed = true
		}
	}
	p.streamMu.Unlock()
	return p.Conn.Close()
}

func (p *TCPPeer) Write(b []byte) (int, error) {
	n := 0
	for n < len(b) {
		written, err := p.Conn.Write(b[n:])
		n += written
		if err != nil {
			return n, err
		}
		if written == 0 {
			return n, io.ErrShortWrite
		}
	}
	return n, nil
}

func (p *TCPPeer) Send(b []byte) error {
	_, err := p.Write(b)
	return err
}

type TCPTransportOpts struct {
	ListenAddr    string
	HandshakeFunc HandshakeFunc
	Decoder       Decoder
	OnPeer        func(Peer) error
	OnPeerClose   func(Peer)
}

type TCPTransport struct {
	TCPTransportOpts
	listener net.Listener
	rpcchan  chan RPC
}

func NewTCPTransport(opts TCPTransportOpts) *TCPTransport {
	return &TCPTransport{
		TCPTransportOpts: opts,
		rpcchan:          make(chan RPC, 1024),
	}
}

// Addr returns the address the transport listens on.
func (t *TCPTransport) Addr() string {
	return t.ListenAddr
}

// Consume returns the channel of incoming RPCs.
func (t *TCPTransport) Consume() <-chan RPC {
	return t.rpcchan
}

// Close stops the TCP listener.
func (t *TCPTransport) Close() error {
	return t.listener.Close()
}

func (t *TCPTransport) ListenAndAccept() error {
	var err error

	t.listener, err = net.Listen("tcp", t.ListenAddr)
	if err != nil {
		return err
	}
	go t.startAcceptLoop()
	log.Printf("TCP transport listening on port: %s", t.ListenAddr)
	return nil
}

func (t *TCPTransport) startAcceptLoop() {
	for {
		conn, err := t.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}

		if err != nil {
			fmt.Printf("TCP accept error: %s\n", err)
		}

		go t.handleConn(conn, false)
	}
}

func (t *TCPTransport) handleConn(conn net.Conn, outbound bool) {
	var err error
	peer := NewTCPPeer(conn, outbound)
	registered := false
	defer func() {
		if registered && t.OnPeerClose != nil {
			t.OnPeerClose(peer)
		}
		fmt.Printf("dropping peer connection: %s", err)
		peer.Close()
	}()

	if err = t.HandshakeFunc(peer); err != nil {
		return
	}
	peer.enableStreamCoordination()

	if t.OnPeer != nil {
		if err := t.OnPeer(peer); err != nil {
			return
		}
	}
	registered = true
	for {
		rpc := RPC{}
		err = t.Decoder.Decode(conn, &rpc)

		if err != nil {
			return
		}

		rpc.From = peer.AuthenticatedRemoteID()
		if rpc.From == "" {
			rpc.From = conn.RemoteAddr().String()
		}

		if rpc.Stream {
			if !peer.beginStream() {
				return
			}
			fmt.Printf("[%s] incoming stream, waiting...\n", conn.RemoteAddr())
			peer.waitForStream()
			fmt.Printf("[%s] stream closed, resuming read loop\n", conn.RemoteAddr())
			continue
		}

		t.rpcchan <- rpc
	}
}

func (t *TCPTransport) Dial(addr string) error {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return err
	}
	go t.handleConn(conn, true)
	return nil
}
