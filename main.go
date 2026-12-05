package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/konlanbuilds/hoard/p2p"
)

func makeServer(listenAddr, nodeID string, secret []byte, nodes ...string) (*FileServer, error) {
	handshake, err := p2p.NewAuthenticatedHandshake(nodeID, secret)
	if err != nil {
		return nil, err
	}
	tcpTransportOpts := p2p.TCPTransportOpts{
		ListenAddr:    listenAddr,
		HandshakeFunc: handshake,
		Decoder:       p2p.DefaultDecoder{},
	}

	tcpTransport := p2p.NewTCPTransport(tcpTransportOpts)
	fileServerOptions := FileServerOptions{
		EncKey:            deriveEncryptionKey(secret),
		StorageRoot:       "hoard_" + listenAddr + "_network",
		PathTransformFunc: CASPathTransformFunc,
		Transport:         tcpTransport,
		BootstrapNodes:    nodes,
	}

	fs := NewFileServer(fileServerOptions)

	tcpTransport.OnPeer = fs.OnPeer
	tcpTransport.OnPeerClose = fs.OnPeerClosed
	return fs, nil
}

func main() {
	p2pAddr := envOrDefault("HOARD_P2P_ADDR", ":3000")
	httpAddr := envOrDefault("HOARD_HTTP_ADDR", ":8080")
	var bootstrap []string
	if value := os.Getenv("HOARD_BOOTSTRAP"); value != "" {
		bootstrap = strings.Split(value, ",")
	}

	nodeID, hasNodeID := os.LookupEnv("HOARD_NODE_ID")
	secret, hasSecret := os.LookupEnv("HOARD_P2P_SECRET")
	if !hasNodeID || !hasSecret {
		log.Fatal("HOARD_NODE_ID and HOARD_P2P_SECRET must be set")
	}
	fs, err := makeServer(p2pAddr, nodeID, []byte(secret), bootstrap...)
	if err != nil {
		log.Fatalf("invalid peer authentication configuration: %v", err)
	}
	httpServer := NewHTTPServer(fs, HTTPServerOptions{Addr: httpAddr})
	startErr := make(chan error, 1)
	go func() { startErr <- fs.Start() }()
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			startErr <- err
		}
	}()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	select {
	case sig := <-signals:
		log.Printf("received %s, shutting down", sig)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			log.Printf("HTTP shutdown error: %v", err)
		}
		fs.Quit()
	case err := <-startErr:
		if err != nil {
			log.Fatal(err)
		}
	}
}

func envOrDefault(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
