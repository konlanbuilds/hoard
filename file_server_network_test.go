package main

import (
	"bytes"
	"encoding/gob"
	"errors"
	"io"
	"net"
	"testing"

	"github.com/konlanbuilds/hoard/p2p"
	"github.com/stretchr/testify/require"
)

type transferTestPeer struct {
	net.Conn
	id string
}

func (p *transferTestPeer) Send(data []byte) error {
	_, err := p.Write(data)
	return err
}

func (p *transferTestPeer) CloseStream() {}

func (p *transferTestPeer) AuthenticatedRemoteID() string { return p.id }

type recordingPeer struct {
	net.Conn
	id       string
	sendErr  error
	messages [][]byte
}

func (p *recordingPeer) Send(data []byte) error {
	if p.sendErr != nil {
		return p.sendErr
	}
	p.messages = append(p.messages, append([]byte(nil), data...))
	return nil
}

func (p *recordingPeer) CloseStream() {}

func (p *recordingPeer) AuthenticatedRemoteID() string { return p.id }

func TestSendMessageClosesPeerOnFailure(t *testing.T) {
	fs := NewFileServer(FileServerOptions{})
	failedConn, failedRemote := net.Pipe()
	defer failedRemote.Close()
	failed := &recordingPeer{Conn: failedConn, id: "failed", sendErr: errors.New("send failed")}
	require.NoError(t, fs.OnPeer(failed))

	err := fs.sendMessage(failed, &Message{Payload: MessageGetFile{ID: "node", Key: "key"}})
	require.ErrorContains(t, err, "send failed")
	_, err = failed.Conn.Write([]byte("closed"))
	require.Error(t, err)
}

func TestGetFileResponseStoresDecryptedFile(t *testing.T) {
	key := deriveEncryptionKey([]byte("shared peer secret used by every node"))
	fs := NewFileServer(FileServerOptions{
		ID:                "local",
		EncKey:            key,
		StorageRoot:       t.TempDir(),
		PathTransformFunc: CASPathTransformFunc,
		Transport:         &httpTestTransport{},
	})
	peerConn, senderConn := net.Pipe()
	defer peerConn.Close()
	defer senderConn.Close()
	peer := &transferTestPeer{Conn: peerConn, id: "source"}
	require.NoError(t, fs.OnPeer(peer))

	pending := fs.registerGet("request-1", "example", "source")
	const content = "response payload"
	handleResult := make(chan error, 1)
	go func() {
		handleResult <- fs.handleMessageGetFileResponse("source", MessageGetFileResponse{
			RequestID: "request-1",
			Size:      int64(len(content)) + encryptionOverhead,
			Found:     true,
		})
	}()
	_, err := copyEncrypt(key, bytes.NewBufferString(content), senderConn)
	require.NoError(t, err)
	require.NoError(t, <-handleResult)
	require.NoError(t, <-pending.result)

	_, stored, err := fs.storage.Read("local", "example")
	require.NoError(t, err)
	storedContent, err := io.ReadAll(stored)
	require.NoError(t, err)
	require.NoError(t, stored.Close())
	require.Equal(t, content, string(storedContent))
}

func TestGetFileResponseNotFound(t *testing.T) {
	fs := NewFileServer(FileServerOptions{Transport: &httpTestTransport{}})
	peerConn, remoteConn := net.Pipe()
	defer peerConn.Close()
	defer remoteConn.Close()
	peer := &transferTestPeer{Conn: peerConn, id: "source"}
	require.NoError(t, fs.OnPeer(peer))
	pending := fs.registerGet("request-1", "missing", "source")

	require.NoError(t, fs.handleMessageGetFileResponse("source", MessageGetFileResponse{RequestID: "request-1"}))
	require.ErrorIs(t, <-pending.result, ErrFileNotFound)
}

func TestLateGetFileResponseDrainsStream(t *testing.T) {
	key := deriveEncryptionKey([]byte("shared peer secret used by every node"))
	fs := NewFileServer(FileServerOptions{EncKey: key, Transport: &httpTestTransport{}})
	peerConn, senderConn := net.Pipe()
	defer peerConn.Close()
	defer senderConn.Close()
	peer := &transferTestPeer{Conn: peerConn, id: "source"}
	require.NoError(t, fs.OnPeer(peer))

	const content = "late response"
	sendResult := make(chan error, 1)
	go func() {
		_, err := copyEncrypt(key, bytes.NewBufferString(content), senderConn)
		sendResult <- err
	}()
	require.NoError(t, fs.handleMessageGetFileResponse("source", MessageGetFileResponse{
		RequestID: "timed-out",
		Size:      int64(len(content)) + encryptionOverhead,
		Found:     true,
	}))
	require.NoError(t, <-sendResult)
	require.False(t, fs.storage.Has(fs.ID, "late"))
}

func TestPeerTransferPersistsPlaintextAndFetchesIt(t *testing.T) {
	key := deriveEncryptionKey([]byte("shared peer secret used by every node"))
	fs := NewFileServer(FileServerOptions{
		ID:                "local",
		EncKey:            key,
		StorageRoot:       t.TempDir(),
		PathTransformFunc: CASPathTransformFunc,
		Transport:         &httpTestTransport{},
	})
	const content = "replicated content"

	storeConn, senderConn := net.Pipe()
	defer storeConn.Close()
	defer senderConn.Close()
	storePeer := &transferTestPeer{Conn: storeConn, id: "sender"}
	require.NoError(t, fs.OnPeer(storePeer))
	storeResult := make(chan error, 1)
	go func() {
		storeResult <- fs.handleMessageStoreFile("sender", MessageStoreFile{
			ID: "local", Key: "example", Size: int64(len(content)) + encryptionOverhead,
		})
	}()
	_, err := copyEncrypt(key, bytes.NewBufferString(content), senderConn)
	require.NoError(t, err)
	require.NoError(t, <-storeResult)

	_, stored, err := fs.storage.Read("local", "example")
	require.NoError(t, err)
	storedContent, err := io.ReadAll(stored)
	require.NoError(t, err)
	require.NoError(t, stored.Close())
	require.Equal(t, content, string(storedContent))

	fetchConn, requesterConn := net.Pipe()
	defer fetchConn.Close()
	defer requesterConn.Close()
	fetchPeer := &transferTestPeer{Conn: fetchConn, id: "requester"}
	require.NoError(t, fs.OnPeer(fetchPeer))
	fetchResult := make(chan error, 1)
	go func() {
		fetchResult <- fs.handleMessageGetFile("requester", MessageGetFile{ID: "local", Key: "example"})
	}()

	rpc := p2p.RPC{}
	require.NoError(t, (p2p.DefaultDecoder{}).Decode(requesterConn, &rpc))
	var response Message
	require.NoError(t, gob.NewDecoder(bytes.NewReader(rpc.Payload)).Decode(&response))
	fileResponse, ok := response.Payload.(MessageGetFileResponse)
	require.True(t, ok)
	require.True(t, fileResponse.Found)
	require.Equal(t, int64(len(content))+encryptionOverhead, fileResponse.Size)

	streamRPC := p2p.RPC{}
	require.NoError(t, (p2p.DefaultDecoder{}).Decode(requesterConn, &streamRPC))
	require.True(t, streamRPC.Stream)
	plaintext := new(bytes.Buffer)
	_, err = copyDecrypt(key, io.LimitReader(requesterConn, fileResponse.Size), plaintext)
	require.NoError(t, err)
	require.Equal(t, content, plaintext.String())
	require.NoError(t, <-fetchResult)
}
