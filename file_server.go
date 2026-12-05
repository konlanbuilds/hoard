package main

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	"github.com/konlanbuilds/hoard/p2p"
)

type FileServerOptions struct {
	ID                string
	EncKey            []byte
	StorageRoot       string
	PathTransformFunc PathTransformFunc
	Transport         p2p.Transport
	BootstrapNodes    []string
}

type FileServer struct {
	FileServerOptions

	peerLock  sync.Mutex
	writeLock sync.Mutex
	storeLock sync.Mutex
	quitOnce  sync.Once
	getLock   sync.Mutex
	pendingMu sync.Mutex
	peers     map[string]p2p.Peer
	pending   map[string]*pendingGet
	storage   *Storage
	quickChan chan struct{}
}

type pendingGet struct {
	key    string
	peerID string
	result chan error
}

func NewFileServer(opts FileServerOptions) *FileServer {
	storageOptions := StorageOpts{
		Root:          opts.StorageRoot,
		TransFormFunc: opts.PathTransformFunc,
	}
	if len(opts.ID) == 0 {
		opts.ID = generateID()
	}
	return &FileServer{
		FileServerOptions: opts,
		storage:           NewStorage(storageOptions),
		quickChan:         make(chan struct{}),
		peers:             make(map[string]p2p.Peer),
		pending:           make(map[string]*pendingGet),
	}
}

func encodeMessage(msg *Message) ([]byte, error) {
	buf := new(bytes.Buffer)
	if err := gob.NewEncoder(buf).Encode(msg); err != nil {
		return nil, err
	}
	return p2p.EncodeMessage(buf.Bytes())
}

func (fs *FileServer) sendMessage(peer p2p.Peer, msg *Message) error {
	frame, err := encodeMessage(msg)
	if err != nil {
		return err
	}

	fs.writeLock.Lock()
	err = peer.Send(frame)
	fs.writeLock.Unlock()
	if err != nil {
		return errors.Join(fmt.Errorf("send message to peer %s: %w", peer.RemoteAddr(), err), peer.Close())
	}
	return nil
}

func (fs *FileServer) registerGet(requestID, key string, peerID string) *pendingGet {
	request := &pendingGet{key: key, peerID: peerID, result: make(chan error, 1)}
	fs.pendingMu.Lock()
	fs.pending[requestID] = request
	fs.pendingMu.Unlock()
	return request
}

func (fs *FileServer) takeGet(requestID string) *pendingGet {
	fs.pendingMu.Lock()
	defer fs.pendingMu.Unlock()
	request := fs.pending[requestID]
	delete(fs.pending, requestID)
	return request
}

func (fs *FileServer) takeGetFromPeer(requestID, peerID string) *pendingGet {
	fs.pendingMu.Lock()
	defer fs.pendingMu.Unlock()
	request := fs.pending[requestID]
	if request == nil || request.peerID != peerID {
		return nil
	}
	delete(fs.pending, requestID)
	return request
}

func (fs *FileServer) peersSnapshot() []p2p.Peer {
	fs.peerLock.Lock()
	defer fs.peerLock.Unlock()

	peers := make([]p2p.Peer, 0, len(fs.peers))
	for _, peer := range fs.peers {
		peers = append(peers, peer)
	}
	return peers
}

func (fs *FileServer) getPeer(from string) (p2p.Peer, bool) {
	fs.peerLock.Lock()
	defer fs.peerLock.Unlock()

	peer, ok := fs.peers[from]
	return peer, ok
}

func peerMapID(peer p2p.Peer) string {
	if authenticated, ok := peer.(interface{ AuthenticatedRemoteID() string }); ok {
		if id := authenticated.AuthenticatedRemoteID(); id != "" {
			return id
		}
	}
	return peer.RemoteAddr().String()
}

func (fs *FileServer) PeerAddresses() []string {
	fs.peerLock.Lock()
	defer fs.peerLock.Unlock()

	peers := make([]string, 0, len(fs.peers))
	for _, peer := range fs.peers {
		peers = append(peers, peer.RemoteAddr().String())
	}
	return peers
}

// HasData reports whether the local node has the file.
func (fs *FileServer) HasData(key string) bool {
	return fs.storage.Has(fs.ID, key)
}

type Message struct {
	Payload any
}

type MessageStoreFile struct {
	ID   string
	Key  string
	Size int64
}

type MessageGetFile struct {
	ID        string
	Key       string
	RequestID string
}

type MessageGetFileResponse struct {
	RequestID string
	Size      int64
	Found     bool
}

func (fs *FileServer) GetData(key string) (io.ReadCloser, error) {
	if fs.storage.Has(fs.ID, key) {
		fmt.Printf("[%s] serving file (%s) from local disk\n", fs.Transport.Addr(), key)
		_, r, err := fs.storage.Read(fs.ID, key)
		return r, err
	}

	fmt.Printf("[%s] does not have file (%s) locally, fetching from network...\n", fs.Transport.Addr(), key)

	fs.getLock.Lock()
	defer fs.getLock.Unlock()

	var requestErr error
	for _, peer := range fs.peersSnapshot() {
		requestID := generateID()
		pending := fs.registerGet(requestID, key, peerMapID(peer))
		message := Message{
			Payload: MessageGetFile{
				ID:        fs.ID,
				Key:       key,
				RequestID: requestID,
			},
		}
		if err := fs.sendMessage(peer, &message); err != nil {
			fs.takeGet(requestID)
			requestErr = errors.Join(requestErr, err)
			continue
		}

		timer := time.NewTimer(30 * time.Second)
		select {
		case err := <-pending.result:
			timer.Stop()
			if errors.Is(err, ErrFileNotFound) {
				continue
			}
			if err != nil {
				return nil, err
			}
			_, reader, err := fs.storage.Read(fs.ID, key)
			return reader, err
		case <-timer.C:
			fs.takeGet(requestID)
			requestErr = errors.Join(requestErr, fmt.Errorf("peer %s did not respond: %w", peer.RemoteAddr(), context.DeadlineExceeded))
		}
	}

	if requestErr != nil {
		return nil, requestErr
	}
	return nil, fmt.Errorf("file (%s) was not found on any peer: %w", key, ErrFileNotFound)
}

func (fs *FileServer) StoreData(id, key string, r io.Reader) error {
	fs.storeLock.Lock()
	defer fs.storeLock.Unlock()

	spool, err := os.CreateTemp("", "hoard-upload-*")
	if err != nil {
		return err
	}
	spoolName := spool.Name()
	defer os.Remove(spoolName)

	size, copyErr := io.Copy(spool, r)
	if err := spool.Close(); err != nil && copyErr == nil {
		copyErr = err
	}
	if copyErr != nil {
		return copyErr
	}

	frame, err := encodeMessage(&Message{
		Payload: MessageStoreFile{
			ID:   id,
			Key:  key,
			Size: size + encryptionOverhead,
		},
	})
	if err != nil {
		return err
	}

	file, err := os.Open(spoolName)
	if err != nil {
		return err
	}

	peers := fs.peersSnapshot()
	replicationErr := func() error {
		fs.writeLock.Lock()
		defer fs.writeLock.Unlock()

		var replicationErr error
		streamPeers := make([]p2p.Peer, 0, len(peers))
		for _, peer := range peers {
			if err := peer.Send(frame); err != nil {
				closeErr := peer.Close()
				replicationErr = errors.Join(replicationErr, fmt.Errorf("send file metadata to peer %s: %w", peer.RemoteAddr(), err), closeErr)
				continue
			}
			streamPeers = append(streamPeers, peer)
		}

		for _, peer := range streamPeers {
			if _, err := file.Seek(0, io.SeekStart); err != nil {
				for _, pendingPeer := range streamPeers {
					_ = pendingPeer.Close()
				}
				return errors.Join(replicationErr, err)
			}
			if err := peer.Send([]byte{p2p.IncomingStream}); err != nil {
				_ = peer.Close()
				replicationErr = errors.Join(replicationErr, fmt.Errorf("start stream to peer %s: %w", peer.RemoteAddr(), err))
				continue
			}
			n, err := copyEncrypt(fs.EncKey, file, peer)
			if err != nil {
				_ = peer.Close()
				replicationErr = errors.Join(replicationErr, fmt.Errorf("stream file to peer %s: %w", peer.RemoteAddr(), err))
				continue
			}
			fmt.Printf("[%s] streamed (%d) bytes to %s\n", fs.Transport.Addr(), n, peer.RemoteAddr())
		}
		return replicationErr
	}()

	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return errors.Join(replicationErr, err, file.Close())
	}
	_, writeErr := fs.storage.Write(id, key, file)
	closeErr := file.Close()
	if writeErr != nil || closeErr != nil {
		return errors.Join(replicationErr, writeErr, closeErr)
	}

	fmt.Printf("[%s] received and written (%d) bytes to disk: ", fs.Transport.Addr(), size)

	return replicationErr
}

func (fs *FileServer) DeleteData(key string) error {
	fs.storeLock.Lock()
	defer fs.storeLock.Unlock()
	return fs.storage.Delete(fs.ID, key)
}

func (fs *FileServer) Quit() {
	fs.quitOnce.Do(func() {
		close(fs.quickChan)
	})
}

func (fs *FileServer) OnPeer(p p2p.Peer) error {
	fs.peerLock.Lock()
	defer fs.peerLock.Unlock()

	id := peerMapID(p)
	if _, exists := fs.peers[id]; exists {
		return fmt.Errorf("peer %s is already connected", id)
	}
	fs.peers[id] = p
	log.Printf("Connected with remote %s\n", id)
	return nil
}

func (fs *FileServer) OnPeerClosed(p p2p.Peer) {
	id := peerMapID(p)
	fs.peerLock.Lock()
	defer fs.peerLock.Unlock()

	if current, ok := fs.peers[id]; ok && current == p {
		delete(fs.peers, id)
	}
}

func (fs *FileServer) loop() {

	defer func() {
		log.Println("File server stopped due to error or user quit action")
		fs.Transport.Close()
	}()
	for {
		select {
		case rpc := <-fs.Transport.Consume():
			var message Message
			if err := gob.NewDecoder(bytes.NewReader(rpc.Payload)).Decode(&message); err != nil {
				log.Println("decoding error: ", err)
				continue
			}
			if err := fs.handleMessage(rpc.From, &message); err != nil {
				log.Println("handle message error: ", err)
			}
		case <-fs.quickChan:
			return

		}
	}
}

func (fs *FileServer) handleMessage(from string, message *Message) error {
	switch v := message.Payload.(type) {
	case MessageStoreFile:
		return fs.handleMessageStoreFile(from, v)
	case MessageGetFile:
		return fs.handleMessageGetFile(from, v)
	case MessageGetFileResponse:
		return fs.handleMessageGetFileResponse(from, v)
	}

	return nil
}

func (fs *FileServer) handleMessageGetFile(from string, msg MessageGetFile) error {
	peer, ok := fs.getPeer(from)
	if !ok {
		return fmt.Errorf("peer %s not in map", from)
	}

	if !fs.storage.Has(msg.ID, msg.Key) {
		return fs.sendMessage(peer, &Message{
			Payload: MessageGetFileResponse{RequestID: msg.RequestID},
		})
	}

	fileSize, r, err := fs.storage.Read(msg.ID, msg.Key)
	if err != nil {
		return err
	}
	defer r.Close()

	response, err := encodeMessage(&Message{
		Payload: MessageGetFileResponse{
			RequestID: msg.RequestID,
			Size:      fileSize + encryptionOverhead,
			Found:     true,
		},
	})
	if err != nil {
		return err
	}

	fs.writeLock.Lock()
	defer fs.writeLock.Unlock()

	if err := peer.Send(response); err != nil {
		return errors.Join(fmt.Errorf("send file response to peer %s: %w", peer.RemoteAddr(), err), peer.Close())
	}
	if err := peer.Send([]byte{p2p.IncomingStream}); err != nil {
		return errors.Join(fmt.Errorf("start file response stream to peer %s: %w", peer.RemoteAddr(), err), peer.Close())
	}

	n, err := copyEncrypt(fs.EncKey, r, peer)
	if err != nil {
		return errors.Join(fmt.Errorf("stream file to peer %s: %w", peer.RemoteAddr(), err), peer.Close())
	}
	fmt.Printf("[%s] written %d bytes over the network to %s\n", fs.Transport.Addr(), n, from)
	return nil
}

func (fs *FileServer) handleMessageGetFileResponse(from string, msg MessageGetFileResponse) error {
	pending := fs.takeGetFromPeer(msg.RequestID, from)
	peer, ok := fs.getPeer(from)
	if !ok {
		return fmt.Errorf("peer %s not in map", from)
	}

	if pending == nil {
		if msg.Found {
			if msg.Size < encryptionOverhead {
				err := fmt.Errorf("invalid late file response size %d from peer %s", msg.Size, from)
				_ = peer.Close()
				return err
			}
			_, err := io.CopyN(io.Discard, peer, msg.Size)
			peer.CloseStream()
			if err != nil {
				_ = peer.Close()
				return fmt.Errorf("discard late file response from peer %s: %w", from, err)
			}
		}
		return nil
	}

	if !msg.Found {
		pending.result <- ErrFileNotFound
		return nil
	}
	if msg.Size < encryptionOverhead {
		err := fmt.Errorf("invalid file response size %d from peer %s", msg.Size, from)
		_ = peer.Close()
		pending.result <- err
		return err
	}
	n, err := fs.storage.WriteDecrypt(fs.EncKey, fs.ID, pending.key, io.LimitReader(peer, msg.Size))
	peer.CloseStream()
	if err != nil {
		_ = peer.Close()
		pending.result <- err
		return err
	}
	fmt.Printf("[%s] received %d bytes from %s\n", fs.Transport.Addr(), n, from)
	pending.result <- nil
	return nil
}

func (fs *FileServer) handleMessageStoreFile(from string, message MessageStoreFile) error {
	peer, ok := fs.getPeer(from)
	if !ok {
		return fmt.Errorf("peer (%s) could not be found in the peer list", from)
	}
	defer peer.CloseStream()

	n, err := fs.storage.WriteDecrypt(fs.EncKey, message.ID, message.Key, io.LimitReader(peer, message.Size))
	if err != nil {
		_ = peer.Close()
		return err
	}
	fmt.Printf("[%s] written %d bytes to disk\n", fs.Transport.Addr(), n)

	peer.CloseStream()
	return nil
}

func (fs *FileServer) bootstrapNetwork() {
	for _, addr := range fs.BootstrapNodes {
		if len(addr) == 0 {
			continue
		}
		go func(addr string) {
			fmt.Printf("[%s] attempting to connect with remote %s\n", fs.Transport.Addr(), addr)
			if err := fs.Transport.Dial(addr); err != nil {
				log.Println("dial error: ", err)
			}
		}(addr)
	}
}

func (fs *FileServer) Start() error {
	fmt.Printf("[%s] starting file server...\n", fs.Transport.Addr())
	if err := fs.Transport.ListenAndAccept(); err != nil {
		return err
	}

	fs.bootstrapNetwork()

	fs.loop()
	return nil
}

func init() {
	gob.Register(MessageStoreFile{})
	gob.Register(MessageGetFile{})
	gob.Register(MessageGetFileResponse{})
}
