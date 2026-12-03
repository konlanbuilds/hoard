package p2p

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"
)

type HandshakeFunc func(Peer) error

func NOPHandshakeFunc(Peer) error { return nil }

const (
	authProtocol       = "HOARD-AUTH"
	authVersion        = byte(1)
	authNonceSize      = 32
	maxAuthenticatedID = 128
	authHandshakeTTL   = 5 * time.Second
)

var stableIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type authenticatedPeer interface {
	AuthenticatedRemoteID() string
	setAuthenticatedRemoteID(string)
}

// NewAuthenticatedHandshake creates a mutually authenticated HMAC-SHA256
// handshake for peers sharing a secret.
func NewAuthenticatedHandshake(localNodeID string, sharedSecret []byte) (HandshakeFunc, error) {
	if !stableIDPattern.MatchString(localNodeID) {
		return nil, fmt.Errorf("invalid node ID: must be 1-%d safe ASCII characters", maxAuthenticatedID)
	}
	if len(sharedSecret) < 32 {
		return nil, errors.New("shared secret must be at least 32 bytes")
	}
	secret := append([]byte(nil), sharedSecret...)

	return func(peer Peer) error {
		tcpPeer, ok := peer.(*TCPPeer)
		if !ok {
			return errors.New("authenticated handshake requires a TCPPeer")
		}
		if err := peer.SetDeadline(time.Now().Add(authHandshakeTTL)); err != nil {
			return err
		}
		defer func() {
			// A handshake failure closes the connection in the transport.
			if err := peer.SetDeadline(time.Time{}); err != nil {
				_ = peer.Close()
			}
		}()

		localHello := authHello{id: localNodeID}
		if _, err := rand.Read(localHello.nonce[:]); err != nil {
			return fmt.Errorf("generate handshake nonce: %w", err)
		}

		var remoteHello authHello
		var err error
		if tcpPeer.outbound {
			if err := writeAuthHello(peer, localHello); err != nil {
				return err
			}
			remoteHello, err = readAuthHello(peer)
		} else {
			remoteHello, err = readAuthHello(peer)
			if err == nil {
				err = writeAuthHello(peer, localHello)
			}
		}
		if err != nil {
			return err
		}
		if remoteHello.id == localNodeID {
			return errors.New("remote node ID matches local node ID")
		}

		initiatorHello, responderHello := localHello, remoteHello
		localRole, remoteRole := "initiator", "responder"
		if !tcpPeer.outbound {
			initiatorHello, responderHello = remoteHello, localHello
			localRole, remoteRole = "responder", "initiator"
		}
		transcript := authTranscript(initiatorHello, responderHello)
		localMAC := authMAC(secret, transcript, localRole)
		remoteMAC := make([]byte, sha256.Size)
		if tcpPeer.outbound {
			if err := writeFull(peer, localMAC); err != nil {
				return err
			}
			if _, err := io.ReadFull(peer, remoteMAC); err != nil {
				return fmt.Errorf("read peer authentication: %w", err)
			}
		} else {
			if _, err := io.ReadFull(peer, remoteMAC); err != nil {
				return fmt.Errorf("read peer authentication: %w", err)
			}
			if err := writeFull(peer, localMAC); err != nil {
				return err
			}
		}
		expectedMAC := authMAC(secret, transcript, remoteRole)
		if subtle.ConstantTimeCompare(remoteMAC, expectedMAC) != 1 {
			return errors.New("peer authentication failed")
		}
		peer.(authenticatedPeer).setAuthenticatedRemoteID(remoteHello.id)
		return nil
	}, nil
}

type authHello struct {
	id    string
	nonce [authNonceSize]byte
}

func writeAuthHello(w io.Writer, hello authHello) error {
	header := make([]byte, len(authProtocol)+1+2)
	copy(header, authProtocol)
	header[len(authProtocol)] = authVersion
	binary.BigEndian.PutUint16(header[len(authProtocol)+1:], uint16(len(hello.id)))
	if err := writeFull(w, header); err != nil {
		return err
	}
	if err := writeFull(w, []byte(hello.id)); err != nil {
		return err
	}
	return writeFull(w, hello.nonce[:])
}

func readAuthHello(r io.Reader) (authHello, error) {
	var hello authHello
	header := make([]byte, len(authProtocol)+1+2)
	if _, err := io.ReadFull(r, header); err != nil {
		return hello, fmt.Errorf("read handshake header: %w", err)
	}
	if string(header[:len(authProtocol)]) != authProtocol || header[len(authProtocol)] != authVersion {
		return hello, errors.New("invalid handshake protocol or version")
	}
	idLen := int(binary.BigEndian.Uint16(header[len(authProtocol)+1:]))
	if idLen < 1 || idLen > maxAuthenticatedID {
		return hello, errors.New("invalid remote node ID length")
	}
	id := make([]byte, idLen)
	if _, err := io.ReadFull(r, id); err != nil {
		return hello, fmt.Errorf("read remote node ID: %w", err)
	}
	if !stableIDPattern.Match(id) {
		return hello, errors.New("invalid remote node ID")
	}
	hello.id = string(id)
	if _, err := io.ReadFull(r, hello.nonce[:]); err != nil {
		return hello, fmt.Errorf("read handshake nonce: %w", err)
	}
	return hello, nil
}

func authTranscript(initiator, responder authHello) []byte {
	transcript := make([]byte, 0, len(authProtocol)+1+2*(2+maxAuthenticatedID+authNonceSize))
	transcript = append(transcript, authProtocol...)
	transcript = append(transcript, authVersion)
	for _, hello := range []authHello{initiator, responder} {
		var idLength [2]byte
		binary.BigEndian.PutUint16(idLength[:], uint16(len(hello.id)))
		transcript = append(transcript, idLength[:]...)
		transcript = append(transcript, hello.id...)
		transcript = append(transcript, hello.nonce[:]...)
	}
	return transcript
}

func authMAC(secret, transcript []byte, role string) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(transcript)
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write([]byte(role))
	return mac.Sum(nil)
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
