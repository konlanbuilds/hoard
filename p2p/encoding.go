package p2p

import (
	"encoding/binary"
	"encoding/gob"
	"errors"
	"io"
)

const maxMessageSize = 1 << 20

type Decoder interface {
	Decode(io.Reader, *RPC) error
}

type GOBDecoder struct{}

func (dec GOBDecoder) Decode(r io.Reader, msg *RPC) error {
	return gob.NewDecoder(r).Decode(msg)
}

type DefaultDecoder struct{}

func (dec DefaultDecoder) Decode(r io.Reader, msg *RPC) error {

	peekBuf := make([]byte, 1)
	if _, err := io.ReadFull(r, peekBuf); err != nil {
		return err
	}

	// Streams carry raw bytes instead of a decoded RPC.
	stream := peekBuf[0] == IncomingStream
	if stream {
		msg.Stream = true
		return nil
	}
	if peekBuf[0] != IncomingMessage {
		return errors.New("unknown message type")
	}

	var size [4]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return err
	}
	messageSize := binary.BigEndian.Uint32(size[:])
	if messageSize == 0 || messageSize > maxMessageSize {
		return errors.New("invalid message size")
	}

	msg.Payload = make([]byte, messageSize)
	_, err := io.ReadFull(r, msg.Payload)
	return err
}

// EncodeMessage frames a payload for the default transport decoder.
func EncodeMessage(payload []byte) ([]byte, error) {
	if len(payload) == 0 || len(payload) > maxMessageSize {
		return nil, errors.New("invalid message size")
	}

	frame := make([]byte, 1+4+len(payload))
	frame[0] = IncomingMessage
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	return frame, nil
}
