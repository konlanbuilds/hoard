package p2p

import (
	"bytes"
	"encoding/binary"
	"io"
	"testing"
)

type chunkReader struct {
	reader io.Reader
	size   int
}

func (r chunkReader) Read(p []byte) (int, error) {
	if len(p) > r.size {
		p = p[:r.size]
	}
	return r.reader.Read(p)
}

func TestDefaultDecoderReadsCompleteFramedMessage(t *testing.T) {
	frame, err := EncodeMessage([]byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	nextFrame, err := EncodeMessage([]byte("next"))
	if err != nil {
		t.Fatal(err)
	}
	frame = append(frame, nextFrame...)

	var message RPC
	reader := chunkReader{reader: bytes.NewReader(frame), size: 1}
	decoder := DefaultDecoder{}
	if err := decoder.Decode(reader, &message); err != nil {
		t.Fatal(err)
	}
	if string(message.Payload) != "payload" {
		t.Fatalf("decoded payload = %q, want %q", message.Payload, "payload")
	}

	if err := decoder.Decode(reader, &message); err != nil {
		t.Fatal(err)
	}
	if string(message.Payload) != "next" {
		t.Fatalf("decoded payload = %q, want %q", message.Payload, "next")
	}
}

func TestDefaultDecoderRejectsOversizedMessage(t *testing.T) {
	frame := make([]byte, 5)
	frame[0] = IncomingMessage
	binary.BigEndian.PutUint32(frame[1:], maxMessageSize+1)

	err := (DefaultDecoder{}).Decode(bytes.NewReader(frame), &RPC{})
	if err == nil {
		t.Fatal("expected oversized message error")
	}
}
