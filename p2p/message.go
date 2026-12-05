package p2p

const (
	IncomingStream  = 0x2
	IncomingMessage = 0x1
)

// RPC carries a decoded message from a remote peer.
type RPC struct {
	From    string
	Payload []byte
	Stream  bool
}
