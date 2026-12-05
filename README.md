# Hoard

Hoard is a peer-to-peer file storage system written in Go. It combines
content-addressed local storage with a TCP transport layer so multiple nodes
can exchange and replicate files without requiring a centralized storage
service.

The project is intentionally focused on the fundamentals of distributed
systems: storage layout, streaming I/O, peer connections, message framing,
replication, and failure handling. The implementation is small enough to
inspect end to end while providing a foundation for exploring production
storage concerns.

## Features

- Content-addressed file layout using SHA-256-derived paths
- Local streaming reads and writes
- Peer-to-peer TCP connections
- Versioned mutual HMAC-SHA256 peer authentication
- Explicit peer bootstrapping
- File announcements and replication to connected peers
- On-demand retrieval of files from peers
- Streaming encrypted transfers between nodes
- HTTP API with bearer-token authentication and bounded uploads
- Pluggable transport, decoder, handshake, and path-transformation
  abstractions
- Concurrent peer management with safe peer snapshots
- Tests for storage, cryptography, encoding, and TCP transport behavior

## Architecture

Hoard is organized into two primary layers:

```text
FileServer
  ├── Storage       Local file persistence and content-addressed paths
  └── Transport     Peer connections and framed network messages
```

### File server

[`file_server.go`](./file_server.go) coordinates storage and replication. It
tracks connected peers, broadcasts file operations, handles requests for
missing files, and streams file contents without loading entire files into
memory.

### Storage

[`storage.go`](./storage.go) owns local persistence. Each file is stored below
an explicit storage-owner ID and a transformed key path, allowing files from
different nodes or logical owners to coexist under the same storage root.

### Peer-to-peer transport

The [`p2p/`](./p2p/) package provides the transport interfaces and TCP
implementation. The transport performs connection acceptance, dialing,
handshake execution, message decoding, and stream coordination. The file
server depends on the transport interface rather than directly on TCP, making
alternative transports possible.

## Data flow

### Storing a file

1. The file server spools the input to disk so it can announce the transfer
   size.
2. It broadcasts metadata, then streams encrypted data to connected peers.
3. Each peer decrypts and atomically stores the file; the sender then commits
   the plaintext to local storage.

### Reading a file

1. The file server checks local storage first.
2. If the file is absent, it requests the file from connected peers.
3. Peers report whether they have the file and, when available, stream its
   size and contents.
4. The requesting node decrypts and stores the stream locally before returning
   it to the caller.

## Requirements

- Go 1.27.2 or newer

The required Go version is declared in [`go.mod`](./go.mod).

## Getting started

Clone the repository and run the test suite:

```bash
go test ./...
```

Run the verbose test target:

```bash
make test
```

Build the example binary:

```bash
make build
```

The binary is written to `bin/fs`. Run the example network with:

```bash
make run
```

The binary starts one P2P node and an HTTP API. Configure it with
`HOARD_NODE_ID` (a unique, stable identifier for this node),
`HOARD_P2P_SECRET` (a shared secret of at least 32 bytes),
`HOARD_P2P_ADDR`, `HOARD_HTTP_ADDR`, `HOARD_BOOTSTRAP` (comma-separated peer
addresses), and `HOARD_API_TOKEN`. Every node in a network must use the same
P2P secret and a distinct stable node ID. Missing or invalid peer identity
settings cause the executable to fail at startup; it does not fall back to an
unauthenticated handshake.

For a local single-node launch, generate a random secret at runtime rather
than putting a credential in a script or source file:

```bash
export HOARD_NODE_ID="local-node-1"
export HOARD_P2P_SECRET="$(openssl rand -hex 32)"
make run
```

For a multi-node network, provision the same generated secret to every node
through a secure secret-management channel, while assigning each node its own
stable ID. Do not generate a different secret independently on each node.

### HTTP API

Set `HOARD_API_TOKEN` before starting the binary, then use the token for API
requests:

```bash
export HOARD_API_TOKEN=local-development-token
make run

curl -X PUT -H "Authorization: Bearer $HOARD_API_TOKEN" \
   --data-binary @photo.jpg http://localhost:8080/files/photo.jpg
curl -H "Authorization: Bearer $HOARD_API_TOKEN" \
   http://localhost:8080/files/photo.jpg -o recovered.jpg
curl -X DELETE -H "Authorization: Bearer $HOARD_API_TOKEN" \
   http://localhost:8080/files/photo.jpg
curl -H "Authorization: Bearer $HOARD_API_TOKEN" http://localhost:8080/healthz
curl -H "Authorization: Bearer $HOARD_API_TOKEN" http://localhost:8080/peers
```

`PUT` returns `201 Created` for a new file and `200 OK` for replacement. Uploads
are capped at 1 GiB by default, and file bodies are streamed through storage.

## Repository layout

```text
.
├── file_server.go       # Replication, peer management, and message handling
├── storage.go           # Local content-addressed storage
├── crypto.go            # Streaming encryption and decryption
├── util.go              # Shared utilities, including ID generation
├── main.go              # Local multi-node example
├── p2p/
│   ├── transport.go     # Transport and peer interfaces
│   ├── tcp_transport.go # TCP transport implementation
│   ├── handshake.go     # Connection handshake abstraction
│   ├── encoding.go      # Network message decoding
│   └── message.go       # Transport message types
└── *_test.go            # Unit and transport tests
```

## Storage layout

By default, storage uses `hoardNetworkFiles` as its root. The example
configures a separate root for each node. A key is hashed with SHA-256, split
into five-character path segments, and written at the end of the path:

```text
<storage-root>/<owner-id>/<hash-part>/<hash-part>/.../<full-hash>
```

This spreads files across nested directories and avoids placing a large number
of entries in a single directory. The owner ID is supplied by the file server,
which keeps storage identity separate from the storage implementation.

## Security considerations

File contents transferred between peers are encrypted with a key derived from
the shared P2P secret. The executable requires `HOARD_NODE_ID` and
`HOARD_P2P_SECRET`; the secret must be at least 32 bytes. Peers authenticate
each other with a versioned mutual HMAC-SHA256 handshake using fresh nonces
before a connection is accepted. All nodes in a network must share the same
secret and use distinct, stable IDs. Missing or invalid settings fail startup.
The shared secret authenticates membership in that group, not individual
authorization: any holder can claim another node ID.

Handshake authentication does not encrypt the transport or replace secure
secret distribution. Protect the shared secret in transit and at rest, and use
additional transport protection where network confidentiality is required.
Custom transports and a NOP handshake remain available for tests or explicit
development use, but the executable does not silently fall back to them.

## Current limitations

Hoard is an active systems project and is not yet a production-ready
distributed filesystem. Current limitations include:

- Peer discovery requires configured bootstrap addresses.
- The authenticated handshake does not encrypt the transport; secret
  distribution and transport confidentiality remain deployment
  responsibilities.
- There is no durable metadata database or crash-recovery protocol.
- Replication does not yet provide quorum guarantees or conflict resolution.
- Disconnected peers are removed from the active map, but automatic reconnect,
  backoff, and stronger membership management remain minimal.
- The shared P2P secret does not provide per-node identity authorization; any
  node holding it can claim another node's ID.
- Configuration, metrics, tracing, and operational tooling are still limited.
- The example is a development program, not a deployment daemon.

## Roadmap

Planned work is organized around making the system more autonomous, reliable,
and operable:

1. **Automatic LAN peer discovery** using UDP multicast or broadcast, with
   announcements, peer expiry, duplicate suppression, and reconnect behavior.
2. **Peer connection deduplication** and stronger membership behavior on top of
   the authenticated, versioned TCP handshake.
3. **Reliable replication semantics** with acknowledgements, retry policy,
   conflict handling, and configurable replication targets.
4. **Durability and recovery** through write-ahead logging, metadata
   persistence, snapshots, and restart recovery.
5. **Operational visibility** with structured logging, metrics, tracing, health
   checks, and benchmark coverage.
6. **Production configuration and deployment** with explicit configuration
   files, graceful shutdown, resource limits, and documented deployment
   topologies.
7. **Broader networking support**, including rendezvous-based discovery for
   peers that are not on the same local network.

## Contributing

Keep changes focused and preserve the transport/storage separation. Before
opening a pull request, run:

```bash
gofmt -w *.go p2p/*.go
go test ./...
```

Changes that affect the wire protocol should include compatibility notes and
tests covering both sides of the connection.

## License

No license has been specified yet.
