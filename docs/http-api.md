# Hoard HTTP API

This document explains the HTTP feature currently implemented in Hoard. It covers the public API, the Go types and control flow, streaming and replication decisions, authentication, limits, shutdown, tests, and current limitations.

The implementation is split across:

- [`http_server.go`](../http_server.go): HTTP server construction, routing, authentication, validation, and response handling.
- [`http_server_test.go`](../http_server_test.go): black-box HTTP tests using `httptest`.
- [`file_server.go`](../file_server.go): storage, peer replication, peer snapshots, and the HTTP-facing methods.
- [`storage.go`](../storage.go): transformed local paths and file deletion.
- [`main.go`](../main.go): process configuration, P2P startup, HTTP startup, and shutdown.

## 1. Architecture

The HTTP layer is an adapter over the existing `FileServer`; it is not a second storage implementation.

```text
HTTP client
    |
    | HTTP request
    v
net/http.Server
    |
    v
fileAPI.ServeHTTP
    |
    +--> bearer-token check
    +--> route and method selection
    +--> file-key validation
    +--> request-size limit
    v
FileServer
    |
    +--> Storage: local disk
    +--> p2p.Transport: connected peers
```

The design keeps responsibilities separate:

- `net/http` owns sockets, requests, responses, and server timeouts.
- `fileAPI` owns HTTP policy and translates Go errors into status codes.
- `FileServer` owns the distributed-storage behavior.
- `Storage` owns filesystem paths and local files.
- `p2p.Transport` owns peer connections and wire-level streams.

This means the HTTP API can be tested without opening a real P2P listener, and the same `FileServer` can continue to be used by other callers.

## 2. Public endpoints

| Method | Path | Success | Behavior |
| --- | --- | --- | --- |
| `PUT` | `/files/{key}` | `201 Created` or `200 OK` | Stores a new file or replaces an existing local file, then replicates it. |
| `GET` | `/files/{key}` | `200 OK` | Streams the file from local storage, fetching it from peers when necessary. |
| `DELETE` | `/files/{key}` | `204 No Content` | Deletes the local file. |
| `GET` | `/healthz` | `200 OK` | Liveness endpoint. |
| `GET` | `/peers` | `200 OK` | Returns a sorted JSON array of connected peer addresses. |

Expected error statuses:

| Status | Meaning |
| --- | --- |
| `400 Bad Request` | Empty, oversized, or unsafe file key. |
| `401 Unauthorized` | Missing or incorrect bearer token when authentication is configured. |
| `404 Not Found` | Requested file is absent locally and from all peers, or a delete target is absent locally. |
| `405 Method Not Allowed` | Path exists but the HTTP method is unsupported. |
| `413 Request Entity Too Large` | Upload exceeds the configured request-body limit. |
| `500 Internal Server Error` | Storage, replication, or another unexpected server failure. |

## 3. Server configuration

`HTTPServerOptions` is the configuration object for `NewHTTPServer`:

```go
type HTTPServerOptions struct {
    Addr           string
    AuthToken      string
    MaxUploadBytes int64
}
```

### `Addr`

This is passed directly to `http.Server.Addr`. The executable defaults it to `:8080` through `HOARD_HTTP_ADDR`.

### `AuthToken`

If the option is empty, `NewHTTPServer` reads `HOARD_API_TOKEN` from the environment. The handler expects exactly:

```http
Authorization: Bearer <token>
```

The current implementation treats an empty token as authentication disabled. That is convenient for local tests and development, but production deployments should always set `HOARD_API_TOKEN`.

### `MaxUploadBytes`

A non-positive value selects `defaultMaxUploadSize`, currently 1 GiB:

```go
const defaultMaxUploadSize = 1 << 30
```

The value is applied with `http.MaxBytesReader`, so the HTTP body is bounded while it is being consumed.

## 4. `NewHTTPServer`

`NewHTTPServer` returns a configured `*http.Server` instead of immediately starting a listener. This is deliberate: the caller controls when the server starts and can later call `Shutdown` with a context.

The handler is installed directly:

```go
Handler: &fileAPI{
    fs:             fs,
    token:          opts.AuthToken,
    maxUploadBytes: opts.MaxUploadBytes,
},
```

The timeout choices are:

- `ReadHeaderTimeout: 5s`: limits how long a client may take to send request headers.
- `ReadTimeout: 30s`: limits reading request headers and bodies.
- `WriteTimeout: 30s`: limits writing responses.
- `IdleTimeout: 60s`: limits idle keep-alive connections.

These settings reduce exposure to slow-client resource exhaustion. They are conservative defaults; very slow large-file transfers may require tuning.

## 5. `fileAPI` state

```go
type fileAPI struct {
    fs             *FileServer
    token          string
    maxUploadBytes int64
}
```

Each handler has:

- a pointer to the existing `FileServer`;
- the resolved bearer token;
- the maximum accepted upload size.

The handler is safe to share with `net/http`, which invokes it concurrently for different requests. It does not keep request-specific data in fields; all request state stays in the local variables of `ServeHTTP`.

## 6. Request authentication

The first operation in `ServeHTTP` is the token check:

```go
if api.token != "" && r.Header.Get("Authorization") != "Bearer "+api.token {
    http.Error(w, "unauthorized", http.StatusUnauthorized)
    return
}
```

Important properties:

1. Authentication runs before endpoint dispatch.
2. The token must use the `Bearer ` prefix.
3. An incorrect, missing, or differently formatted header returns `401`.
4. Authentication applies to `/healthz` and `/peers` as well as file endpoints.
5. The comparison is currently a normal string comparison, not a constant-time comparison. For a local API token this is usually acceptable, but a hardened implementation could use a constant-time comparison after parsing the scheme.

The HTTP token authenticates API clients. It is separate from P2P peer
authentication, which is configured independently by the executable as
described in [Peer identity and P2P authentication](#13-peer-identity-and-p2p-authentication).

## 7. Health and peer endpoints

### `/healthz`

Only `GET` is accepted. The handler writes `200 OK` with an empty body. This is a liveness signal, not a deep dependency check: it does not verify that every peer or disk operation is healthy.

### `/peers`

Only `GET` is accepted. The handler obtains a snapshot using `FileServer.PeerAddresses`, sorts the addresses, sets `Content-Type: application/json`, and encodes the result.

The snapshot is important. `FileServer` protects its internal peer map with `peerLock`, creates a new slice, and releases the lock before the HTTP response is written. The HTTP handler therefore does not hold the peer lock while doing network I/O.

Example response:

```json
["127.0.0.1:3000","127.0.0.1:5000"]
```

## 8. File path routing and key validation

The handler recognizes file paths with the `/files/` prefix:

```go
key := strings.TrimPrefix(r.URL.Path, "/files/")
```

`validFileKey` rejects:

- an empty key;
- `.` and `..`;
- keys longer than 255 bytes;
- `/`, which would introduce another path component;
- `\\`, which protects against Windows-style traversal if the code is run there;
- NUL, carriage-return, and newline characters.

This is a defense-in-depth boundary. The storage layer transforms keys, but HTTP input should still be validated before it reaches storage or peer messages.

The current policy permits ordinary names such as `photo.jpg`, `backup_2026-11-03`, and `document.pdf`, but does not permit hierarchical keys such as `folder/photo.jpg`.

## 9. `PUT /files/{key}` in detail

The handler first records whether the file already exists:

```go
wasPresent := api.fs.storage.Has(api.fs.ID, key)
```

This controls the success status:

- absent before upload: `201 Created`;
- already present: `200 OK`.

The request body is wrapped before being passed to storage:

```go
r.Body = http.MaxBytesReader(w, r.Body, api.maxUploadBytes)
```

The body is still an `io.Reader`; no `io.ReadAll` is used in the HTTP layer.

The handler then calls:

```go
api.fs.StoreData(api.fs.ID, key, r.Body)
```

### Upload flow inside `StoreData`

The existing peer protocol requires the sender to announce the encrypted stream size before sending it. The HTTP request body is not necessarily seekable and its size may not be known in advance. `StoreData` therefore uses a disk-backed temporary spool:

```text
HTTP request body
       |
       v
CreateTemp
       |
       v
spool file on disk
       |
       +--> write to local Storage
       |
       +--> reopen and encrypt for peers
```

This is a deliberate compromise:

- It avoids keeping the entire upload in a `bytes.Buffer`.
- It supports non-seekable request bodies.
- It permits the protocol to know the size before peer streaming.
- It uses temporary disk space proportional to the upload size.

The spool is removed with `defer os.Remove(spoolName)` after the operation finishes.

`storeLock` serializes calls to `StoreData` and `DeleteData` on the same `FileServer`. That prevents a concurrent HTTP delete from racing with a local write.

The store operation then:

1. Creates a temporary spool.
2. Copies the request body into the spool.
3. Closes the spool and checks copy/close errors.
4. Broadcasts `MessageStoreFile` metadata to peers.
5. Opens the spool and writes it to local storage.
6. Reopens the spool.
7. Sends the incoming-stream marker to peers.
8. Encrypts and streams the spool contents to those peers.

The metadata size is `size + 16` because the encryption format adds a 16-byte overhead.

### Failed uploads and replacements

If a new upload fails, the HTTP handler deletes the partially written file. If an existing file is being replaced and the replacement fails, the handler leaves the old file in place:

```go
if !wasPresent {
    api.fs.DeleteData(key)
}
```

That is an important data-preservation decision. A failed replacement should not destroy a previously valid object.

One limitation remains: local storage is written after the replication metadata broadcast. If peer replication fails before local storage is written, the operation returns an error. The current system does not provide transactional replication or rollback across peers.

## 10. `GET /files/{key}` in detail

The handler calls:

```go
reader, err := api.fs.GetData(key)
```

`GetData` checks local storage first.

### Local read

If the file is local, `Storage.Read` opens it and returns an `io.Reader` backed by the file. The handler copies it directly to the response:

```go
io.Copy(w, reader)
```

If the reader also implements `io.Closer`, the handler defers closing it. This prevents file-descriptor leaks.

### Peer fetch

If the file is not local, `GetData`:

1. Broadcasts `MessageGetFile` to connected peers.
2. Waits briefly for peer responses.
3. Reads each peer's announced size.
4. Uses `io.LimitedReader` to prevent an unbounded peer stream.
5. Decrypts the first available response into local storage.
6. Drains other responses so peer connections can resume.
7. Opens the newly cached local file.
8. Returns the local reader to the HTTP handler.

If no peer has the file, `GetData` wraps `ErrFileNotFound`. The HTTP layer maps that condition to `404 Not Found`; unexpected errors become `500 Internal Server Error`.

The HTTP response remains streaming from the local file. A peer fetch necessarily writes the file to local disk first because the current P2P implementation caches fetched files before returning them.

## 11. `DELETE /files/{key}` in detail

The handler checks local existence first. If absent, it returns `404`.

For an existing file it calls:

```go
api.fs.DeleteData(key)
```

`DeleteData` takes `storeLock` and delegates to `Storage.Delete`.

`Storage.Delete` removes the exact transformed file path. It no longer removes the entire first-level hash directory. This avoids deleting unrelated files that happen to share the same first path segment.

The current delete operation is local only. There is no delete message in the P2P protocol, so deleting through HTTP does not propagate deletion to peers. This should be treated as an explicit current limitation.

## 12. The executable and lifecycle

`main.go` configures one node using environment variables:

| Variable | Default | Meaning |
| --- | --- | --- |
| `HOARD_NODE_ID` | required | Unique, stable identifier for this node. |
| `HOARD_P2P_SECRET` | required | Shared P2P authentication secret, at least 32 bytes. |
| `HOARD_P2P_ADDR` | `:3000` | P2P TCP listen address. |
| `HOARD_HTTP_ADDR` | `:8080` | HTTP listen address. |
| `HOARD_BOOTSTRAP` | empty | Comma-separated P2P addresses to dial. |
| `HOARD_API_TOKEN` | empty | HTTP bearer token. |

The executable fails at startup if `HOARD_NODE_ID` or `HOARD_P2P_SECRET` is
missing or invalid. Every node in a network must be provisioned with the same
P2P secret, and each must have its own distinct, stable node ID. Keep IDs
stable across restarts; do not use a newly generated ID for each process
launch.
The shared secret authenticates membership in that group, not individual
authorization: any holder of the secret can claim another node ID.

The TCP peers perform a versioned mutual HMAC-SHA256 handshake with fresh
nonces before a connection is accepted. This authenticates the peer handshake
but does not encrypt the transport or make secret distribution safe. Protect
the shared secret using a secure distribution mechanism and use additional
transport protection if confidentiality is required. Custom transports and a
NOP handshake remain available for tests or explicit development use; the
executable does not silently fall back to a NOP handshake.

For a local single-node launch, generate a random secret at runtime rather
than hard-coding a credential:

```bash
export HOARD_NODE_ID="local-node-1"
export HOARD_P2P_SECRET="$(openssl rand -hex 32)"
export HOARD_API_TOKEN="$(openssl rand -hex 32)"
make run
```

The generated P2P secret is 64 ASCII hexadecimal bytes, exceeding the
32-byte minimum. For a multi-node network, securely provision the same secret
to every node rather than generating it independently on each one, and assign
each node a different stable ID.

The P2P server and HTTP server are started in separate goroutines. The main goroutine waits for either an operating-system signal or a startup error.

On `SIGINT` or `SIGTERM`:

1. A 10-second shutdown context is created.
2. `http.Server.Shutdown` stops accepting new HTTP requests and waits for active handlers.
3. `FileServer.Quit` closes the file-server loop.
4. The file server closes its transport when its loop exits.

This ordering gives active HTTP transfers an opportunity to complete before the process closes the P2P transport.

## 13. Testing strategy

`http_server_test.go` uses `httptest.NewServer`, so the tests exercise the real HTTP server behavior without requiring a real TCP peer network.

### Test transport

`httpTestTransport` implements `p2p.Transport` with an in-memory RPC channel. It is sufficient for local HTTP tests because:

- local `PUT` has no peers to broadcast to;
- local `GET` reads from local storage;
- the tests do not need to exercise the TCP wire protocol.

The test server uses a temporary storage directory from `t.TempDir`, so each test is isolated and automatically cleaned up by the test framework.

### `TestHTTPFileRoundTrip`

This test verifies:

1. An authenticated `PUT` returns `201`.
2. The data is stored.
3. An authenticated `GET` returns `200`.
4. The response body matches the uploaded content.

### `TestHTTPAuthMissingAndOversizedBody`

This test verifies:

1. A wrong bearer token returns `401`.
2. A small initial upload succeeds.
3. An oversized replacement returns `413`.
4. The failed replacement does not destroy the previous file.

The last assertion protects the replacement rollback behavior.

### `TestHTTPNotFoundAndInvalidKey`

This verifies:

- a missing file returns `404`;
- a key containing another path component returns `400`.

## 14. Example usage

Start the node:

```bash
export HOARD_API_TOKEN=local-development-token
make run
```

Upload a file:

```bash
curl -X PUT \
  -H "Authorization: Bearer $HOARD_API_TOKEN" \
  --data-binary @photo.jpg \
  http://localhost:8080/files/photo.jpg
```

Download it:

```bash
curl \
  -H "Authorization: Bearer $HOARD_API_TOKEN" \
  http://localhost:8080/files/photo.jpg \
  -o recovered.jpg
```

Delete it:

```bash
curl -X DELETE \
  -H "Authorization: Bearer $HOARD_API_TOKEN" \
  http://localhost:8080/files/photo.jpg
```

Check liveness and peers:

```bash
curl -H "Authorization: Bearer $HOARD_API_TOKEN" http://localhost:8080/healthz
curl -H "Authorization: Bearer $HOARD_API_TOKEN" http://localhost:8080/peers
```

Run validation:

```bash
gofmt -w *.go p2p/*.go
go test ./...
go vet ./...
```

## 15. Design tradeoffs and future improvements

### Manual routing versus `http.ServeMux`

The current handler uses explicit path checks. This keeps the implementation small and makes the `{key}` validation visible, but a larger API would benefit from a router or Go's newer method-aware patterns.

### Temporary disk spool

The spool prevents memory blowups but doubles local I/O for uploads. A future protocol could accept a streaming transfer with a size negotiated separately, or use a temporary local file and atomic rename for stronger write isolation.

### Authentication configuration

Authentication is disabled when no token is configured. For production, server construction should fail closed when an API token is missing, or use a separate explicit development mode.

### Constant-time token comparison

The current token comparison is straightforward string equality. A hardened implementation could parse the bearer value and compare byte slices with `crypto/subtle.ConstantTimeCompare`.

### Delete replication

There is currently no P2P delete message. A complete distributed delete design needs tombstones, ordering/conflict rules, retries, and recovery behavior so a deleted file is not recreated by a stale peer.

### Peer authentication

The HTTP bearer token does not authenticate peers. The executable requires
`HOARD_NODE_ID` and `HOARD_P2P_SECRET` and authenticates peers with a
versioned mutual HMAC-SHA256 handshake using fresh nonces before accepting
them. All nodes in the network must share the same secret and use distinct,
stable IDs. Missing or invalid settings fail startup rather than silently
falling back to NOP authentication.

This handshake authenticates peers but does not encrypt transport traffic or
replace secure secret distribution. Since the secret is shared, it proves
group membership rather than authorizing a specific node ID: any holder may
claim another ID. Custom transports and NOP handshakes remain possible for
tests or explicit development configurations.

### Response copy errors

The current `GET` handler calls `io.Copy` without returning its error because the response may already have started. Production observability could log that error, count it as a failed transfer, and expose metrics.

## 16. Summary

The HTTP feature is intentionally thin:

- authentication and validation happen at the HTTP boundary;
- upload bodies are bounded and spooled to disk;
- storage and replication remain in `FileServer`;
- downloads use readers and `io.Copy`;
- peer lists are copied under a lock and sorted for stable output;
- shutdown uses `http.Server.Shutdown`;
- tests use an in-memory transport and temporary storage.

The feature provides a usable local API without changing the fundamental Hoard storage model. Its main distributed-system limitations are still replication transactions, delete propagation, and transport confidentiality and secure secret distribution for peer connections.
