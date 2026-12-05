package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/konlanbuilds/hoard/p2p"
)

const testAuthHeader = "Bearer " + "test-" + "token"

type httpTestTransport struct {
	messages chan p2p.RPC
}

func (t *httpTestTransport) Addr() string            { return "test" }
func (t *httpTestTransport) Dial(string) error       { return nil }
func (t *httpTestTransport) ListenAndAccept() error  { return nil }
func (t *httpTestTransport) Consume() <-chan p2p.RPC { return t.messages }
func (t *httpTestTransport) Close() error            { return nil }

func newHTTPTestServer(t *testing.T, maxUploadBytes int64) *httptest.Server {
	t.Helper()
	transport := &httpTestTransport{messages: make(chan p2p.RPC)}
	encKey, err := newEncryptionKey()
	if err != nil {
		t.Fatal(err)
	}
	fs := NewFileServer(FileServerOptions{
		ID:                "http-test",
		EncKey:            encKey,
		StorageRoot:       t.TempDir(),
		PathTransformFunc: CASPathTransformFunc,
		Transport:         transport,
	})
	return httptest.NewServer(NewHTTPServer(fs, HTTPServerOptions{
		AuthToken:      "test-" + "token",
		MaxUploadBytes: maxUploadBytes,
	}).Handler)
}

func TestHTTPFileRoundTrip(t *testing.T) {
	server := newHTTPTestServer(t, 1024)
	defer server.Close()

	request, err := http.NewRequest(http.MethodPut, server.URL+"/files/example.txt", bytes.NewBufferString("hello hoard"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", testAuthHeader)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("PUT status = %d, want %d", response.StatusCode, http.StatusCreated)
	}

	request, err = http.NewRequest(http.MethodGet, server.URL+"/files/example.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", testAuthHeader)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "hello hoard" {
		t.Fatalf("GET = %d %q", response.StatusCode, body)
	}
}

func TestHTTPAuthMissingAndOversizedBody(t *testing.T) {
	server := newHTTPTestServer(t, 4)
	defer server.Close()

	request, err := http.NewRequest(http.MethodPut, server.URL+"/files/example.txt", bytes.NewBufferString("ok"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer wrong-token")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad token status = %d, want %d", response.StatusCode, http.StatusUnauthorized)
	}

	request, err = http.NewRequest(http.MethodPut, server.URL+"/files/example.txt", bytes.NewBufferString("old"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", testAuthHeader)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("initial PUT status = %d, want %d", response.StatusCode, http.StatusCreated)
	}

	request, err = http.NewRequest(http.MethodPut, server.URL+"/files/example.txt", bytes.NewBufferString("too large"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", testAuthHeader)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d, want %d", response.StatusCode, http.StatusRequestEntityTooLarge)
	}

	request, err = http.NewRequest(http.MethodGet, server.URL+"/files/example.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", testAuthHeader)
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || string(body) != "old" {
		t.Fatalf("GET after rejected replacement = %d %q", response.StatusCode, body)
	}
}

func TestHTTPNotFoundAndInvalidKey(t *testing.T) {
	server := newHTTPTestServer(t, 1024)
	defer server.Close()

	for _, path := range []string{"/files/missing.txt", "/files/a/b"} {
		request, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", testAuthHeader)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		response.Body.Close()
		want := http.StatusNotFound
		if path == "/files/a/b" {
			want = http.StatusBadRequest
		}
		if response.StatusCode != want {
			t.Fatalf("GET %s status = %d, want %d", path, response.StatusCode, want)
		}
	}
}
