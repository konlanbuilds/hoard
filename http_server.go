package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

var ErrFileNotFound = errors.New("file not found")

const defaultMaxUploadSize = 1 << 30

type HTTPServerOptions struct {
	Addr           string
	AuthToken      string
	MaxUploadBytes int64
}

func NewHTTPServer(fs *FileServer, opts HTTPServerOptions) *http.Server {
	if opts.AuthToken == "" {
		opts.AuthToken = os.Getenv("HOARD_API_TOKEN")
	}
	if opts.MaxUploadBytes <= 0 {
		opts.MaxUploadBytes = defaultMaxUploadSize
	}

	return &http.Server{
		Addr:              opts.Addr,
		Handler:           &fileAPI{fs: fs, token: opts.AuthToken, maxUploadBytes: opts.MaxUploadBytes},
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

type fileAPI struct {
	fs             *FileServer
	token          string
	maxUploadBytes int64
}

func (api *fileAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if api.token != "" && r.Header.Get("Authorization") != "Bearer "+api.token {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	if r.URL.Path == "/healthz" {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.URL.Path == "/peers" {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		peers := api.fs.PeerAddresses()
		sort.Strings(peers)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(peers)
		return
	}

	const prefix = "/files/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		http.NotFound(w, r)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, prefix)
	if !validFileKey(key) {
		http.Error(w, "invalid file key", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		wasPresent := api.fs.storage.Has(api.fs.ID, key)
		r.Body = http.MaxBytesReader(w, r.Body, api.maxUploadBytes)
		if err := api.fs.StoreData(api.fs.ID, key, r.Body); err != nil {
			if !wasPresent {
				if deleteErr := api.fs.DeleteData(key); deleteErr != nil {
					http.Error(w, "could not clean up failed upload", http.StatusInternalServerError)
					return
				}
			}
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, "could not store file", http.StatusInternalServerError)
			return
		}
		if wasPresent {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusCreated)
		}
	case http.MethodGet:
		reader, err := api.fs.GetData(key)
		if err != nil {
			if errors.Is(err, ErrFileNotFound) {
				http.NotFound(w, r)
				return
			}
			http.Error(w, "could not read file", http.StatusInternalServerError)
			return
		}
		if closer, ok := reader.(io.Closer); ok {
			defer closer.Close()
		}
		io.Copy(w, reader)
	case http.MethodDelete:
		if !api.fs.storage.Has(api.fs.ID, key) {
			http.NotFound(w, r)
			return
		}
		if err := api.fs.DeleteData(key); err != nil {
			http.Error(w, "could not delete file", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func validFileKey(key string) bool {
	if key == "" || key == "." || key == ".." || len(key) > 255 {
		return false
	}
	return !strings.ContainsAny(key, "/\\\x00\r\n")
}
