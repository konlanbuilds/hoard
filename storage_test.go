package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
)

func newStorage() *Storage {
	options := StorageOpts{
		TransFormFunc: CASPathTransformFunc,
	}
	return NewStorage(options)
}

func tearDown(t *testing.T, s *Storage) {
	if err := s.Clear(); err != nil {
		t.Error(err)
	}
}
func TestTransFormFunc(t *testing.T) {
	key := "momsbestpictures"
	pathKey := CASPathTransformFunc(key)
	expectedFileName := "52439f5e49ba33b4b9b2373dcd6bfc9e97cafb7f"
	expectedPathName := "52439/f5e49/ba33b/4b9b2/373dc/d6bfc/9e97c/afb7f"
	if pathKey.PathName != expectedPathName {
		t.Errorf("have %s wants %s", pathKey.PathName, expectedPathName)
	}
	if pathKey.FileName != expectedFileName {
		t.Errorf("have %s wants %s", pathKey.FileName, expectedFileName)
	}
}

type failingReader struct {
	sent bool
}

func (r *failingReader) Read(p []byte) (int, error) {
	if !r.sent {
		r.sent = true
		return copy(p, []byte("partial")), nil
	}
	return 0, errors.New("read failed")
}

func TestStorage(t *testing.T) {
	s := newStorage()
	id := generateID()
	defer tearDown(t, s)

	for i := 0; i < 15; i++ {

		key := fmt.Sprintf("foo_%d", i)

		data := []byte("some image bytes")
		if _, err := s.writeStream(id, key, bytes.NewReader(data)); err != nil {
			t.Error(err)
		}

		if ok := s.Has(id, key); !ok {
			t.Errorf("expected to have key %s", key)
		}

		_, r, err := s.Read(id, key)
		if err != nil {
			t.Fatal(err)
		}

		b, err := io.ReadAll(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}

		if !bytes.Equal(b, data) {
			t.Errorf("want %s have %s", data, b)
		}
		if err := s.Delete(id, key); err != nil {
			t.Error(err)
		}

		if ok := s.Has(id, key); ok {
			t.Errorf("Expected to NOT have key %s", key)
		}

	}
}

func TestWriteFailurePreservesExistingFile(t *testing.T) {
	s := NewStorage(StorageOpts{
		Root:          t.TempDir(),
		TransFormFunc: CASPathTransformFunc,
	})
	if _, err := s.Write("owner", "key", bytes.NewBufferString("original")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write("owner", "key", &failingReader{}); err == nil {
		t.Fatal("expected write error")
	}

	_, reader, err := s.Read("owner", "key")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "original" {
		t.Fatalf("stored data = %q, want %q", data, "original")
	}
}
