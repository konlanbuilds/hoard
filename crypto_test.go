package main

import (
	"bytes"
	"testing"
)

func TestNewEncryptionKey(t *testing.T) {
	key, err := newEncryptionKey()
	if err != nil {
		t.Fatal(err)
	}
	if len(key) != 32 {
		t.Fatalf("key length = %d, want 32", len(key))
	}
}

func TestCopyEncrypt(t *testing.T) {
	data := "Foo not Bar"
	src := bytes.NewReader([]byte(data))
	dst := new(bytes.Buffer)

	key, err := newEncryptionKey()
	if err != nil {
		t.Fatal(err)
	}

	_, err = copyEncrypt(key, src, dst)
	if err != nil {
		t.Fatal(err)
	}

	output := new(bytes.Buffer)
	nw, err := copyDecrypt(key, dst, output)
	if err != nil {
		t.Fatal(err)
	}

	if nw != len(data) {
		t.Fatalf("decrypted size = %d, want %d", nw, len(data))
	}

	if output.String() != data {
		t.Errorf("decryption failed")
	}
}

func TestDerivedEncryptionKeyIsSharedAcrossNodes(t *testing.T) {
	secret := []byte("shared peer secret used by every node")
	firstKey := deriveEncryptionKey(secret)
	secondKey := deriveEncryptionKey(secret)
	if !bytes.Equal(firstKey, secondKey) {
		t.Fatal("nodes using the same secret derived different keys")
	}

	ciphertext := new(bytes.Buffer)
	if _, err := copyEncrypt(firstKey, bytes.NewBufferString("replicated data"), ciphertext); err != nil {
		t.Fatal(err)
	}
	plaintext := new(bytes.Buffer)
	if _, err := copyDecrypt(secondKey, ciphertext, plaintext); err != nil {
		t.Fatal(err)
	}
	if plaintext.String() != "replicated data" {
		t.Fatalf("decrypted data = %q, want %q", plaintext.String(), "replicated data")
	}
}
