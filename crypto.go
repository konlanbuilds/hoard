package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"io"
)

const encryptionOverhead = aes.BlockSize

func newEncryptionKey() ([]byte, error) {
	keyBuffer := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, keyBuffer); err != nil {
		return nil, err
	}
	return keyBuffer, nil
}

func copyStream(stream cipher.Stream, src io.Reader, dst io.Writer) (int, error) {
	var (
		buf = make([]byte, 32*1024)
		nw  int
	)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			stream.XORKeyStream(buf, buf[:n])
			nn, err := dst.Write(buf[:n])
			if err != nil {
				return 0, err
			}
			if nn != n {
				return 0, io.ErrShortWrite
			}
			nw += nn
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err
		}
	}
	return nw, nil
}

func copyDecrypt(key []byte, src io.Reader, dst io.Writer) (int, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return 0, err
	}
	iv := make([]byte, block.BlockSize())
	if _, err := io.ReadFull(src, iv); err != nil {
		return 0, err
	}

	stream := cipher.NewCTR(block, iv)

	return copyStream(stream, src, dst)
}

func copyEncrypt(key []byte, src io.Reader, dst io.Writer) (int, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return 0, err
	}
	iv := make([]byte, block.BlockSize()) // 16 bytes
	if _, err := io.ReadFull(rand.Reader, iv); err != nil {
		return 0, err
	}

	n, err := dst.Write(iv)
	if err != nil {
		return 0, err
	}
	if n != len(iv) {
		return 0, io.ErrShortWrite
	}
	stream := cipher.NewCTR(block, iv)
	n, err = copyStream(stream, src, dst)
	if err != nil {
		return 0, err
	}
	return n + block.BlockSize(), nil
}
