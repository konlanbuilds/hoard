package main

import (
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
)

const defaultRootDirName = "hoarder"

func CASPathTransformFunc(key string) PathKey {
	hash := sha1.Sum([]byte(key)) //[20]byte => []byte => hash[:]
	hashString := hex.EncodeToString(hash[:])

	blockSize := 5
	sliceLen := len(hashString) / blockSize
	paths := make([]string, sliceLen)

	for i := 0; i < sliceLen; i++ {
		from, to := i*blockSize, (i*blockSize)+blockSize
		paths[i] = hashString[from:to]
	}

	return PathKey{
		PathName: strings.Join(paths, "/"),
		FileName: hashString,
	}
}

type PathTransformFunc func(string) PathKey

func (p PathKey) FullPath() string {
	return fmt.Sprintf("%s/%s", p.PathName, p.FileName)
}

type PathKey struct {
	PathName string
	FileName string
}

var DefaultPathTransformFunc = func(key string) PathKey {
	return PathKey{
		PathName: key,
		FileName: key,
	}
}

type StorageOpts struct {
	// Root is the directory containing stored files.
	Root          string
	TransFormFunc PathTransformFunc
}

type Storage struct {
	StorageOpts
}

func NewStorage(opts StorageOpts) *Storage {
	if opts.TransFormFunc == nil {
		opts.TransFormFunc = DefaultPathTransformFunc
	}
	if opts.Root == "" {
		opts.Root = defaultRootDirName
	}
	return &Storage{
		StorageOpts: opts,
	}
}

func (s *Storage) Write(id, key string, r io.Reader) (int64, error) {
	return s.writeStream(id, key, r)
}

func (s *Storage) WriteDecrypt(enKey []byte, id, key string, r io.Reader) (int64, error) {
	return s.writeFile(id, key, func(dst io.Writer) (int64, error) {
		n, err := copyDecrypt(enKey, r, dst)
		return int64(n), err
	})
}

func (s *Storage) writeStream(id, key string, r io.Reader) (int64, error) {
	return s.writeFile(id, key, func(dst io.Writer) (int64, error) {
		return io.Copy(dst, r)
	})
}

func (s *Storage) writeFile(id, key string, write func(io.Writer) (int64, error)) (int64, error) {
	path := s.filePath(id, key)
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, os.ModePerm); err != nil {
		return 0, err
	}

	file, err := os.CreateTemp(dir, ".hoard-*")
	if err != nil {
		return 0, err
	}
	defer os.Remove(file.Name())

	if info, err := os.Stat(path); err == nil {
		if err := file.Chmod(info.Mode().Perm()); err != nil {
			file.Close()
			return 0, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		file.Close()
		return 0, err
	}

	n, writeErr := write(file)
	closeErr := file.Close()
	if writeErr != nil {
		return n, writeErr
	}
	if closeErr != nil {
		return n, closeErr
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return n, err
	}
	return n, nil
}

func (s *Storage) filePath(id, key string) string {
	pathKey := s.TransFormFunc(key)
	return filepath.Join(s.Root, id, filepath.FromSlash(pathKey.FullPath()))
}

func (s *Storage) Read(id, key string) (int64, io.ReadCloser, error) {
	return s.readStream(id, key)
}

func (s *Storage) readStream(id, key string) (int64, io.ReadCloser, error) {
	file, err := os.Open(s.filePath(id, key))
	if err != nil {
		return 0, nil, err
	}

	fi, err := file.Stat()
	if err != nil {
		file.Close()
		return 0, nil, err
	}

	return fi.Size(), file, nil
}

func (s *Storage) Has(id, key string) bool {
	_, err := os.Stat(s.filePath(id, key))
	return !errors.Is(err, os.ErrNotExist)
}

func (s *Storage) Delete(id, key string) error {
	pathKey := s.TransFormFunc(key)

	defer func() {
		log.Printf("deleted [%s] from disk", pathKey.FileName)
	}()
	if err := os.Remove(s.filePath(id, key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (s *Storage) Clear() error {
	return os.RemoveAll(s.Root)
}
