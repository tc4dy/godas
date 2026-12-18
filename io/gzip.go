package io

import (
	"bufio"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"strings"
)

type decodedReader struct {
	reader io.Reader
	gz     *gzip.Reader
	file   *os.File
}

func (d *decodedReader) Read(p []byte) (int, error) {
	return d.reader.Read(p)
}

func (d *decodedReader) Close() error {
	var err error
	if d.gz != nil {
		err = d.gz.Close()
	}
	if d.file != nil {
		if ferr := d.file.Close(); err == nil {
			err = ferr
		}
	}
	return err
}

func hasGzipExt(path string) bool {
	return strings.HasSuffix(strings.ToLower(path), ".gz")
}

func openDecoded(path string) (io.ReadCloser, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("godas: cannot open %q: %w", path, err)
	}
	br := bufio.NewReaderSize(f, 64*1024)
	magic, _ := br.Peek(2)
	gzipped := hasGzipExt(path) || (len(magic) == 2 && magic[0] == 0x1f && magic[1] == 0x8b)
	if !gzipped {
		return &decodedReader{reader: br, file: f}, nil
	}
	gz, err := gzip.NewReader(br)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("godas: cannot open gzip stream in %q: %w", path, err)
	}
	return &decodedReader{reader: gz, gz: gz, file: f}, nil
}

type encodedWriter struct {
	file   *os.File
	gz     *gzip.Writer
	closed bool
}

func createEncoded(path string) (*encodedWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, fmt.Errorf("godas: cannot create %q: %w", path, err)
	}
	w := &encodedWriter{file: f}
	if hasGzipExt(path) {
		w.gz = gzip.NewWriter(f)
	}
	return w, nil
}

func (e *encodedWriter) Write(p []byte) (int, error) {
	if e.gz != nil {
		return e.gz.Write(p)
	}
	return e.file.Write(p)
}

func (e *encodedWriter) Close() error {
	if e.closed {
		return nil
	}
	e.closed = true
	var err error
	if e.gz != nil {
		err = e.gz.Close()
	}
	if e.file != nil {
		if ferr := e.file.Close(); err == nil {
			err = ferr
		}
	}
	if err != nil {
		return fmt.Errorf("godas: close output: %w", err)
	}
	return nil
}
