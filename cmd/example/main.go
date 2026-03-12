package main

import (
	"bytes"
	"fmt"
	"io"

	"multi_reader_buffer"
)

// Client code (simplified).
func main() {
	r1 := &sizedReader{r: bytes.NewReader([]byte("Hello, "))}
	r2 := &sizedReader{r: bytes.NewReader([]byte("world"))}
	r3 := &sizedReader{r: bytes.NewReader([]byte("!\n"))}

	mr, err := multi_reader_buffer.NewMultiReader(2, r1, r2, r3)
	if err != nil {
		panic(err)
	}
	// mr.Seek(1, io.SeekStart)
	// mr.Seek(3, io.SeekCurrent)
	// mr.Seek(-3, io.SeekEnd)
	fmt.Println("size: ", mr.Size())

	buf := make([]byte, 4)
	fmt.Print("reading: ")
	for {
		n, err := mr.Read(buf)
		if n > 0 {
			fmt.Print(string(buf[:n]))
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
	}
	mr.Close()
}

type sizedReader struct {
	r *bytes.Reader
}

func (s *sizedReader) Read(p []byte) (int, error) {
	return s.r.Read(p)
}
func (s *sizedReader) Seek(off int64, whence int) (int64, error) {
	return s.r.Seek(off, whence)
}
func (s *sizedReader) Close() error {
	return nil
}
func (s *sizedReader) Size() int64 {
	cur, _ := s.Seek(0, io.SeekCurrent)
	end, _ := s.Seek(0, io.SeekEnd)
	_, _ = s.Seek(cur, io.SeekStart)
	return end
}
