package multi_reader_buffer_test

import (
	"bytes"
	"io"
	"testing"

	"multi_reader_buffer"
)

func newSizedReader(data []byte) *sizedReader {
	return &sizedReader{r: bytes.NewReader(data)}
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

func TestMultiReader_Read_Success(t *testing.T) {
	r1 := newSizedReader([]byte("Hello, "))
	r2 := newSizedReader([]byte("world"))
	r3 := newSizedReader([]byte("!\n"))
	mr, err := multi_reader_buffer.NewMultiReader(2, r1, r2, r3)
	if err != nil {
		t.Fatalf("construct error = %v", err)
	}
	buf := make([]byte, 20)

	n, err := mr.Read(buf)

	if err != nil && err != io.EOF {
		t.Fatalf("read error = %v, want nil or eof", err)
	}
	if n != 14 {
		t.Errorf("read n = %d, want 14", n)
	}
	got := string(buf[:n])
	want := "Hello, world!\n"
	if got != want {
		t.Errorf("read data = %q, want %q", got, want)
	}
}

func TestMultiReader_Read_Partial(t *testing.T) {
	r1 := newSizedReader([]byte("Hello"))
	r2 := newSizedReader([]byte("world"))
	mr, err := multi_reader_buffer.NewMultiReader(2, r1, r2)
	if err != nil {
		t.Fatalf("construct error = %v", err)
	}
	buf := make([]byte, 3)

	n, err := mr.Read(buf)

	if err != nil {
		t.Fatalf("read error = %v, want nil", err)
	}
	if n != 3 {
		t.Errorf("read n = %d, want 3", n)
	}
	if string(buf[:n]) != "Hel" {
		t.Errorf("read data = %q, want %q", string(buf[:n]), "Hel")
	}
}

func TestMultiReader_Seek_RewindAfterFullRead(t *testing.T) {
	r1 := newSizedReader([]byte("Hello, "))
	r2 := newSizedReader([]byte("world"))
	r3 := newSizedReader([]byte("!\n"))
	mr, err := multi_reader_buffer.NewMultiReader(2, r1, r2, r3)
	if err != nil {
		t.Fatalf("NewMultiReader: %v", err)
	}
	buf1 := make([]byte, 20)
	n1, err := mr.Read(buf1)
	if err != nil && err != io.EOF {
		t.Fatalf("first read: err = %v", err)
	}
	if n1 != 14 {
		t.Fatalf("first read: n = %d, want 14", n1)
	}
	pos, err := mr.Seek(0, io.SeekStart)
	if err != nil {
		t.Fatalf("Seek(0, SeekStart): %v", err)
	}
	if pos != 0 {
		t.Fatalf("Seek: pos = %d, want 0", pos)
	}
	buf2 := make([]byte, 20)

	n2, err := mr.Read(buf2)

	if err != nil && err != io.EOF {
		t.Fatalf("second read: err = %v", err)
	}
	if n2 != 14 {
		t.Errorf("second read: n = %d, want 14 (readers after first were not reset)", n2)
	}
	got := string(buf2[:n2])
	want := "Hello, world!\n"
	if got != want {
		t.Errorf("second read: got %q, want %q", got, want)
	}
}

func TestMultiReader_Seek_Success(t *testing.T) {
	tests := []struct {
		name        string
		offset      int64
		whence      int
		initialPos  int64
		wantPos     int64
		wantData    string
	}{
		{
			name:     "SeekStart to beginning",
			offset:   0,
			whence:   io.SeekStart,
			wantPos:  0,
			wantData: "Hello, world!\n",
		},
		{
			name:     "SeekStart to middle",
			offset:   7,
			whence:   io.SeekStart,
			wantPos:  7,
			wantData: "world!\n",
		},
		{
			name:     "SeekStart to end",
			offset:   13,
			whence:   io.SeekStart,
			wantPos:  13,
			wantData: "\n",
		},
		{
			name:     "SeekCurrent forward from start",
			offset:   3,
			whence:   io.SeekCurrent,
			wantPos:  3,
			wantData: "lo, world!\n",
		},
		{
			name:       "SeekCurrent backward from position 3",
			offset:     -2,
			whence:     io.SeekCurrent,
			initialPos: 3,
			wantPos:    1,
			wantData:   "ello, world!\n",
		},
		{
			name:       "SeekCurrent forward from position 3",
			offset:     5,
			whence:     io.SeekCurrent,
			initialPos: 3,
			wantPos:    8,
			wantData:   "orld!\n",
		},
		{
			name:     "SeekEnd from end",
			offset:   0,
			whence:   io.SeekEnd,
			wantPos:  14,
			wantData: "",
		},
		{
			name:     "SeekEnd backward",
			offset:   -5,
			whence:   io.SeekEnd,
			wantPos:  9,
			wantData: "rld!\n",
		},
		{
			name:     "SeekEnd to beginning",
			offset:   -14,
			whence:   io.SeekEnd,
			wantPos:  0,
			wantData: "Hello, world!\n",
		},
		{
			name:   "SeekStart beyond end",
			offset: 15,
			whence: io.SeekStart,
			wantPos: 15,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r1 := newSizedReader([]byte("Hello, "))
			r2 := newSizedReader([]byte("world"))
			r3 := newSizedReader([]byte("!\n"))
			mr, err := multi_reader_buffer.NewMultiReader(2, r1, r2, r3)
			if err != nil {
				t.Fatalf("construct error = %v", err)
			}
			if tt.initialPos > 0 {
				mr.Seek(tt.initialPos, io.SeekStart)
			}

			gotPos, err := mr.Seek(tt.offset, tt.whence)

			if gotPos != tt.wantPos {
				t.Errorf("seek position = %d, want %d", gotPos, tt.wantPos)
			}

			if tt.wantData != "" {
				buf := make([]byte, 20)
				n, readErr := mr.Read(buf)
				if readErr != nil && readErr != io.EOF {
					t.Errorf("read after seek error = %v", readErr)
					return
				}
				gotData := string(buf[:n])
				if gotData != tt.wantData {
					t.Errorf("read after seek data = %q, want %q", gotData, tt.wantData)
				}
			}
		})
	}
}

func TestMultiReader_Close_Success(t *testing.T) {
	r1 := newSizedReader([]byte("Hello"))
	r2 := newSizedReader([]byte("world"))
	mr, err := multi_reader_buffer.NewMultiReader(2, r1, r2)
	if err != nil {
		t.Fatalf("construct error = %v", err)
	}

	err = mr.Close()

	if err != nil {
		t.Errorf("close error = %v, want nil", err)
	}
}

func TestMultiReader_Size_Success(t *testing.T) {
	tests := []struct {
		name    string
		readers []multi_reader_buffer.SizedReadSeekCloser
		want    int64
	}{
		{
			name: "single reader",
			readers: []multi_reader_buffer.SizedReadSeekCloser{
				newSizedReader([]byte("Hello")),
			},
			want: 5,
		},
		{
			name: "multiple readers",
			readers: []multi_reader_buffer.SizedReadSeekCloser{
				newSizedReader([]byte("Hello, ")),
				newSizedReader([]byte("world")),
				newSizedReader([]byte("!\n")),
			},
			want: 14,
		},
		{
			name: "empty readers",
			readers: []multi_reader_buffer.SizedReadSeekCloser{
				newSizedReader([]byte("")),
				newSizedReader([]byte("test")),
				newSizedReader([]byte("")),
			},
			want: 4,
		},
		{
			name:    "no readers",
			readers: []multi_reader_buffer.SizedReadSeekCloser{},
			want:    0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mr, err := multi_reader_buffer.NewMultiReader(2, tt.readers...)
			if err != nil {
				t.Fatalf("construct error = %v", err)
			}
			got := mr.Size()
			if got != tt.want {
				t.Errorf("size = %d, want %d", got, tt.want)
			}
		})
	}
}
