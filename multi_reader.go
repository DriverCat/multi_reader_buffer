package multi_reader_buffer

import (
	"errors"
	"fmt"
	"io"
	"sync"
)

// SizedReadSeekCloser extends io.ReadSeekCloser with a Size method
// that returns the total size of the data source.
type SizedReadSeekCloser interface {
	io.ReadSeekCloser
	Size() int64
}

// MultiReader combines multiple SizedReadSeekCloser readers into a single reader.
// It reads data sequentially from all readers in the order they were provided.
// MultiReader implements SizedReadSeekCloser interface.
type MultiReader struct {
	rs             []SizedReadSeekCloser
	offsets        []int64
	curReaderIndex int
	curPos         int64

	buffers            [][]byte
	curBufferReadIndex int
	curBufferReadPos   int
	validBufferLens    []int
	bufStart           []int64
	bufWritePos        int64

	chReady        chan int
	chFree         chan int
	chErr          chan error
	chPrefetchDone chan struct{}
	chFreeClosed   chan struct{}

	readyQ []int

	mu *sync.Mutex
}

const bufferSize = 1024 * 1024

var _ SizedReadSeekCloser = (*MultiReader)(nil)

// NewMultiReader creates a new MultiReader that combines the given readers.
// It reads data sequentially from all readers in the order they were provided.
// buffersNum specifies the number of internal buffers used for asynchronous prefetching.
func NewMultiReader(buffersNum int, rs ...SizedReadSeekCloser) (*MultiReader, error) {
	if buffersNum <= 0 {
		return nil, fmt.Errorf("buffers amount should be above zero")
	}

	offsets := make([]int64, len(rs)+1)
	validBufferLens := make([]int, buffersNum)
	buffers := make([][]byte, buffersNum)
	bufStart := make([]int64, buffersNum)
	readyQ := make([]int, 0)
	chReady := make(chan int, buffersNum)
	chFree := make(chan int, buffersNum)
	chErr := make(chan error, 1)
	chPrefetchDone := make(chan struct{})
	chFreeClosed := make(chan struct{}, 1)

	for bi := range buffers {
		buffers[bi] = make([]byte, bufferSize)
		chFree <- bi
	}

	for i, r := range rs {
		size := r.Size()
		if size < 0 {
			return nil, fmt.Errorf("reader %d has negative size: %d", i, size)
		}
		offsets[i+1] = offsets[i] + size
	}

	mr := &MultiReader{
		rs:                 rs,
		offsets:            offsets,
		buffers:            buffers,
		chReady:            chReady,
		chFree:             chFree,
		chErr:              chErr,
		chFreeClosed:       chFreeClosed,
		chPrefetchDone:     chPrefetchDone,
		validBufferLens:    validBufferLens,
		bufStart:           bufStart,
		curBufferReadIndex: -1,
		readyQ:             readyQ,
		mu:                 &sync.Mutex{},
	}
	go mr.prefetch()

	return mr, nil
}

// Read reads data from the internal prefetched buffers into p.
// Read is not safe for concurrent use. It should not be called concurrently
// with other Read or Seek calls, and must not be called after Close.
func (mr *MultiReader) Read(p []byte) (n int, err error) {
	select {
	case err, ok := <-mr.chErr:
		if ok && err != nil {
			return n, err
		}
	default:
	}

	var i int
	var curBufferValidLen int

	if mr.curBufferReadIndex >= 0 {
		mr.mu.Lock()
		curBufferValidLen = mr.validBufferLens[mr.curBufferReadIndex]
		mr.mu.Unlock()
	}

	if mr.curBufferReadIndex >= 0 &&
		mr.curBufferReadIndex < len(mr.buffers) &&
		mr.curBufferReadPos < curBufferValidLen {

		i = mr.curBufferReadIndex
	} else {
		if len(mr.readyQ) == 0 {
			if err := mr.fillReadyQ(); err != nil {
				if errors.Is(err, io.EOF) && n > 0 {
					return n, nil
				}
				return n, err
			}
		}

		i = mr.readyQ[0]
		if i < 0 || i >= len(mr.buffers) {
			return 0, fmt.Errorf("invalid buffer index: %d", i)
		}
		mr.readyQ = mr.readyQ[1:]
		mr.curBufferReadIndex = i
		mr.curBufferReadPos = 0
	}

	mr.mu.Lock()
	end := mr.validBufferLens[i]
	mr.mu.Unlock()

	for len(p) > 0 {
		start := mr.curBufferReadPos
		if start < 0 || end > len(mr.buffers[i]) || start > end {
			return n, fmt.Errorf("invalid buffer slice bounds: start=%d, end=%d", start, end)
		}
		chunk := mr.buffers[i][start:end]

		copied := copy(p, chunk)
		n += copied
		mr.curBufferReadPos += copied
		if mr.curBufferReadPos == end {
			mr.chFree <- i
			mr.curBufferReadIndex = -1
			mr.curBufferReadPos = 0

			if len(p) == copied {
				return n, nil
			}

			p = p[copied:]

			for {
				if len(p) == 0 {
					return n, nil
				}

				if len(mr.readyQ) > 0 {
					i = mr.readyQ[0]
					if i < 0 || i >= len(mr.buffers) {
						return 0, fmt.Errorf("invalid buffer index: %d", i)
					}
					mr.readyQ = mr.readyQ[1:]
					mr.curBufferReadIndex = i
					mr.curBufferReadPos = 0
					mr.mu.Lock()
					end = mr.validBufferLens[i]
					mr.mu.Unlock()
					break
				}

				if err := mr.fillReadyQ(); err != nil {
					if errors.Is(err, io.EOF) && n > 0 {
						return n, nil
					}
					return n, err
				}
			}

			continue
		}

		if len(p) == copied {
			return n, nil
		}

		p = p[copied:]
	}

	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

// Seek sets the offset for the next Read operation.
// If the target offset is within already-prefetched buffers, it updates the buffer position
// without touching underlying readers.
// If the offset is outside prefetched data, it stops the
// current prefetch goroutine, repositions all underlying readers to the
// target offset, resets buffer state, and restarts prefetch from the new position.
// Seek is not safe for concurrent use. It should not be called concurrently
// with Read or other Seek calls, and must not be called after Close.
func (mr *MultiReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekEnd:
		offset += mr.Size()
	case io.SeekCurrent:
		mr.mu.Lock()
		offset = mr.curPos + offset
		mr.mu.Unlock()
	}

	if offset < 0 {
		return 0, fmt.Errorf("invalid offset: negative")
	}

	if offset >= mr.Size() {
		oldDone := mr.chPrefetchDone
		if oldDone != nil {
			if mr.chFree != nil {
				close(mr.chFree)
			}
			<-oldDone
		}

		mr.readyQ = mr.readyQ[:0]
		mr.curBufferReadIndex = -1
		mr.curBufferReadPos = 0
		mr.mu.Lock()
		mr.curReaderIndex = len(mr.rs)
		mr.curPos = offset
		mr.mu.Unlock()

		return offset, nil
	}

	if len(mr.readyQ) == 0 {
		if err := mr.fillReadyQ(); err != nil && err != io.EOF {
			return 0, err
		}
	}

	resOffset, err := mr.seekInBuffer(offset)
	if err == nil {
		return resOffset, nil
	}

	if err := mr.resetPrefetch(offset); err != nil {
		mr.mu.Lock()
		pos := mr.curPos
		mr.mu.Unlock()
		return pos, err
	}

	return offset, nil
}

// Close stops the prefetch goroutine, closes all underlying readers, frees
// resources, and returns any errors encountered during closing.
// Close must only be called once; calling it again has undefined behavior.
// After Close, all methods on MultiReader become invalid and must not be called.
func (mr *MultiReader) Close() error {
	oldDone := mr.chPrefetchDone
	if oldDone != nil {
		if mr.chFree != nil {
			close(mr.chFree)
		}
		<-oldDone
	}

	if mr.chErr != nil {
		close(mr.chErr)
	}
	mr.buffers = [][]byte{}
	mr.validBufferLens = nil
	mr.bufStart = nil

	var errs []error
	for _, r := range mr.rs {
		if err := r.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	mr.rs = nil
	return errors.Join(errs...)
}

// Size returns the total size of all underlying readers combined.
func (mr *MultiReader) Size() int64 {
	return mr.offsets[len(mr.offsets)-1]
}

// prefetch is the background goroutine that asynchronously fills internal buffers with data from the underlying readers.
func (mr *MultiReader) prefetch() {
	done := mr.chPrefetchDone
	if done != nil {
		defer close(done)
	}

	for {
		select {
		case bi, ok := <-mr.chFree:
			if !ok {
				if mr.chReady != nil {
					close(mr.chReady)
					<-mr.chFreeClosed
				}
				return
			}

			read, err := mr.readBuffer(mr.buffers[bi])
			if (err != nil && err != io.EOF) || read < 0 {
				if read < 0 && err == nil {
					err = fmt.Errorf("reader returned negative bytes amount")
				}
				select {
				case mr.chErr <- err:
				default:
				}
				if mr.chReady != nil {
					close(mr.chReady)
				}
				return
			}

			mr.mu.Lock()
			mr.bufStart[bi] = mr.bufWritePos
			mr.bufWritePos += int64(read)
			mr.validBufferLens[bi] = read
			mr.mu.Unlock()

			if read > 0 {
				select {
				case mr.chReady <- bi:
				case <-mr.chFreeClosed:
					if mr.chReady != nil {
						close(mr.chReady)
					}
					return
				}
			}

			if err == io.EOF {
				if mr.chReady != nil {
					close(mr.chReady)
				}
				return
			} else if read == 0 {
				mr.chFree <- bi
			}
		}
	}
}

// resetPrefetch repositions all underlying readers to the target global offset, stops the current prefetch goroutine,
// resets all buffer metadata, recreates channels, and starts a new prefetch goroutine from the new position.
func (mr *MultiReader) resetPrefetch(offset int64) error {
	readerIdx, err := mr.getReaderIndByOffset(offset)
	if err != nil {
		return err
	}
	readerStart := mr.offsets[readerIdx]
	local := offset - readerStart

	oldDone := mr.chPrefetchDone
	if oldDone != nil {
		if mr.chFree != nil {
			close(mr.chFree)
			mr.chFreeClosed <- struct{}{}
		}
		<-oldDone
	}

	mr.mu.Lock()
	for i := readerIdx; i < len(mr.rs); i++ {
		r := mr.rs[i]
		if i == readerIdx {
			if _, err := r.Seek(local, io.SeekStart); err != nil {
				mr.mu.Unlock()
				return err
			}
		} else {
			if _, err := r.Seek(0, io.SeekStart); err != nil {
				mr.mu.Unlock()
				return err
			}
		}
	}
	mr.mu.Unlock()

	for i := range mr.validBufferLens {
		mr.validBufferLens[i] = 0
		mr.bufStart[i] = 0
	}
	mr.readyQ = mr.readyQ[:0]
	mr.curBufferReadIndex = -1
	mr.curBufferReadPos = 0
	mr.bufWritePos = offset

	buffersNum := len(mr.buffers)
	mr.chReady = make(chan int, buffersNum)
	mr.chFree = make(chan int, buffersNum)
	mr.chErr = make(chan error, 1)
	mr.chPrefetchDone = make(chan struct{})
	mr.chFreeClosed = make(chan struct{}, 1)
	for bi := range mr.buffers {
		mr.chFree <- bi
	}

	mr.mu.Lock()
	mr.curReaderIndex = readerIdx
	mr.curPos = offset
	mr.mu.Unlock()

	go mr.prefetch()

	return nil
}

// readBuffer reads data from the underlying readers sequentially into p.
// Returns the total number of bytes read and any error encountered.
func (mr *MultiReader) readBuffer(p []byte) (n int, err error) {
	if len(mr.rs) == 0 {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}

	mr.mu.Lock()
	i := mr.curReaderIndex
	mr.mu.Unlock()

	for ; i < len(mr.rs); i++ {
		r := mr.rs[i]

		read, err := r.Read(p)
		n += read
		if err == io.EOF && i == len(mr.rs)-1 {
			mr.mu.Lock()
			mr.curPos += int64(n)
			mr.curReaderIndex = len(mr.rs)
			mr.mu.Unlock()
			return n, io.EOF
		} else if err == io.EOF {
			err = nil
			mr.mu.Lock()
			mr.curReaderIndex = i + 1
			mr.mu.Unlock()
			if read == 0 {
				continue
			} else {
				mr.mu.Lock()
				mr.curPos += int64(n)
				mr.mu.Unlock()
				return n, nil
			}
		} else if err != nil {
			mr.mu.Lock()
			mr.curPos += int64(n)
			mr.mu.Unlock()
			return n, err
		}

		p = p[read:]

		if len(p) == 0 {
			break
		}
	}

	mr.mu.Lock()
	mr.curPos += int64(n)
	mr.mu.Unlock()
	if n == 0 {
		return 0, io.EOF
	}
	return n, nil
}

// seekInBuffer searches for the target offset within already-prefetched buffers without touching underlying readers.
func (mr *MultiReader) seekInBuffer(offset int64) (int64, error) {
	if mr.curBufferReadIndex >= 0 && mr.curBufferReadIndex < len(mr.buffers) {
		mr.mu.Lock()
		l := mr.validBufferLens[mr.curBufferReadIndex]
		start := mr.bufStart[mr.curBufferReadIndex]
		mr.mu.Unlock()
		if l > 0 {
			end := start + int64(l)
			if offset >= start && offset < end {
				mr.curBufferReadPos = int(offset - start)
				mr.mu.Lock()
				mr.curPos = offset
				mr.mu.Unlock()
				return offset, nil
			}
		}
	}

	for qi, bi := range mr.readyQ {
		if bi < 0 || bi >= len(mr.buffers) {
			continue
		}

		mr.mu.Lock()
		l := mr.validBufferLens[bi]
		start := mr.bufStart[bi]
		mr.mu.Unlock()
		if l == 0 {
			continue
		}
		end := start + int64(l)
		if offset >= start && offset < end {
			mr.curBufferReadIndex = bi
			mr.curBufferReadPos = int(offset - start)
			mr.mu.Lock()
			mr.curPos = offset
			mr.mu.Unlock()
			mr.readyQ = mr.readyQ[qi+1:]

			return offset, nil
		}
	}

	return 0, fmt.Errorf("position not found in buffer")
}

// getReaderIndByOffset maps a global stream offset to the index of the underlying reader that contains that offset.
func (mr *MultiReader) getReaderIndByOffset(offset int64) (n int, err error) {
	if len(mr.offsets) == 0 {
		return 0, errors.New("invalid offset: no readers")
	}

	if offset < 0 {
		return 0, errors.New("invalid offset: negative")
	}

	lo, hi := 0, len(mr.offsets)-2
	for lo <= hi {
		mid := lo + (hi-lo)/2
		start := mr.offsets[mid]
		end := mr.offsets[mid+1]

		if offset < start {
			hi = mid - 1
		} else if offset >= end {
			lo = mid + 1
		} else {
			return mid, nil
		}
	}

	return 0, errors.New("invalid offset: beyond end")
}

// fillReadyQ ensures that at least one buffer index is present in readyQ.
func (mr *MultiReader) fillReadyQ() error {
	bi, ok := <-mr.chReady
	if !ok {
		select {
		case err, ok := <-mr.chErr:
			if ok && err != nil {
				return err
			}
		default:
		}
		return io.EOF
	}
	mr.readyQ = append(mr.readyQ, bi)

	for {
		select {
		case bi2, ok2 := <-mr.chReady:
			if !ok2 {
				return nil
			}
			mr.readyQ = append(mr.readyQ, bi2)
		default:
			return nil
		}
	}
}
