/*
 * Copyright 2022 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package ext

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/cloudwego/hertz/pkg/common/bytebufferpool"
	errs "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/common/test/assert"
	"github.com/cloudwego/hertz/pkg/common/test/mock"
	"github.com/cloudwego/hertz/pkg/protocol"
)

func createChunkedBody(body, rest []byte, trailer map[string]string, hasTrailer bool) []byte {
	var b []byte
	chunkSize := 1
	for len(body) > 0 {
		if chunkSize > len(body) {
			chunkSize = len(body)
		}
		b = append(b, []byte(fmt.Sprintf("%x\r\n", chunkSize))...)
		b = append(b, body[:chunkSize]...)
		b = append(b, []byte("\r\n")...)
		body = body[chunkSize:]
		chunkSize++
	}
	if hasTrailer {
		b = append(b, "0\r\n"...)
		for k, v := range trailer {
			b = append(b, k...)
			b = append(b, ": "...)
			b = append(b, v...)
			b = append(b, "\r\n"...)
		}
		b = append(b, "\r\n"...)
	}
	return append(b, rest...)
}

func testChunkedSkipRest(t *testing.T, data, rest string) {
	var pool bytebufferpool.Pool
	reader := mock.NewZeroCopyReader(data)

	bs := AcquireBodyStream(pool.Get(), reader, &protocol.Trailer{}, -1)
	err := bs.(*bodyStream).skipRest(0)
	assert.Nil(t, err)

	rest_data, err := io.ReadAll(reader)
	assert.Nil(t, err)
	assert.DeepEqual(t, rest, string(rest_data))
}

// testChunkedSkipRestAfterRead lets the "handler" read the given byte counts
// (each read may return fewer bytes than requested when it reaches the end of
// a chunk) and then checks that releasing the stream lands exactly on the next
// request boundary.
func testChunkedSkipRestAfterRead(t *testing.T, data, rest string, reads ...int) {
	var pool bytebufferpool.Pool
	reader := mock.NewZeroCopyReader(data)

	bs := AcquireBodyStream(pool.Get(), reader, &protocol.Trailer{}, -1)
	for _, size := range reads {
		buf := make([]byte, size)
		n, err := bs.Read(buf)
		assert.Nil(t, err)
		assert.DeepEqual(t, size, n)
	}

	assert.Nil(t, ReleaseBodyStream(bs))

	restData, err := io.ReadAll(reader)
	assert.Nil(t, err)
	assert.DeepEqual(t, rest, string(restData))
}

func testChunkedSkipRestWithBodySize(t *testing.T, bodySize int) {
	body := mock.CreateFixedBody(bodySize)
	rest := mock.CreateFixedBody(bodySize)
	data := createChunkedBody(body, rest, map[string]string{"foo": "bar"}, true)

	testChunkedSkipRest(t, string(data), string(rest))
}

func TestChunkedSkipRest(t *testing.T) {
	t.Parallel()

	testChunkedSkipRest(t, "0\r\n\r\n", "")
	testChunkedSkipRest(t, "0\r\n\r\nHTTP/1.1 / POST", "HTTP/1.1 / POST")
	testChunkedSkipRest(t, "0\r\nHertz: test\r\nfoo: bar\r\n\r\nHTTP/1.1 / POST", "HTTP/1.1 / POST")

	testChunkedSkipRestWithBodySize(t, 5)

	// medium-size body
	testChunkedSkipRestWithBodySize(t, 43488)

	// big body
	testChunkedSkipRestWithBodySize(t, 3*1024*1024)

	const nextReq = "GET / HTTP/1.1\r\n\r\n"

	// The handler reads part of the first chunk with a 2-byte buffer and
	// returns. skipRest has to discard the rest of that chunk.
	testChunkedSkipRestAfterRead(t, "10\r\n0123456789abcdef\r\n0\r\n\r\n"+nextReq, nextReq, 2)

	// Two chunks; the handler stops in the middle of the first one.
	testChunkedSkipRestAfterRead(t, "a\r\n0123456789\r\n5\r\nabcde\r\n0\r\n\r\n"+nextReq, nextReq, 4)

	// The handler reads through the end of the first chunk and returns at a
	// chunk boundary.
	testChunkedSkipRestAfterRead(t, "a\r\n0123456789\r\n5\r\nabcde\r\n0\r\n\r\n"+nextReq, nextReq, 10)

	// Several reads, stopping in the middle of the first chunk.
	testChunkedSkipRestAfterRead(t, "a\r\n0123456789\r\n5\r\nabcde\r\n0\r\n\r\n"+nextReq, nextReq, 3, 3, 3)
}

// countingReader is a fake network.Reader which records how many bytes were
// touched through each of Peek/Skip/Read. It embeds mock.ZeroCopyReader so it
// also implements io.Reader, like the real transport readers do.
type countingReader struct {
	mock.ZeroCopyReader
	peeked   int
	skipped  int
	readSize int
}

func newCountingReader(data string) *countingReader {
	return &countingReader{ZeroCopyReader: mock.NewZeroCopyReader(data)}
}

func (r *countingReader) Peek(n int) ([]byte, error) {
	b, err := r.ZeroCopyReader.Peek(n)
	if len(b) > 0 {
		r.peeked += n
	}
	return b, err
}

func (r *countingReader) Skip(n int) error {
	err := r.ZeroCopyReader.Skip(n)
	if err == nil {
		r.skipped += n
	}
	return err
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.ZeroCopyReader.Read(p)
	r.readSize += n
	return n, err
}

// ReadByte is also used to consume chunk framing (CRLF after a chunk size
// line), so it counts as consumed bytes as well.
func (r *countingReader) ReadByte() (byte, error) {
	b, err := r.ZeroCopyReader.ReadByte()
	if err == nil {
		r.skipped++
	}
	return b, err
}

// consumed returns the number of bytes removed from the connection. Peek
// doesn't consume anything, so it is not included.
func (r *countingReader) consumed() int {
	return r.skipped + r.readSize
}

// chunkDataWithin returns how many chunk data bytes (excluding chunk size
// lines, CRLFs and the trailer) lie in the first n wire bytes of the given
// chunked body. It lets tests translate consumed wire bytes, which include
// protocol framing, into the amount of request body data that was discarded.
func chunkDataWithin(data string, n int) int {
	dataLen := 0
	wire := 0
	for {
		eol := strings.Index(data[wire:], "\r\n")
		if eol < 0 {
			return dataLen
		}
		size, err := strconv.ParseInt(data[wire:wire+eol], 16, 32)
		if err != nil {
			return dataLen
		}
		wire += eol + 2
		if size == 0 {
			return dataLen
		}
		remaining := n - wire
		if remaining <= 0 {
			return dataLen
		}
		if remaining < int(size) {
			return dataLen + remaining
		}
		dataLen += int(size)
		wire += int(size) + 2 // data + CRLF
		if wire > n {
			return dataLen
		}
	}
}

func TestBodyStreamFixedSizeSkipRest(t *testing.T) {
	const nextReq = "GET / HTTP/1.1\r\n\r\n"

	// contentLength 10000, 8192 bytes prefetched, the remaining 1808 body
	// bytes and the next request are on the connection.
	prefetched := mock.CreateFixedBody(8192)
	onConn := append(mock.CreateFixedBody(1808), nextReq...)
	const contentLength = 10000

	var pool bytebufferpool.Pool
	reader := mock.NewZeroCopyReader(string(onConn))
	bs := AcquireBodyStream(pool.Get(), reader, nil, contentLength)
	// Pretend the 8192 prefetched bytes were pre-read from the connection.
	bs.(*bodyStream).prefetchedBytes = bytes.NewReader(prefetched)

	// The handler reads with a 4096-byte buffer three times.
	buf := make([]byte, 4096)
	n, err := bs.Read(buf)
	assert.Nil(t, err)
	assert.DeepEqual(t, 4096, n)
	n, err = bs.Read(buf)
	assert.Nil(t, err)
	assert.DeepEqual(t, 4096, n)
	n, err = bs.Read(buf)
	assert.True(t, err == io.EOF)
	assert.DeepEqual(t, 1808, n)

	assert.Nil(t, ReleaseBodyStream(bs))

	rest, err := io.ReadAll(reader)
	assert.Nil(t, err)
	assert.DeepEqual(t, nextReq, string(rest))
}

func TestBodyStreamFixedSizeReadFromReader(t *testing.T) {
	// The same as above but with an explicit io.Reader for the connection:
	// the pointed-to mock.ZeroCopyReader is reached through its Read method,
	// so the read must be bounded by the remaining body length too.
	const nextReq = "GET / HTTP/1.1\r\n\r\n"
	prefetched := mock.CreateFixedBody(8192)
	onConn := append(mock.CreateFixedBody(1808), nextReq...)

	var pool bytebufferpool.Pool
	reader := mock.NewZeroCopyReader(string(onConn))
	bs := AcquireBodyStream(pool.Get(), reader, nil, 10000)
	bs.(*bodyStream).prefetchedBytes = bytes.NewReader(prefetched)

	buf := make([]byte, 4096)
	for i := 0; i < 2; i++ {
		n, err := bs.Read(buf)
		assert.Nil(t, err)
		assert.DeepEqual(t, 4096, n)
	}
	n, err := bs.Read(buf)
	assert.True(t, err == io.EOF)
	assert.DeepEqual(t, 1808, n)

	assert.Nil(t, ReleaseBodyStream(bs))
	rest, err := io.ReadAll(reader)
	assert.Nil(t, err)
	assert.DeepEqual(t, nextReq, string(rest))
}

func TestBodyStreamSkipRestOffsetEqualPrefetchSize(t *testing.T) {
	// offset == 8192 == prefetch size: nothing from the prefetched buffer was
	// consumed, so all contentLength-8192 bytes are still on the connection.
	var pool bytebufferpool.Pool
	reader := mock.NewZeroCopyReader(string(mock.CreateFixedBody(1808)) + "GET / HTTP/1.1\r\n\r\n")
	bs := AcquireBodyStream(pool.Get(), reader, nil, 10000)
	bs.(*bodyStream).offset = 8192
	bs.(*bodyStream).prefetchedBytes = bytes.NewReader(mock.CreateFixedBody(8192))

	assert.Nil(t, ReleaseBodyStream(bs))
	rest, err := io.ReadAll(reader)
	assert.Nil(t, err)
	assert.DeepEqual(t, "GET / HTTP/1.1\r\n\r\n", string(rest))
}

func TestBodyStreamDrainLimitFixedSize(t *testing.T) {
	const nextReq = "GET / HTTP/1.1\r\n\r\n"

	t.Run("within limit", func(t *testing.T) {
		var pool bytebufferpool.Pool
		reader := newCountingReader(string(mock.CreateFixedBody(1808)) + nextReq)
		bs := AcquireBodyStream(pool.Get(), reader, nil, 10000)
		bs.(*bodyStream).prefetchedBytes = bytes.NewReader(mock.CreateFixedBody(8192))

		assert.Nil(t, ReleaseBodyStream(bs, 2000))
		assert.DeepEqual(t, 1808, reader.consumed())
		rest, err := io.ReadAll(reader.ZeroCopyReader)
		assert.Nil(t, err)
		assert.DeepEqual(t, nextReq, string(rest))
	})

	t.Run("exceeds limit without reading", func(t *testing.T) {
		var pool bytebufferpool.Pool
		reader := newCountingReader(string(mock.CreateFixedBody(1808)) + nextReq)
		bs := AcquireBodyStream(pool.Get(), reader, nil, 10000)
		bs.(*bodyStream).prefetchedBytes = bytes.NewReader(mock.CreateFixedBody(8192))

		err := ReleaseBodyStream(bs, 1807)
		assert.True(t, errors.Is(err, errs.ErrBodyStreamDrainExceeded))
		// The remaining size is known before draining, so nothing at all is
		// read from the connection.
		assert.DeepEqual(t, 0, reader.consumed())
	})
}

func TestBodyStreamDrainLimitChunked(t *testing.T) {
	// Chunks of 10, 5 and 8 data bytes; the handler reads 4 bytes.
	const chunked = "a\r\n0123456789\r\n5\r\nabcde\r\n8\r\nABCDEFGH\r\n0\r\n\r\n"
	const nextReq = "GET / HTTP/1.1\r\n\r\n"

	setup := func(t *testing.T) (*countingReader, *bodyStream, int) {
		var pool bytebufferpool.Pool
		reader := newCountingReader(chunked + nextReq)
		bs := AcquireBodyStream(pool.Get(), reader, &protocol.Trailer{}, -1).(*bodyStream)
		buf := make([]byte, 4)
		n, err := bs.Read(buf)
		assert.Nil(t, err)
		assert.DeepEqual(t, 4, n)
		return reader, bs, reader.consumed()
	}

	t.Run("limit 20", func(t *testing.T) {
		reader, bs, base := setup(t)
		assert.Nil(t, ReleaseBodyStream(bs, 20))
		// Chunk data left: 6 + 5 + 8 = 19, so 19 data bytes are discarded.
		// The chunk size lines, the CRLFs and the trailer do not count towards
		// the limit but still leave the connection.
		assert.DeepEqual(t, 19, chunkDataWithin(chunked, reader.consumed())-chunkDataWithin(chunked, base))
		rest, err := io.ReadAll(reader.ZeroCopyReader)
		assert.Nil(t, err)
		assert.DeepEqual(t, nextReq, string(rest))
	})

	t.Run("limit 18", func(t *testing.T) {
		reader, bs, base := setup(t)
		err := ReleaseBodyStream(bs, 18)
		assert.True(t, errors.Is(err, errs.ErrBodyStreamDrainExceeded))
		// 19 data bytes remain and the third chunk (8 data bytes) does not fit
		// into the remaining budget, so only the first two chunks (6+5=11)
		// may be discarded. Nothing of the third chunk's data is touched.
		discarded := chunkDataWithin(chunked, reader.consumed()) - chunkDataWithin(chunked, base)
		assert.True(t, discarded <= 18)
		assert.DeepEqual(t, 11, discarded)
	})
}

func TestBodyStream_Reset(t *testing.T) {
	t.Parallel()
	bs := bodyStream{
		prefetchedBytes: bytes.NewReader([]byte("aaa")),
		reader:          mock.NewZeroCopyReader("bbb"),
		trailer:         &protocol.Trailer{},
		offset:          10,
		contentLength:   20,
		chunkLeft:       50,
		chunkEOF:        true,
	}

	bs.reset()

	assert.Nil(t, bs.prefetchedBytes)
	assert.Nil(t, bs.reader)
	assert.Nil(t, bs.trailer)
	assert.DeepEqual(t, 0, bs.offset)
	assert.DeepEqual(t, 0, bs.contentLength)
	assert.DeepEqual(t, 0, bs.chunkLeft)
	assert.False(t, bs.chunkEOF)
}

func TestReadBodyWithStreaming(t *testing.T) {
	t.Run("TestBodyFixedSize", func(t *testing.T) {
		bodySize := 1024
		body := mock.CreateFixedBody(bodySize)
		reader := mock.NewZeroCopyReader(string(body))
		dst, err := ReadBodyWithStreaming(reader, bodySize, -1, nil)
		assert.Nil(t, err)
		assert.DeepEqual(t, body, dst)
	})

	t.Run("TestBodyFixedSizeMaxContentLength", func(t *testing.T) {
		bodySize := 8 * 1024 * 2
		body := mock.CreateFixedBody(bodySize)
		reader := mock.NewZeroCopyReader(string(body))
		dst, err := ReadBodyWithStreaming(reader, bodySize, 8*1024*10, nil)
		assert.Nil(t, err)
		assert.DeepEqual(t, body[:maxContentLengthInStream], dst)
	})

	t.Run("TestBodyIdentity", func(t *testing.T) {
		bodySize := 1024
		body := mock.CreateFixedBody(bodySize)
		reader := mock.NewZeroCopyReader(string(body))
		dst, err := ReadBodyWithStreaming(reader, -2, 512, nil)
		assert.Nil(t, err)
		assert.DeepEqual(t, body, dst)
	})

	t.Run("TestErrBodyTooLarge", func(t *testing.T) {
		bodySize := 2048
		body := mock.CreateFixedBody(bodySize)
		reader := mock.NewZeroCopyReader(string(body))
		dst, err := ReadBodyWithStreaming(reader, bodySize, 1024, nil)
		assert.True(t, errors.Is(err, errBodyTooLarge))
		assert.DeepEqual(t, body[:len(dst)], dst)
	})

	t.Run("TestErrChunkedStream", func(t *testing.T) {
		bodySize := 1024
		body := mock.CreateFixedBody(bodySize)
		reader := mock.NewZeroCopyReader(string(body))
		dst, err := ReadBodyWithStreaming(reader, -1, bodySize, nil)
		assert.True(t, errors.Is(err, errChunkedStream))
		assert.Nil(t, dst)
	})
}

func TestBodyStream(t *testing.T) {
	t.Run("TestBodyStreamPrereadBuffer", func(t *testing.T) {
		bodySize := 1024
		body := mock.CreateFixedBody(bodySize)
		byteBuffer := &bytebufferpool.ByteBuffer{}
		byteBuffer.Set(body)

		bs := AcquireBodyStream(byteBuffer, mock.NewSlowReadConn(""), nil, len(body))
		defer func() {
			ReleaseBodyStream(bs)
		}()

		b := make([]byte, bodySize)
		err := bodyStreamRead(bs, b)
		assert.Nil(t, err)
		assert.DeepEqual(t, len(body), len(b))
		assert.DeepEqual(t, string(body), string(b))
	})

	t.Run("TestBodyStreamRelease", func(t *testing.T) {
		bodySize := 1024
		body := mock.CreateFixedBody(bodySize)
		byteBuffer := &bytebufferpool.ByteBuffer{}
		byteBuffer.Set(body)
		bs := AcquireBodyStream(byteBuffer, mock.NewSlowReadConn(string(body)), nil, bodySize*2)
		err := ReleaseBodyStream(bs)
		assert.Nil(t, err)
	})

	t.Run("TestBodyStreamChunked", func(t *testing.T) {
		bodySize := 5
		body := mock.CreateFixedBody(bodySize)
		expectedTrailer := map[string]string{"Foo": "chunked shit"}
		chunkedBody := mock.CreateChunkedBody(body, expectedTrailer, true)

		byteBuffer := &bytebufferpool.ByteBuffer{}
		byteBuffer.Set(chunkedBody)

		bs := AcquireBodyStream(byteBuffer, mock.NewSlowReadConn(string(chunkedBody)), &protocol.Trailer{}, -1)
		defer func() {
			ReleaseBodyStream(bs)
		}()

		b := make([]byte, bodySize)
		err := bodyStreamRead(bs, b)
		assert.Nil(t, err)
		assert.DeepEqual(t, len(body), len(b))
		assert.DeepEqual(t, string(body), string(b))
	})

	t.Run("TestBodyStreamReadFromWire", func(t *testing.T) {
		bodySize := 1024
		body := mock.CreateFixedBody(bodySize)
		byteBuffer := &bytebufferpool.ByteBuffer{}
		byteBuffer.Set(body)

		rcBodySize := 128
		rcBody := mock.CreateFixedBody(rcBodySize)
		bs := AcquireBodyStream(byteBuffer, mock.NewSlowReadConn(string(rcBody)), nil, -2)
		defer func() {
			ReleaseBodyStream(bs)
		}()

		b := make([]byte, bodySize)
		err := bodyStreamRead(bs, b)
		assert.Nil(t, err)
		assert.DeepEqual(t, len(body), len(b))
		assert.DeepEqual(t, string(body), string(b))
	})
}

func bodyStreamRead(bs io.Reader, b []byte) (err error) {
	nb := 0
	for {
		p := make([]byte, 64)
		n, rErr := bs.Read(p)
		if n > 0 {
			copy(b[nb:], p[:])
			nb = nb + n
		}

		if rErr != nil {
			if rErr != io.EOF {
				err = rErr
			}
			break
		}
	}
	return
}
