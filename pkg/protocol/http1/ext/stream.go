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
 *
 * The MIT License (MIT)
 *
 * Copyright (c) 2015-present Aliaksandr Valialkin, VertaMedia, Kirill Danshin, Erik Dubbelboer, FastHTTP Authors
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 *
 * This file may have been modified by CloudWeGo authors. All CloudWeGo
 * Modifications are Copyright 2022 CloudWeGo Authors.
 */

package ext

import (
	"bytes"
	"io"
	"sync"

	"github.com/cloudwego/hertz/internal/bytestr"
	"github.com/cloudwego/hertz/pkg/common/bytebufferpool"
	errs "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/common/utils"
	"github.com/cloudwego/hertz/pkg/network"
	"github.com/cloudwego/hertz/pkg/protocol"
)

var (
	errChunkedStream = errs.New(errs.ErrChunkedStream, errs.ErrorTypePublic, nil)

	bodyStreamPool = sync.Pool{
		New: func() interface{} {
			return &bodyStream{}
		},
	}
)

// Deprecated: Use github.com/cloudwego/hertz/pkg/protocol.NoBody instead.
var NoBody = protocol.NoBody

type bodyStream struct {
	prefetchedBytes *bytes.Reader
	reader          network.Reader
	trailer         *protocol.Trailer
	offset          int
	contentLength   int
	chunkLeft       int
	// whether the chunk has reached the EOF
	chunkEOF bool
}

func ReadBodyWithStreaming(zr network.Reader, contentLength, maxBodySize int, dst []byte) (b []byte, err error) {
	if contentLength == -1 {
		// handled in requestStream.Read()
		return b, errChunkedStream
	}
	dst = dst[:0]

	if maxBodySize <= 0 {
		maxBodySize = maxContentLengthInStream
	}
	readN := maxBodySize
	if readN > contentLength {
		readN = contentLength
	}
	if readN > maxContentLengthInStream {
		readN = maxContentLengthInStream
	}

	if contentLength >= 0 && maxBodySize >= contentLength {
		b, err = appendBodyFixedSize(zr, dst, readN)
	} else {
		b, err = readBodyIdentity(zr, readN, dst)
	}

	if err != nil {
		return b, err
	}
	if contentLength > maxBodySize {
		return b, errBodyTooLarge
	}
	return b, nil
}

func AcquireBodyStream(b *bytebufferpool.ByteBuffer, r network.Reader, t *protocol.Trailer, contentLength int) io.Reader {
	rs := bodyStreamPool.Get().(*bodyStream)
	rs.prefetchedBytes = bytes.NewReader(b.B)
	rs.reader = r
	rs.contentLength = contentLength
	rs.trailer = t
	rs.chunkEOF = false

	return rs
}

func (rs *bodyStream) Read(p []byte) (int, error) {
	defer func() {
		if rs.reader != nil {
			rs.reader.Release() //nolint:errcheck
		}
	}()
	if rs.contentLength == -1 {
		if rs.chunkEOF {
			return 0, io.EOF
		}

		if rs.chunkLeft == 0 {
			chunkSize, err := utils.ParseChunkSize(rs.reader)
			if err != nil {
				return 0, err
			}
			if chunkSize == 0 {
				err = ReadTrailer(rs.trailer, rs.reader)
				if err == nil {
					rs.chunkEOF = true
					err = io.EOF
				}
				return 0, err
			}

			rs.chunkLeft = chunkSize
		}
		bytesToRead := len(p)

		if bytesToRead > rs.chunkLeft {
			bytesToRead = rs.chunkLeft
		}

		src, err := rs.reader.Peek(bytesToRead)
		copied := copy(p, src)
		rs.reader.Skip(copied) // nolint: errcheck
		rs.chunkLeft -= copied

		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return copied, err
		}

		if rs.chunkLeft == 0 {
			err = utils.SkipCRLF(rs.reader)
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
		}

		return copied, err
	}
	if rs.offset == rs.contentLength {
		return 0, io.EOF
	}
	var n int
	var err error
	// read from the pre-read buffer
	if int(rs.prefetchedBytes.Size()) > rs.offset {
		n, err = rs.prefetchedBytes.Read(p)
		rs.offset += n
		if rs.offset == rs.contentLength {
			return n, io.EOF
		}
		if err != nil || len(p) == n {
			return n, err
		}
	}

	// read from the wire
	m := len(p) - n
	if rs.contentLength >= 0 {
		remain := rs.contentLength - rs.offset
		if m > remain {
			m = remain
		}
	}
	if m <= 0 {
		return n, nil
	}

	if conn, ok := rs.reader.(io.Reader); ok {
		// Never read more than the remaining body length. Otherwise the read
		// pointer of the connection would move into the next request and
		// rs.offset would no longer describe the body position that skipRest
		// relies on. The Peek branch below honors the same bound via m.
		m, err = conn.Read(p[n : n+m])
	} else {
		var tmp []byte
		tmp, err = rs.reader.Peek(m)
		m = copy(p[n:], tmp)
		rs.reader.Skip(m) // nolint: errcheck
	}
	rs.offset += m
	n += m

	if err != nil {
		// the data on stream may be incomplete
		if err == io.EOF {
			if rs.offset != rs.contentLength && rs.contentLength != -2 {
				err = io.ErrUnexpectedEOF
			}
			// ensure that skipRest works fine
			rs.offset = rs.contentLength
		}
		return n, err
	}
	if rs.offset == rs.contentLength {
		err = io.EOF
	}
	return n, err
}

func (rs *bodyStream) skipRest(maxDrainSize int) error {
	// The body length doesn't exceed the maxContentLengthInStream or
	// the bodyStream has been skip rest
	if rs.prefetchedBytes == nil {
		return nil
	}

	// the request is chunked encoding
	if rs.contentLength == -1 {
		return rs.skipRestChunked(maxDrainSize)
	}

	needSkipLen, known := rs.drainSize()
	if !known || needSkipLen <= 0 {
		return nil
	}
	// The length which still has to be discarded from the connection is known
	// in advance. If it already exceeds the limit there is no point in reading
	// anything from the connection.
	if maxDrainSize > 0 && needSkipLen > maxDrainSize {
		return newBodyStreamDrainError(0, maxDrainSize)
	}

	// must skip size
	for {
		skip := rs.reader.Len()
		if skip == 0 {
			_, err := rs.reader.Peek(1)
			if err != nil {
				return err
			}
			skip = rs.reader.Len()
		}
		if skip > needSkipLen {
			skip = needSkipLen
		}
		err := rs.reader.Skip(skip)
		if err != nil {
			return err
		}
		// After Skip, the buffer needs to be released to prevent OOM if there are too much data on conn.
		err = rs.reader.Release()
		if err != nil {
			return err
		}
		needSkipLen -= skip
		if needSkipLen <= 0 {
			return nil
		}
	}
}

// skipRestChunked discards all remaining chunks. Only the chunk data bytes
// count towards maxDrainSize; chunk size lines, CRLFs and the trailer are
// protocol framing and are not part of the request body.
func (rs *bodyStream) skipRestChunked(maxDrainSize int) error {
	if rs.chunkEOF {
		return nil
	}

	strCRLFLen := len(bytestr.StrCRLF)
	discarded := 0

	skipData := func(n int) error {
		if n <= 0 {
			return nil
		}
		// Check before skipping so that a chunk which does not fit into the
		// remaining budget is not touched at all.
		if maxDrainSize > 0 && discarded+n > maxDrainSize {
			return newBodyStreamDrainError(discarded, maxDrainSize)
		}
		if err := rs.reader.Skip(n); err != nil {
			return err
		}
		discarded += n
		// After Skip, the buffer needs to be released to prevent OOM if there are too much data on conn.
		return rs.reader.Release()
	}

	// The handler may have stopped in the middle of a chunk.
	if rs.chunkLeft > 0 {
		if err := skipData(rs.chunkLeft); err != nil {
			return err
		}
		rs.chunkLeft = 0
		if err := utils.SkipCRLF(rs.reader); err != nil {
			return err
		}
	}

	for {
		chunkSize, err := utils.ParseChunkSize(rs.reader)
		if err != nil {
			return err
		}

		if chunkSize == 0 {
			rs.chunkEOF = true
			return SkipTrailer(rs.reader)
		}

		if err = skipData(chunkSize); err != nil {
			return err
		}

		crlf, err := rs.reader.Peek(strCRLFLen)
		if err != nil {
			return err
		}

		if !bytes.Equal(crlf, bytestr.StrCRLF) {
			return errBrokenChunk
		}

		err = rs.reader.Skip(strCRLFLen)
		if err != nil {
			return err
		}
		// After Skip, the buffer needs to be released to prevent OOM if there are too much data on conn.
		err = rs.reader.Release()
		if err != nil {
			return err
		}
	}
}

// drainSize returns the number of body bytes skipRest still has to discard
// from the underlying connection, and whether that size is known in advance.
//
// rs.offset counts the body bytes consumed by Read, from the prefetched buffer
// as well as from the connection. The prefetched bytes never have to be
// discarded from the connection, so the number of bytes still on the
// connection is contentLength minus the larger of offset and the prefetch
// size, clamped at zero. For chunked bodies (contentLength == -1) the
// remaining size is not known until the chunks are parsed.
func (rs *bodyStream) drainSize() (int, bool) {
	if rs.contentLength < 0 {
		return 0, false
	}
	pSize := 0
	if rs.prefetchedBytes != nil {
		pSize = int(rs.prefetchedBytes.Size())
	}
	consumed := rs.offset
	if consumed < pSize {
		consumed = pSize
	}
	if consumed >= rs.contentLength {
		return 0, true
	}
	return rs.contentLength - consumed, true
}

// BodyStreamDrainSize reports how many body bytes ReleaseBodyStream would
// still have to discard from the underlying connection, and whether that
// number is known in advance. It is known for fixed-length bodies only.
//
// It is meant for servers which want to decide, before writing the response
// headers, whether the connection can be reused.
func BodyStreamDrainSize(requestReader io.Reader) (n int, known bool) {
	if rs, ok := requestReader.(*bodyStream); ok {
		return rs.drainSize()
	}
	return 0, false
}

func newBodyStreamDrainError(discarded, maxDrainSize int) error {
	return errs.NewPublicf("request body drain exceeds the limit: discarded=%d bytes, limit=%d bytes: %w",
		discarded, maxDrainSize, errs.ErrBodyStreamDrainExceeded)
}

// ReleaseBodyStream releases the body stream.
// Error of skipRest may be returned if there is one.
//
// The optional maxDrainSize limits how many body bytes skipRest may discard
// from the connection; a value <= 0 means no limit. If the limit is exceeded
// an error wrapping errs.ErrBodyStreamDrainExceeded is returned, the stream is
// still reset and put back to the pool, and the caller must close the
// connection since the read position is no longer at a request boundary.
//
// NOTE: Be careful to use this method unless you know what it's for.
func ReleaseBodyStream(requestReader io.Reader, maxDrainSize ...int) (err error) {
	if rs, ok := requestReader.(*bodyStream); ok {
		limit := 0
		if len(maxDrainSize) > 0 {
			limit = maxDrainSize[0]
		}
		err = rs.skipRest(limit)
		rs.reset()
		bodyStreamPool.Put(rs)
	}
	return
}

func (rs *bodyStream) reset() {
	rs.prefetchedBytes = nil
	rs.offset = 0
	rs.reader = nil
	rs.trailer = nil
	rs.chunkEOF = false
	rs.chunkLeft = 0
	rs.contentLength = 0
}
