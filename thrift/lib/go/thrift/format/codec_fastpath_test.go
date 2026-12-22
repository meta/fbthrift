// Copyright (c) Meta Platforms, Inc. and affiliates.

package format

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	"github.com/stretchr/testify/require"
)

type opaqueBuffer struct{ *bytes.Buffer }

type stringCodec struct {
	name    string
	encoder func(io.Writer) types.Encoder
	decoder func(types.ReadSizer) types.Decoder
	prefix  func(int32) []byte
}

func stringCodecs() []stringCodec {
	return []stringCodec{
		{"Binary", NewBinaryEncoder, NewBinaryDecoder, func(n int32) []byte {
			return binary.BigEndian.AppendUint32(nil, uint32(n))
		}},
		{"CompactV1", func(w io.Writer) types.Encoder {
			return &compactEncoder{writer: w, version: COMPACT_VERSION}
		}, func(r types.ReadSizer) types.Decoder {
			return &compactDecoder{reader: r, version: COMPACT_VERSION}
		}, func(n int32) []byte { return binary.AppendUvarint(nil, uint64(uint32(n))) }},
		{"CompactV2", NewCompactEncoder, NewCompactDecoder, func(n int32) []byte {
			return binary.AppendUvarint(nil, uint64(uint32(n)))
		}},
	}
}

func TestStringCodecWireAndOwnership(t *testing.T) {
	for _, codec := range stringCodecs() {
		t.Run(codec.name, func(t *testing.T) {
			for _, size := range []int{0, 1, 16, 63, 64, 65, 127, 128, 1024, 65536} {
				t.Run(fmt.Sprint(size), func(t *testing.T) {
					value := strings.Repeat("\x00\xffx", (size+2)/3)[:size]
					var out bytes.Buffer
					require.NoError(t, codec.encoder(&out).WriteString(value))
					expected := append(codec.prefix(int32(size)), value...)
					require.Equal(t, expected, out.Bytes())
					wire := append(bytes.Clone(out.Bytes()), 0x5a)
					input := bytes.NewBuffer(wire)
					decoded, err := codec.decoder(input).ReadString()
					require.NoError(t, err)
					require.Equal(t, value, decoded)
					require.Equal(t, []byte{0x5a}, input.Bytes())
					clear(wire)
					input.Reset()
					_, err = input.WriteString(strings.Repeat("z", size+32))
					require.NoError(t, err)
					require.Equal(t, value, decoded)
				})
			}
		})
	}
}

func compareStringReaders(t testing.TB, codec stringCodec, wire []byte) {
	t.Helper()
	fast := bytes.NewBuffer(bytes.Clone(wire))
	slow := &opaqueBuffer{bytes.NewBuffer(bytes.Clone(wire))}
	a, b := codec.decoder(fast), codec.decoder(slow)
	for range 3 {
		av, ae := a.ReadString()
		bv, be := b.ReadString()
		require.Equal(t, bv, av)
		require.Equal(t, fmt.Sprintf("%T:%v", be, be), fmt.Sprintf("%T:%v", ae, ae))
		require.Equal(t, slow.Bytes(), fast.Bytes())
	}
	av, ae := a.ReadI64()
	bv, be := b.ReadI64()
	require.Equal(t, bv, av)
	require.Equal(t, fmt.Sprintf("%T:%v", be, be), fmt.Sprintf("%T:%v", ae, ae))
	require.Equal(t, slow.Bytes(), fast.Bytes())
}

func TestStringCodecMalformedAndScratch(t *testing.T) {
	for _, codec := range stringCodecs() {
		t.Run(codec.name, func(t *testing.T) {
			for _, length := range []int32{-1, -2147483648, 0, 1, 64, 65, 128, 2147483647} {
				for _, actual := range []int{0, 1, 63, 64, 65, 127, 128} {
					wire := append(codec.prefix(length), bytes.Repeat([]byte{0xab}, actual)...)
					compareStringReaders(t, codec, wire)
				}
			}
			for _, size := range []int{0, 16, 64, 65, 128} {
				wire := append(codec.prefix(int32(size)), bytes.Repeat([]byte{0xa5}, size)...)
				wire = append(wire, codec.prefix(3)...)
				wire = append(wire, 0x7f)
				compareStringReaders(t, codec, wire)
			}
			for _, wire := range [][]byte{nil, {0x80}, bytes.Repeat([]byte{0xff}, 11), {0x80, 0x80, 0x80, 0x80, 0x80, 1}} {
				compareStringReaders(t, codec, wire)
			}
		})
	}
}

var stringIOError = errors.New("injected string I/O failure")

type stringWriteRecorder struct {
	calls  [][]byte
	failAt int
	short  bool
}

func (w *stringWriteRecorder) Write(p []byte) (int, error) {
	w.calls = append(w.calls, bytes.Clone(p))
	if len(w.calls) == w.failAt {
		if w.short {
			return max(0, len(p)-1), nil
		}
		return 0, stringIOError
	}
	return len(p), nil
}

func (*stringWriteRecorder) WriteString(string) (int, error) {
	panic("custom StringWriter must not replace Writer dispatch")
}

func TestStringCodecWriterFallback(t *testing.T) {
	for _, codec := range stringCodecs() {
		for _, value := range []string{"", "hello", strings.Repeat("x", 128)} {
			for _, failAt := range []int{0, 1, 2} {
				for _, short := range []bool{false, true} {
					w := &stringWriteRecorder{failAt: failAt, short: short}
					err := codec.encoder(w).WriteString(value)
					if failAt != 0 && !short {
						require.ErrorContains(t, err, stringIOError.Error())
					} else {
						require.NoError(t, err)
					}
					require.Equal(t, codec.prefix(int32(len(value))), w.calls[0])
					if failAt == 1 && !short {
						require.Len(t, w.calls, 1)
					} else {
						require.Len(t, w.calls, 2)
						require.Equal(t, value, string(w.calls[1]))
					}
				}
			}
		}
	}
}

type failingStringReader struct {
	buffer    *bytes.Buffer
	remaining int
	failure   error
}

func (r *failingStringReader) Len() int { return 1000 }
func (r *failingStringReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, r.failure
	}
	n, err := r.buffer.Read(p[:min(len(p), r.remaining)])
	r.remaining -= n
	return n, err
}

func TestStringCodecPartialReader(t *testing.T) {
	for _, codec := range stringCodecs() {
		for _, failure := range []error{io.EOF, stringIOError} {
			for _, size := range []int{16, 65, 128} {
				prefix := codec.prefix(int32(size))
				r := &failingStringReader{
					buffer:    bytes.NewBuffer(append(prefix, bytes.Repeat([]byte{'x'}, size)...)),
					remaining: len(prefix) + 3,
					failure:   failure,
				}
				got, err := codec.decoder(r).ReadString()
				require.Error(t, err)
				require.Len(t, got, size)
				require.Equal(t, "xxx", got[:3])
			}
		}
	}
}

func TestCompactTypeLookupDomain(t *testing.T) {
	want := map[types.Type]byte{
		types.STOP: 0, types.BOOL: 1, types.BYTE: 3, types.I16: 4, types.I32: 5,
		types.I64: 6, types.DOUBLE: 7, types.STRING: 8, types.LIST: 9,
		types.SET: 10, types.MAP: 11, types.STRUCT: 12, types.FLOAT: 13,
	}
	var out bytes.Buffer
	p := &compactEncoder{writer: &out, version: COMPACT_VERSION_BE}
	for k := range 256 {
		kt := types.Type(k)
		require.Equal(t, want[kt], byte(typeToCompactType[kt]))
		for _, size := range []int{0, 1, 14, 15, 127, 128, -1} {
			out.Reset()
			require.NoError(t, p.WriteListBegin(kt, size))
			expected := []byte{byte(size<<4) | want[kt]}
			if size > 14 {
				expected = binary.AppendUvarint([]byte{0xf0 | want[kt]}, uint64(uint32(size)))
			}
			require.Equal(t, expected, out.Bytes())
		}
		for v := range 256 {
			out.Reset()
			require.NoError(t, p.WriteMapBegin(kt, types.Type(v), 1))
			require.Equal(t, []byte{1, want[kt]<<4 | want[types.Type(v)]}, out.Bytes())
		}
	}
}

func FuzzStringCodecReaders(f *testing.F) {
	for _, seed := range [][]byte{nil, {0}, {0x80}, bytes.Repeat([]byte{0xff}, 11)} {
		f.Add(seed)
	}
	for _, codec := range stringCodecs() {
		for _, size := range []int{16, 64, 65, 128} {
			f.Add(append(codec.prefix(int32(size)), bytes.Repeat([]byte{0xab}, size)...))
		}
	}
	f.Fuzz(func(t *testing.T, wire []byte) {
		if len(wire) > 65536 {
			t.Skip()
		}
		for _, codec := range stringCodecs() {
			compareStringReaders(t, codec, wire)
		}
	})
}
