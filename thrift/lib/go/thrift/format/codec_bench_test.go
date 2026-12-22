// Copyright (c) Meta Platforms, Inc. and affiliates.

package format

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	dummyif "github.com/facebook/fbthrift/thrift/test/go/if/dummy"
	"github.com/stretchr/testify/require"
)

func BenchmarkCodecString(b *testing.B) {
	for _, codec := range stringCodecs() {
		if codec.name == "CompactV1" {
			continue
		}
		for _, size := range []int{0, 16, 64, 65, 1024, 65536} {
			value := strings.Repeat("x", size)
			b.Run(fmt.Sprintf("%s/Write/%d", codec.name, size), func(b *testing.B) {
				out := bytes.NewBuffer(make([]byte, 0, size+16))
				p := codec.encoder(out)
				b.ReportAllocs()
				b.SetBytes(int64(size))
				for b.Loop() {
					out.Reset()
					if err := p.WriteString(value); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(fmt.Sprintf("%s/Read/%d", codec.name, size), func(b *testing.B) {
				wire := append(codec.prefix(int32(size)), value...)
				input := bytes.NewBuffer(wire)
				p := codec.decoder(input)
				b.ReportAllocs()
				b.SetBytes(int64(size))
				for b.Loop() {
					*input = *bytes.NewBuffer(wire)
					got, err := p.ReadString()
					if err != nil || len(got) != size {
						b.Fatalf("read: %v, length %d", err, len(got))
					}
				}
			})
		}
	}
}

func BenchmarkCodecSerdes(b *testing.B) {
	for _, size := range []int{16, 65, 1024, 65536} {
		value := dummyif.NewDummyStruct1().SetField1(12).SetField2(true).SetField3(12345).
			SetField4(123456).SetField5(1234567).SetField6(1234.567).SetField7(123456.7).
			SetField8(bytes.Repeat([]byte{0xab}, min(size, 1024))).SetField9(strings.Repeat("x", size))
		for _, codec := range []struct {
			name   string
			encode func(types.WritableStruct) ([]byte, error)
			decode func([]byte, types.ReadableStruct) error
		}{{"Binary", EncodeBinary, DecodeBinary}, {"Compact", EncodeCompact, DecodeCompact}} {
			wire, err := codec.encode(value)
			require.NoError(b, err)
			b.Run(fmt.Sprintf("%s/Encode/%d", codec.name, size), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := codec.encode(value); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run(fmt.Sprintf("%s/Decode/%d", codec.name, size), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					var got dummyif.DummyStruct1
					if err := codec.decode(wire, &got); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func BenchmarkCodecCompactHeaders(b *testing.B) {
	for _, count := range []int{8, 64, 256} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			out := bytes.NewBuffer(make([]byte, 0, count*4))
			p := NewCompactEncoder(out)
			b.ReportAllocs()
			for b.Loop() {
				out.Reset()
				if err := p.WriteStructBegin(""); err != nil {
					b.Fatal(err)
				}
				for i := range count {
					if err := p.WriteFieldBegin("", types.I32, int16(i+1)); err != nil {
						b.Fatal(err)
					}
					if err := p.WriteI32(int32(i)); err != nil {
						b.Fatal(err)
					}
				}
				if err := p.WriteFieldStop(); err != nil {
					b.Fatal(err)
				}
				if err := p.WriteStructEnd(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
