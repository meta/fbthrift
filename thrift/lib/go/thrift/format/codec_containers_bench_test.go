// Copyright (c) Meta Platforms, Inc. and affiliates.

package format

import (
	"fmt"
	"strings"
	"testing"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	mytest "github.com/facebook/fbthrift/thrift/test/go/if/my_test_struct"
	"github.com/stretchr/testify/require"
)

func BenchmarkCodecContainers(b *testing.B) {
	for _, count := range []int{0, 8, 64} {
		for _, size := range []int{16, 1024} {
			values := make([]string, count)
			mapping := make(map[string]string, count)
			for i := range count {
				values[i] = fmt.Sprintf("%04d", i) + strings.Repeat("x", size-4)
				mapping[values[i]] = values[i]
			}
			value := mytest.NewMyTestStruct().SetStringList(values).SetStringSet(values).SetStringMap(mapping)
			for _, codec := range []struct {
				name   string
				encode func(types.WritableStruct) ([]byte, error)
				decode func([]byte, types.ReadableStruct) error
			}{{"Binary", EncodeBinary, DecodeBinary}, {"Compact", EncodeCompact, DecodeCompact}} {
				wire, err := codec.encode(value)
				require.NoError(b, err)
				var check mytest.MyTestStruct
				require.NoError(b, codec.decode(wire, &check))
				require.Equal(b, *value, check)
				b.Run(fmt.Sprintf("%s/Encode/count%d/size%d", codec.name, count, size), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						if _, err := codec.encode(value); err != nil {
							b.Fatal(err)
						}
					}
				})
				b.Run(fmt.Sprintf("%s/Decode/count%d/size%d", codec.name, count, size), func(b *testing.B) {
					b.ReportAllocs()
					for b.Loop() {
						var got mytest.MyTestStruct
						if err := codec.decode(wire, &got); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		}
	}
}
