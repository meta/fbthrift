// Copyright (c) Meta Platforms, Inc. and affiliates.

package format

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	"github.com/stretchr/testify/require"
)

func TestStringCodecMessageVersions(t *testing.T) {
	codecs := stringCodecs()
	legacy := codecs[0]
	legacy.name = "BinaryLegacy"
	legacy.encoder = func(w io.Writer) types.Encoder { return &binaryEncoder{writer: w} }
	codecs = append(codecs, legacy)
	for _, codec := range codecs {
		t.Run(codec.name, func(t *testing.T) {
			var direct, fallback bytes.Buffer
			name := strings.Repeat("method", 20)
			value := strings.Repeat("\x00\xff", 100)
			for _, writer := range []io.Writer{&direct, &opaqueBuffer{&fallback}} {
				p := codec.encoder(writer)
				require.NoError(t, p.WriteMessageBegin(name, types.CALL, 127))
				require.NoError(t, p.WriteDouble(1.25))
				require.NoError(t, p.WriteString(value))
				require.NoError(t, p.WriteMessageEnd())
			}
			require.Equal(t, fallback.Bytes(), direct.Bytes())
			p := codec.decoder(&direct)
			gotName, kind, sequence, err := p.ReadMessageBegin()
			require.NoError(t, err)
			require.Equal(t, name, gotName)
			require.Equal(t, types.CALL, kind)
			require.EqualValues(t, 127, sequence)
			gotDouble, err := p.ReadDouble()
			require.NoError(t, err)
			require.Equal(t, 1.25, gotDouble)
			got, err := p.ReadString()
			require.NoError(t, err)
			require.Equal(t, value, got)
			require.NoError(t, p.ReadMessageEnd())
			require.Zero(t, direct.Len())
		})
	}
}
