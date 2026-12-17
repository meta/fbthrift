/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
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

package format

import (
	"bytes"
	"testing"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	"github.com/stretchr/testify/require"
)

func TestCompactSkipTruncatedContainers(t *testing.T) {
	for name, tc := range map[string]struct {
		typ  types.Type
		data []byte
	}{
		"struct header": {types.STRUCT, nil},
		"map value":     {types.MAP, []byte{0x01, 0x58, 0x00, 0x64}},
	} {
		t.Run(name, func(t *testing.T) {
			err := NewCompactDecoder(bytes.NewReader(tc.data)).Skip(tc.typ)
			require.Error(t, err)
		})
	}
}
