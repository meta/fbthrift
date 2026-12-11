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

package types

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// sizedDecoder stands in for a format that always reports container sizes.
type sizedDecoder struct {
	Decoder
}

type alwaysMorePeeker struct {
	Decoder
}

func (alwaysMorePeeker) PeekList() (bool, error) { return true, nil }
func (alwaysMorePeeker) PeekSet() (bool, error)  { return true, nil }
func (alwaysMorePeeker) PeekMap() (bool, error)  { return true, nil }

func TestHasMoreElementsRequiresPeeker(t *testing.T) {
	_, err := HasMoreElements(sizedDecoder{}, LIST)
	require.Error(t, err)
}

func TestHasMoreElementsRejectsNonContainer(t *testing.T) {
	_, err := HasMoreElements(alwaysMorePeeker{}, I32)
	require.Error(t, err)
}

func TestHasMoreElementsDispatches(t *testing.T) {
	for _, containerType := range []Type{LIST, SET, MAP} {
		more, err := HasMoreElements(alwaysMorePeeker{}, containerType)
		require.NoError(t, err)
		require.True(t, more)
	}
}
