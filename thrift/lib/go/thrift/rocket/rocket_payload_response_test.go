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

package rocket

import (
	"errors"
	"testing"

	"github.com/facebook/fbthrift/thrift/lib/go/thrift/types"
	"github.com/facebook/fbthrift/thrift/lib/thrift/rpcmetadata"
	"github.com/stretchr/testify/require"
)

func TestResolveDecodeError(t *testing.T) {
	declared := &rpcmetadata.PayloadExceptionMetadata{
		DeclaredException: &rpcmetadata.PayloadDeclaredExceptionMetadata{},
	}
	withException := func(exception *rpcmetadata.PayloadExceptionMetadataBase) *responsePayload {
		return &responsePayload{metadata: &rpcmetadata.ResponseRpcMetadata{
			PayloadMetadata: &rpcmetadata.PayloadMetadata{ExceptionMetadata: exception},
		}}
	}
	markedReply := withException(&rpcmetadata.PayloadExceptionMetadataBase{
		NameUTF8: new("ValidationError"),
		WhatUTF8: new("validation failed"),
		Metadata: declared,
	})

	t.Run("recognized exception is preserved", func(t *testing.T) {
		known := errors.New("recognized exception from the result decoder")
		require.ErrorIs(t, markedReply.ResolveDecodeError(known), known)
	})
	t.Run("decode error is preserved", func(t *testing.T) {
		malformed := errors.New("malformed response body")
		require.ErrorIs(t, markedReply.ResolveDecodeError(malformed), malformed)
	})
	t.Run("unrecognized exception retains remote details", func(t *testing.T) {
		err := markedReply.ResolveDecodeError(nil)
		appErr, ok := errors.AsType[*types.ApplicationException](err)
		require.True(t, ok)
		require.Equal(t, int32(types.MISSING_RESULT), appErr.TypeID())
		require.EqualError(t, appErr, `thrift: unknown declared exception "ValidationError": "validation failed"`)
	})
	t.Run("declared marker alone is sufficient", func(t *testing.T) {
		resp := withException(&rpcmetadata.PayloadExceptionMetadataBase{Metadata: declared})
		appErr, ok := errors.AsType[*types.ApplicationException](resp.ResolveDecodeError(nil))
		require.True(t, ok)
		require.Equal(t, int32(types.MISSING_RESULT), appErr.TypeID())
		require.EqualError(t, appErr, "thrift: unknown declared exception")
	})
	t.Run("ordinary reply including empty void success is unchanged", func(t *testing.T) {
		resp := &responsePayload{metadata: &rpcmetadata.ResponseRpcMetadata{
			PayloadMetadata: &rpcmetadata.PayloadMetadata{
				ResponseMetadata: &rpcmetadata.PayloadResponseMetadata{},
			},
		}}
		require.NoError(t, resp.ResolveDecodeError(nil))
	})
}
