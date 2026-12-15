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

package thrift

import (
	"context"
	"crypto/tls"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

type recordingConnectionEventHandler struct {
	calls []ConnInfo
}

func (h *recordingConnectionEventHandler) Log(_ context.Context, info ConnInfo) {
	h.calls = append(h.calls, info)
}

type panickingConnectionEventHandler struct{}

func (panickingConnectionEventHandler) Log(context.Context, ConnInfo) {
	panic("boom")
}

func TestWithConnectionEventHandler(t *testing.T) {
	defaultConfig := newServerConfig()
	require.Nil(t, defaultConfig.connectionEventHandler)

	handler := &recordingConnectionEventHandler{}
	customConfig := newServerConfig(WithConnectionEventHandler(handler))
	require.Equal(t, handler, customConfig.connectionEventHandler)

	// A nil handler is ignored, matching WithServiceInterceptor.
	nilConfig := newServerConfig(WithConnectionEventHandler(nil))
	require.Nil(t, nilConfig.connectionEventHandler)
}

func TestConnContextConnectionEventHandlerPlaintext(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		c1.Close()
		c2.Close()
	})

	handler := &recordingConnectionEventHandler{}
	config := newServerConfig(WithConnectionEventHandler(handler))
	ctx := config.connContext(t.Context(), c1)

	require.Len(t, handler.calls, 1)
	info := handler.calls[0]
	require.Equal(t, "", info.SecurityProtocol)
	require.Nil(t, info.TLS())
	require.NotNil(t, info.RemoteAddr)

	// The returned context still carries the same connection info.
	ctxInfo, ok := connInfoFromContext(ctx)
	require.True(t, ok)
	require.Equal(t, info.RemoteAddr.String(), ctxInfo.RemoteAddr.String())
}

func TestConnContextConnectionEventHandlerTLS(t *testing.T) {
	clientConfig, serverConfig, err := generateSelfSignedCerts()
	require.NoError(t, err)

	c1, c2 := net.Pipe()
	tlsClient := tls.Client(c1, clientConfig)
	tlsServer := tls.Server(c2, serverConfig)
	t.Cleanup(func() {
		tlsClient.Close()
		tlsServer.Close()
	})

	clientErr := make(chan error, 1)
	go func() { clientErr <- tlsClient.Handshake() }()
	require.NoError(t, tlsServer.Handshake())
	require.NoError(t, <-clientErr)

	handler := &recordingConnectionEventHandler{}
	config := newServerConfig(WithConnectionEventHandler(handler))
	config.connContext(t.Context(), tlsServer)

	require.Len(t, handler.calls, 1)
	info := handler.calls[0]
	require.Equal(t, "TLS", info.SecurityProtocol)
	tlsState := info.TLS()
	require.NotNil(t, tlsState)
	require.True(t, tlsState.HandshakeComplete)
	// The server requires a client certificate, so the handler observes it.
	require.Len(t, tlsState.PeerCertificates, 1)
	require.Equal(t, "Test Client", tlsState.PeerCertificates[0].Subject.Organization[0])
}

func TestConnContextConnectionEventHandlerPanicIsolated(t *testing.T) {
	c1, c2 := net.Pipe()
	t.Cleanup(func() {
		c1.Close()
		c2.Close()
	})

	var logged bool
	config := newServerConfig(
		WithConnectionEventHandler(panickingConnectionEventHandler{}),
		WithLog(func(string, ...any) { logged = true }),
	)

	// A panicking handler must not break connection setup.
	ctx := config.connContext(t.Context(), c1)
	require.True(t, logged)
	_, ok := connInfoFromContext(ctx)
	require.True(t, ok)
}
