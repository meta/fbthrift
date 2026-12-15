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
	"runtime/debug"
)

// ConnectionEventHandler receives one callback per established server-side
// connection. It mirrors the C++ apache::thrift::ConnectionEventHandler API:
// implementations observe connection metadata (including TLS state) for
// monitoring and troubleshooting. The runtime ships no implementation;
// binaries that need connection telemetry provide their own, the same way C++
// overrides makeLoggingEventRegistry.
//
// Implementations must be non-blocking, must not retain or mutate info, and
// should not panic. A panic is recovered and reported through the server log
// function so a faulty handler can never break connections.
type ConnectionEventHandler interface {
	// Log is invoked exactly once per connection, after the TLS handshake (if
	// any) has completed and before any request is processed. Connections that
	// fail the TLS handshake never reach the handler.
	Log(ctx context.Context, info ConnInfo)
}

// logConnectionEvent invokes handler for one established connection, isolating
// the server from handler failures the way C++ wraps connection-event logging
// in try/catch: a panic is recovered and reported via logFunc.
func logConnectionEvent(logFunc func(format string, args ...any), handler ConnectionEventHandler, ctx context.Context, info ConnInfo) {
	defer func() {
		if recovered := recover(); recovered != nil && logFunc != nil {
			logFunc("thrift: panic in connection event handler: %v: %s", recovered, debug.Stack())
		}
	}()
	handler.Log(ctx, info)
}
