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

#pragma once

// Runtime includes for generated `@cpp.FastServer` service interfaces and
// adapters. The Messages and ServerPipelineHandlers companion headers carry
// their own runtime includes.

#include <thrift/lib/cpp/Thrift.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftServerAppAdapter.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/adapter/ThriftServerAppAdapterFactory.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/application/RpcMessage.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/server/util/FastHandlerCallback.h>
#include <thrift/lib/cpp2/fast_thrift/thrift/stream/StreamFactory.h>
#include <thrift/lib/cpp2/protocol/BinaryProtocol.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>

// The primary template `apache::thrift::FastServiceHandler<Service>` is
// declared in `<thrift/lib/cpp/Thrift.h>` next to `Client` and `FastClient`.
// Generated code provides a specialization for each @cpp.FastServer-annotated
// service tag type. Users implement a service handler by inheriting from
// FastServiceHandler<MyService> and overriding the per-method async_eb_*
// virtuals.
