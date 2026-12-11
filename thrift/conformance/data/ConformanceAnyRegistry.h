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

#include <thrift/conformance/cpp2/AnyRegistry.h>

namespace apache::thrift::conformance::data {

// The registry for every type the conformance suite generators store in an
// Any, with a serializer for each protocol the suites use. It is filled by
// explicit registration rather than by codegen, so it does not depend on the
// generated registry. The generators store through it, so a type that is
// missing here fails suite generation; the C++ conformance server and the
// harness load the suites' Anys through it.
const AnyRegistry& conformanceAnyRegistry();

} // namespace apache::thrift::conformance::data
