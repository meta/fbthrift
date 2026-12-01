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

include "thrift/annotation/thrift.thrift"
include "thrift/conformance/if/rpc.thrift"

package "facebook.com/thrift/conformance/rpcclient"

namespace cpp2 apache.thrift.conformance

// Declared only by the newer server below, so a client generated from
// rpc.thrift does not know it.
exception NewerServerException {
  @thrift.ExceptionMessage
  1: string msg;
}

// Methods of RPCConformanceService as a newer server defines them: each now
// declares NewerServerException. The client harness serves these in place of
// RPCConformanceService's own for RequestResponseUnknownDeclaredException.
service NewerRPCConformanceService {
  void requestResponseDeclaredException(1: rpc.Request req) throws (
    1: rpc.UserException e,
    2: NewerServerException newer,
  );
  rpc.Response requestResponseBasic(1: rpc.Request req) throws (
    1: NewerServerException newer,
  );
}
