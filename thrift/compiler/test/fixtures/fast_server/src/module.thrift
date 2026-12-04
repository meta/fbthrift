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

include "thrift/annotation/cpp.thrift"

package "meta.com/thrift/test/fixtures/fast_server"

namespace cpp2 cpp2.test

struct DataItem {
  1: i32 id;
  2: string name;
  3: double value;
}

exception NotFoundException {
  1: i32 id;
  2: string message;
}

exception PermissionDeniedException {
  1: string user;
  2: string reason;
}

struct LargePayload {
  1: i64 field0;
  2: i64 field1;
  3: i64 field2;
  4: i64 field3;
  5: i64 field4;
  6: i64 field5;
  7: i64 field6;
  8: i64 field7;
  9: i64 field8;
  10: i64 field9;
  11: i64 field10;
  12: i64 field11;
  13: i64 field12;
  14: i64 field13;
  15: i64 field14;
  16: i64 field15;
}

@cpp.FastServer
service BasicService {
  // void return, no args
  void ping();
  void check(1: i32 id) throws (5: NotFoundException ex);

  // primitive args + primitive return
  i32 add(1: i32 a, 2: i32 b);

  i32 subtract(1: i32 a, 2: i32 b);
  LargePayload large(1: LargePayload value);

  // complex args + complex return
  DataItem buildItem(1: DataItem template_, 2: i32 id);

  // single declared exception
  DataItem lookup(1: i32 id) throws (1: NotFoundException ex);

  // multiple declared exceptions — exercises cascade with two probes
  DataItem secureLookup(1: i32 id, 2: string user) throws (
    1: NotFoundException notFound,
    2: PermissionDeniedException denied,
  );

  // event-base method — dispatcher must call _run inline, never the CPU pool
  @cpp.ProcessInEbThreadUnsafe
  DataItem ebLookup(1: i32 id);

  // server stream — handler returns a StreamFactory<DataItem>
  stream<DataItem> streamItems(1: i32 count);

  // server stream with initial response — handler returns a
  // ResponseAndStreamFactory<DataItem, DataItem>
  DataItem, stream<DataItem> streamItemsWithResponse(1: i32 count);

  // event-base server stream — dispatcher must run inline on the EventBase and
  // dispatch to async_eb_, never the CPU pool
  @cpp.ProcessInEbThreadUnsafe
  stream<DataItem> ebStreamItems(1: i32 count);

  // oneway — generator must skip this method entirely
  // @lint-ignore THRIFTCHECKS oneway is intentional fixture input
  oneway void fireAndForget(1: string event);
}
