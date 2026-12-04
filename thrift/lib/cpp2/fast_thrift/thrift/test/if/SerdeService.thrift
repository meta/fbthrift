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

package "facebook.com/thrift/fast_thrift/serde"
namespace cpp2 apache.thrift.fast_thrift.thrift.test.serde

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

exception Missing {
  1: string message;
}

exception Denied {
  1: string reason;
}

@cpp.FastServer
service SerdeService {
  void ping();
  void check(1: i32 id) throws (5: Missing missing);
  i64 add(1: i64 a, 2: i64 b);
  i64 subtract(1: i64 a, 2: i64 b);
  string echo(1: string value);
  LargePayload large(1: LargePayload value);
  string lookup(1: i32 id) throws (3: Missing missing);
  string secureLookup(1: i32 id) throws (2: Missing missing, 7: Denied denied);
}

@cpp.FastServer
service NoUnarySerdeService {
  stream<i32> streamValues();
}
