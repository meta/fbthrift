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
 *
 */

// Generated types for ThriftLinkedTypeSystem tests: adapted and wrapped fields,
// a recursive field, and a field whose type's package doesn't compile with
// `type_definitions`. Compiled with `type_definitions`.

include "thrift/annotation/hack.thrift"

package "meta.com/thrift/test/linked_type_system"

namespace hack LinkedTypeSystemFixture

struct Holder {
  @hack.Adapter{name = "\\AdapterTestIntToString"}
  2: i64 adapted;
  @hack.FieldWrapper{name = "\\MyFieldWrapper"}
  3: i64 wrapped;
  4: optional Holder child;
}

struct Foreign {
  1: hack.Name name;
}
