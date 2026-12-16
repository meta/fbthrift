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

package "meta.com/thrift/transcode/interpreter_round_trip"

namespace cpp2 apache.thrift.transcode.test

enum Color {
  UNKNOWN = 0,
  RED = 1,
  BLUE = 2,
}

struct EnumSample {
  1: Color color;
}

struct Item {
  1: i32 id;
}

struct Containers {
  1: list<i32> nums;
  2: list<string> tags;
  3: list<Item> items;
  4: map<string, i32> scores;
  5: map<Color, Item> itemsByColor;
}

struct BoolContainers {
  1: list<bool> flags;
  2: set<bool> flagSet;
  3: map<bool, i32> countsByFlag;
}

union ListChoice {
  1: list<i32> nums;
  2: list<string> tags;
  3: map<string, i32> scores;
}

struct Wrapped {
  1: list<list<i32>> rows;
  2: map<string, list<string>> groups;
  3: ListChoice choice;
  4: optional list<i32> maybe;
}

struct WithDefault {
  1: i32 count = 42;
}
