<?hh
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

/**
 * Thrift Path, equivalent to C++ `thrift/lib/cpp2/dynamic/Path.h`: names a
 * value inside a Thrift value with a string that prints and parses as in
 * C++, except for the differences listed under Risks in PLAN.md.
 */
// @oss-disable: <<Oncalls('thrift')>>
new module thrift.path {}
