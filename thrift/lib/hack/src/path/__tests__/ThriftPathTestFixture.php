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

module thrift.path;

/**
 * The types of C++ `PathTest`, and ones for the traversal, differ and
 * replace tests:
 *
 *   struct UserProfile { 1: string name; 2: list<i32> scores;
 *                        3: set<i32> tags; 4: optional any metadata; }
 *   struct MyStruct { 1: map<string, UserProfile> users;
 *                     2: map<i32, string> counts; }
 *   struct Root { 1: Inner1 a; }  struct Inner1 { 1: Inner2 b; }
 *   struct Inner2 { 1: i32 c; }
 *   struct boolRecord { 1: i32 value; }  (bool.example/thrift/test/boolRecord)
 *   IntList, IntSet, IntMap: opaque aliases of list<i32>, set<i32>,
 *                            map<i32, string>
 *   Id: opaque alias of i64
 *   union Choice { 1: i32 number; 2: string text; }  (traversal, differ)
 *   struct Point { 1: i32 x; 2: i32 y; }            (differ tests)
 *   struct Record { 1: string name; 2: list<i32> scores; 3: set<string> tags;
 *                   4: map<string, Point> points; 5: optional i32 rank;
 *                   6: Choice choice; 7: double ratio; }  (differ tests)
 *   union Wrapper { 1: list<i32> numbers; 2: string text; }  (replace tests)
 */
<<Oncalls('thrift')>>
final class ThriftPathTestFixture {
  const string USER_PROFILE = 'meta.com/thrift/test/UserProfile';
  const string MY_STRUCT = 'meta.com/thrift/test/MyStruct';
  const string ROOT = 'meta.com/thrift/test/Root';
  const string INNER1 = 'meta.com/thrift/test/Inner1';
  const string INNER2 = 'meta.com/thrift/test/Inner2';
  const string BOOL_PREFIX = 'bool.example/thrift/test/boolRecord';
  const string LIST_ALIAS = 'meta.com/thrift/test/IntList';
  const string SET_ALIAS = 'meta.com/thrift/test/IntSet';
  const string MAP_ALIAS = 'meta.com/thrift/test/IntMap';
  const string ID = 'meta.com/thrift/test/Id';
  const string CHOICE = 'meta.com/thrift/test/Choice';
  const string POINT = 'meta.com/thrift/test/Point';
  const string RECORD = 'meta.com/thrift/test/Record';
  const string WRAPPER = 'meta.com/thrift/test/Wrapper';

  public static function typeSystem(): ThriftSerializedTypeSystem {
    $field = (
      int $id,
      string $name,
      facebook\thrift\type_system\TypeId $type,
    ) ==> ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
      type_id=$type,
    );
    return (new ThriftTypeSystemBuilder())
      ->addType(
        self::USER_PROFILE,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'name', ThriftTypeIds::string()),
          $field(2, 'scores', ThriftTypeIds::list(ThriftTypeIds::i32())),
          $field(3, 'tags', ThriftTypeIds::set(ThriftTypeIds::i32())),
          ThriftTypeDefinitionHelper::field(
            id=4,
            name='metadata',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::any(),
          ),
        ]),
      )
      ->addType(
        self::MY_STRUCT,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(
            1,
            'users',
            ThriftTypeIds::map(
              ThriftTypeIds::string(),
              ThriftTypeIds::uri(self::USER_PROFILE),
            ),
          ),
          $field(
            2,
            'counts',
            ThriftTypeIds::map(ThriftTypeIds::i32(), ThriftTypeIds::string()),
          ),
        ]),
      )
      ->addType(
        self::ROOT,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'a', ThriftTypeIds::uri(self::INNER1)),
        ]),
      )
      ->addType(
        self::INNER1,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'b', ThriftTypeIds::uri(self::INNER2)),
        ]),
      )
      ->addType(
        self::INNER2,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'c', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        self::BOOL_PREFIX,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'value', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        self::LIST_ALIAS,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::list(ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        self::SET_ALIAS,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::set(ThriftTypeIds::i32()),
        ),
      )
      ->addType(
        self::ID,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i64()),
      )
      ->addType(
        self::MAP_ALIAS,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::map(ThriftTypeIds::i32(), ThriftTypeIds::string()),
        ),
      )
      ->addType(
        self::CHOICE,
        ThriftTypeDefinitionHelper::union(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='number',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::i32(),
          ),
          ThriftTypeDefinitionHelper::field(
            id=2,
            name='text',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::string(),
          ),
        ]),
      )
      ->addType(
        self::POINT,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'x', ThriftTypeIds::i32()),
          $field(2, 'y', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        self::RECORD,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'name', ThriftTypeIds::string()),
          $field(2, 'scores', ThriftTypeIds::list(ThriftTypeIds::i32())),
          $field(3, 'tags', ThriftTypeIds::set(ThriftTypeIds::string())),
          $field(
            4,
            'points',
            ThriftTypeIds::map(
              ThriftTypeIds::string(),
              ThriftTypeIds::uri(self::POINT),
            ),
          ),
          ThriftTypeDefinitionHelper::field(
            id=5,
            name='rank',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::i32(),
          ),
          $field(6, 'choice', ThriftTypeIds::uri(self::CHOICE)),
          $field(7, 'ratio', ThriftTypeIds::double()),
        ]),
      )
      ->addType(
        self::WRAPPER,
        ThriftTypeDefinitionHelper::union(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='numbers',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::list(ThriftTypeIds::i32()),
          ),
          ThriftTypeDefinitionHelper::field(
            id=2,
            name='text',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::string(),
          ),
        ]),
      )
      ->build();
  }

  public static function type(string $uri): ThriftUserDefinedTypeRef {
    return self::typeSystem()->userDefined($uri);
  }

  public static function myStruct(): ThriftPathBuilder {
    return ThriftPathBuilder::forType(self::type(self::MY_STRUCT));
  }
}
