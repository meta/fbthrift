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

module thrift.type_system;

/**
 * A small type system shared by the type system tests:
 *
 *   struct Point { 1: i32 x; 2: optional string label; 3: terse list<string>
 *                  tags; 4: optional Point next; 5: Color color; }
 *   union Shape { 1: optional Point point; 2: optional double radius; }
 *   enum Color { RED = 1, GREEN = 2 }
 *   UserId: opaque alias of i32
 */
<<Oncalls('thrift')>>
final class ThriftTypeSystemTestFixture {
  const string POINT = 'meta.com/thrift/test/Point';
  const string SHAPE = 'meta.com/thrift/test/Shape';
  const string COLOR = 'meta.com/thrift/test/Color';
  const string USER_ID = 'meta.com/thrift/test/UserId';

  public static function typeSystem(): ThriftSerializedTypeSystem {
    return self::builder()->build();
  }

  public static function serialized(
  ): facebook\thrift\type_system\SerializableTypeSystem {
    return self::builder()->toSerializable();
  }

  /**
   * `$definitions` by URI, without source info.
   */
  public static function serializableOf(
    dict<string, facebook\thrift\type_system\SerializableTypeDefinition>
      $definitions,
  ): facebook\thrift\type_system\SerializableTypeSystem {
    return facebook\thrift\type_system\SerializableTypeSystem::fromShape(shape(
      'types' => Dict\map(
        $definitions,
        $definition ==>
          facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
            shape('definition' => $definition),
          ),
      ),
    ));
  }

  private static function builder(): ThriftTypeSystemBuilder {
    $unqualified = facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED;
    $optional = facebook\thrift\type_system\PresenceQualifier::OPTIONAL;
    return (new ThriftTypeSystemBuilder())
      ->addType(self::POINT, ThriftTypeDefinitionHelper::struct(vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='x',
          presence=$unqualified,
          type_id=ThriftTypeIds::i32(),
        ),
        ThriftTypeDefinitionHelper::field(
          id=2,
          name='label',
          presence=$optional,
          type_id=ThriftTypeIds::string(),
        ),
        ThriftTypeDefinitionHelper::field(
          id=3,
          name='tags',
          presence=facebook\thrift\type_system\PresenceQualifier::TERSE,
          type_id=ThriftTypeIds::list(ThriftTypeIds::string()),
        ),
        ThriftTypeDefinitionHelper::field(
          id=4,
          name='next',
          presence=$optional,
          type_id=ThriftTypeIds::uri(self::POINT),
        ),
        ThriftTypeDefinitionHelper::field(
          id=5,
          name='color',
          presence=$unqualified,
          type_id=ThriftTypeIds::uri(self::COLOR),
        ),
      ]))
      ->addType(self::SHAPE, ThriftTypeDefinitionHelper::union(vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='point',
          presence=$optional,
          type_id=ThriftTypeIds::uri(self::POINT),
        ),
        ThriftTypeDefinitionHelper::field(
          id=2,
          name='radius',
          presence=$optional,
          type_id=ThriftTypeIds::double(),
        ),
      ]))
      ->addType(
        self::COLOR,
        ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('RED', 1),
          ThriftTypeDefinitionHelper::enumValue('GREEN', 2),
        ]),
      )
      ->addType(
        self::USER_ID,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i32()),
      );
  }
}
