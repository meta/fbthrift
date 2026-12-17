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

module thrift.dynamic;

/**
 * Types of `thrift/test/json5/json5_test.thrift`, whose generated classes
 * give the bytes the codec must match:
 *
 *   enum Enum { NEGATIVE_ONE = -1, DEFAULT = 0, ONE = 1, ... }
 *   struct Nested { 1: string nested; }
 *   struct OutOfOrderFields { 3: i32 Three; 1: i32 One; 2: i32 Two; }
 *   union ExampleUnion { 1: i64 intValue; ... 14: map<string, i32> mapValue; }
 *   struct Emptiable { 1: optional i32 optionalValue; 2: terse string terseValue; }
 *   struct Terse { 1: terse bool boolValue; ... 15: terse Emptiable emptiableStruct; }
 *   struct Unqualified { 1: Enum enumValue; 2: Nested structValue; }
 *   struct TerseNonEmptiable { 1: terse Nested value; }
 *   struct Example { ... 28: optional map<double, i32> doubleAsKey;
 *                    29: optional map<float, i32> floatAsKey; }
 */
<<Oncalls('thrift')>>
final class ThriftDynamicJson5TestTypes {
  const string ENUM = 'facebook.com/thrift/json5/Enum';
  const string NESTED = 'facebook.com/thrift/json5/Nested';
  const string OUT_OF_ORDER = 'facebook.com/thrift/json5/OutOfOrderFields';
  const string UNION = 'facebook.com/thrift/json5/ExampleUnion';
  const string EMPTIABLE = 'facebook.com/thrift/json5/Emptiable';
  const string TERSE = 'facebook.com/thrift/json5/Terse';
  const string UNQUALIFIED = 'facebook.com/thrift/json5/Unqualified';
  const string TERSE_NON_EMPTIABLE =
    'facebook.com/thrift/json5/TerseNonEmptiable';
  // Only `Example`'s floating-point-keyed maps.
  const string EXAMPLE = 'facebook.com/thrift/json5/Example';

  public static function typeSystem(): ThriftSerializedTypeSystem {
    $optional = facebook\thrift\type_system\PresenceQualifier::OPTIONAL;
    $terse = facebook\thrift\type_system\PresenceQualifier::TERSE;
    $unqualified = facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED;
    $kinds = vec[
      tuple('bool', ThriftTypeIds::bool()),
      tuple('byte', ThriftTypeIds::byte()),
      tuple('i16', ThriftTypeIds::i16()),
      tuple('i32', ThriftTypeIds::i32()),
      tuple('i64', ThriftTypeIds::i64()),
      tuple('float', ThriftTypeIds::float()),
      tuple('double', ThriftTypeIds::double()),
      tuple('string', ThriftTypeIds::string()),
      tuple('binary', ThriftTypeIds::binary()),
      tuple('enum', ThriftTypeIds::uri(self::ENUM)),
      tuple('list', ThriftTypeIds::list(ThriftTypeIds::i32())),
      tuple('set', ThriftTypeIds::set(ThriftTypeIds::i32())),
      tuple(
        'map',
        ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::i32()),
      ),
      tuple('union', ThriftTypeIds::uri(self::UNION)),
      tuple('emptiableStruct', ThriftTypeIds::uri(self::EMPTIABLE)),
    ];
    $union_ids = dict[
      'int' => tuple(1, ThriftTypeIds::i64()),
      'string' => tuple(2, ThriftTypeIds::string()),
      'nested' => tuple(3, ThriftTypeIds::uri(self::NESTED)),
      'bool' => tuple(4, ThriftTypeIds::bool()),
      'byte' => tuple(5, ThriftTypeIds::byte()),
      'i16' => tuple(6, ThriftTypeIds::i16()),
      'i32' => tuple(7, ThriftTypeIds::i32()),
      'float' => tuple(8, ThriftTypeIds::float()),
      'double' => tuple(9, ThriftTypeIds::double()),
      'binary' => tuple(10, ThriftTypeIds::binary()),
      'enum' => tuple(11, ThriftTypeIds::uri(self::ENUM)),
      'list' => tuple(12, ThriftTypeIds::list(ThriftTypeIds::i32())),
      'set' => tuple(13, ThriftTypeIds::set(ThriftTypeIds::i32())),
      'map' => tuple(
        14,
        ThriftTypeIds::map(ThriftTypeIds::string(), ThriftTypeIds::i32()),
      ),
    ];
    $field = (int $id, string $name, $presence, $type_id) ==>
      ThriftTypeDefinitionHelper::field(
        id=$id,
        name=$name,
        presence=$presence,
        type_id=$type_id,
      );
    return (new ThriftTypeSystemBuilder())
      ->addType(
        self::ENUM,
        ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('NEGATIVE_ONE', -1),
          ThriftTypeDefinitionHelper::enumValue('DEFAULT', 0),
          ThriftTypeDefinitionHelper::enumValue('ONE', 1),
          ThriftTypeDefinitionHelper::enumValue('TWO', 2),
          ThriftTypeDefinitionHelper::enumValue('MANY', 3),
          ThriftTypeDefinitionHelper::enumValue('NaN', 4),
        ]),
      )
      ->addType(
        self::NESTED,
        ThriftTypeDefinitionHelper::struct(
          vec[$field(1, 'nested', $unqualified, ThriftTypeIds::string())],
          is_sealed=true,
        ),
      )
      ->addType(
        self::OUT_OF_ORDER,
        ThriftTypeDefinitionHelper::struct(
          vec[
            $field(3, 'Three', $unqualified, ThriftTypeIds::i32()),
            $field(1, 'One', $unqualified, ThriftTypeIds::i32()),
            $field(2, 'Two', $unqualified, ThriftTypeIds::i32()),
          ],
          is_sealed=true,
        ),
      )
      ->addType(
        self::UNION,
        ThriftTypeDefinitionHelper::union(Vec\map_with_key(
          $union_ids,
          ($name, $id) ==> $field($id[0], $name.'Value', $optional, $id[1]),
        )),
      )
      ->addType(
        self::EMPTIABLE,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'optionalValue', $optional, ThriftTypeIds::i32()),
          $field(2, 'terseValue', $terse, ThriftTypeIds::string()),
        ]),
      )
      ->addType(
        self::TERSE,
        ThriftTypeDefinitionHelper::struct(Vec\map_with_key(
          $kinds,
          ($i, $kind) ==> $field(
            $i + 1,
            $kind[0] === 'emptiableStruct' ? $kind[0] : $kind[0].'Value',
            $terse,
            $kind[1],
          ),
        )),
      )
      ->addType(
        self::UNQUALIFIED,
        ThriftTypeDefinitionHelper::struct(
          vec[
            $field(
              1,
              'enumValue',
              $unqualified,
              ThriftTypeIds::uri(self::ENUM),
            ),
            $field(
              2,
              'structValue',
              $unqualified,
              ThriftTypeIds::uri(self::NESTED),
            ),
          ],
          is_sealed=true,
        ),
      )
      ->addType(
        self::TERSE_NON_EMPTIABLE,
        ThriftTypeDefinitionHelper::struct(
          vec[$field(1, 'value', $terse, ThriftTypeIds::uri(self::NESTED))],
        ),
      )
      ->addType(
        self::EXAMPLE,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(
            28,
            'doubleAsKey',
            $optional,
            ThriftTypeIds::map(ThriftTypeIds::double(), ThriftTypeIds::i32()),
          ),
          $field(
            29,
            'floatAsKey',
            $optional,
            ThriftTypeIds::map(ThriftTypeIds::float(), ThriftTypeIds::i32()),
          ),
        ]),
      )
      ->build();
  }

  /**
   * An `ExampleUnion` value per member, with its generated object.
   */
  public static function unionMembers(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'generated' => facebook\thrift\json5\ExampleUnion,
  )> {
    $types = self::typeSystem();
    $i32s = (vec<int> $ints) ==>
      Vec\map($ints, $i ==> ThriftDynamicValue::makeI32($i));
    $members = dict[
      'intValue' => tuple(
        ThriftDynamicValue::makeI64(-5000000000),
        shape('intValue' => -5000000000),
      ),
      'stringValue' => tuple(
        ThriftDynamicValue::makeString('é"'),
        shape('stringValue' => 'é"'),
      ),
      'nestedValue' => tuple(
        ThriftDynamicValue::makeStruct(
          self::struct(self::NESTED),
          dict['nested' => ThriftDynamicValue::makeString('n')],
        ),
        shape(
          'nestedValue' =>
            facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
        ),
      ),
      'boolValue' =>
        tuple(ThriftDynamicValue::makeBool(true), shape('boolValue' => true)),
      'byteValue' =>
        tuple(ThriftDynamicValue::makeByte(-128), shape('byteValue' => -128)),
      'i16Value' =>
        tuple(ThriftDynamicValue::makeI16(-300), shape('i16Value' => -300)),
      'i32Value' =>
        tuple(ThriftDynamicValue::makeI32(70000), shape('i32Value' => 70000)),
      'floatValue' =>
        tuple(ThriftDynamicValue::makeFloat(1.5), shape('floatValue' => 1.5)),
      'doubleValue' => tuple(
        ThriftDynamicValue::makeDouble(-0.1),
        shape('doubleValue' => -0.1),
      ),
      'binaryValue' => tuple(
        ThriftDynamicValue::makeBinary("\x00\xff"),
        shape('binaryValue' => "\x00\xff"),
      ),
      'enumValue' => tuple(
        ThriftDynamicValue::makeEnum(
          $types->userDefined(self::ENUM) as ThriftEnumTypeRef,
          -1,
        ),
        shape('enumValue' => facebook\thrift\json5\Enum::NEGATIVE_ONE),
      ),
      'listValue' => tuple(
        ThriftDynamicValue::makeList(
          ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
          $i32s(vec[3, 1, 3]),
        ),
        shape('listValue' => vec[3, 1, 3]),
      ),
      'setValue' => tuple(
        ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
          $i32s(vec[3, 1]),
        ),
        shape('setValue' => keyset[3, 1]),
      ),
      'mapValue' => tuple(
        ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf(
            ThriftTypeSystem::string(),
            ThriftTypeSystem::i32(),
          ),
          vec[
            tuple(
              ThriftDynamicValue::makeString('b'),
              ThriftDynamicValue::makeI32(2),
            ),
            tuple(
              ThriftDynamicValue::makeString('a'),
              ThriftDynamicValue::makeI32(1),
            ),
          ],
        ),
        shape('mapValue' => dict['b' => 2, 'a' => 1]),
      ),
    ];
    $union = $types->userDefined(self::UNION) as ThriftUnionTypeRef;
    return Dict\map_with_key(
      $members,
      ($name, $member) ==> shape(
        'value' => ThriftDynamicValue::makeUnion($union, $name, $member[0]),
        'generated' =>
          facebook\thrift\json5\ExampleUnion::fromShape($member[1]),
      ),
    );
  }

  public static function struct(string $uri): ThriftStructTypeRef {
    return self::typeSystem()->userDefined($uri) as ThriftStructTypeRef;
  }
}
