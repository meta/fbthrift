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

<<Oncalls('thrift')>>
final class ThriftDynamicSerializerTest extends WWWTest {
  use ClassLevelTest;

  public static function providerUnionMembers(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'generated' => facebook\thrift\json5\ExampleUnion,
  )> {
    return ThriftDynamicJson5TestTypes::unionMembers();
  }

  <<DataProvider('providerUnionMembers')>>
  public function testJsonMatchesGeneratedJson(
    IThriftDynamicValue $value,
    facebook\thrift\json5\ExampleUnion $generated,
  ): void {
    expect(ThriftDynamicSerializer::toBasicJson($value))
      ->toEqual(TJson5Serializer::serialize($generated));
    expect(ThriftDynamicSerializer::toJson5($value))
      ->toEqual(TJson5Serializer::serialize($generated, TJson5Mode::JSON5));
    expect(
      ThriftDynamicSerializer::fromJson5(
        $value->type(),
        TJson5Serializer::serialize($generated, TJson5Mode::JSON5),
      )->isEqualTo($value),
    )->toBeTrue();
  }

  public static function providerProtocols(
  ): dict<string, shape('protocol' => ThriftDynamicProtocol)> {
    return Dict\pull(
      ThriftDynamicProtocol::getValues(),
      $protocol ==> shape('protocol' => $protocol),
      $protocol ==> ThriftDynamicProtocol::getNames()[$protocol],
    );
  }

  <<DataProvider('providerProtocols')>>
  public function testPrefixReportsTheBytesOfOneValue(
    ThriftDynamicProtocol $protocol,
  ): void {
    $nested = self::nested();
    $first = ThriftDynamicSerializer::serialize($nested, $protocol);
    // JSON and JSON5 need a comma between top-level values.
    $separator = $protocol === ThriftDynamicProtocol::JSON5 ? ',' : '';
    list($value, $size) = ThriftDynamicSerializer::deserializePrefix(
      $nested->type(),
      $first.$separator.$first,
      $protocol,
    );
    expect($value->isEqualTo($nested))->toBeTrue();
    expect($size)->toEqual(Str\length($first));
  }

  public function testFromJson5RejectsTrailingContent(): void {
    expect(
      () ==> ThriftDynamicSerializer::fromJson5(ThriftTypeSystem::i32(), '1,2'),
    )->toThrow(nameof TProtocolException, 'unexpected content after the value');
    expect(
      ThriftDynamicSerializer::deserialize(
        ThriftTypeSystem::i32(),
        '1,2',
        ThriftDynamicProtocol::JSON5,
      )->asI32(),
    )->toEqual(1);
  }

  public static function providerProtocolWriters(): dict<string, shape(
    'protocol' => ThriftDynamicProtocol,
    'writer' => (function(TMemoryBuffer): TProtocol),
  )> {
    return dict[
      'COMPACT' => shape(
        'protocol' => ThriftDynamicProtocol::COMPACT,
        'writer' => $buffer ==> new TCompactProtocol($buffer),
      ),
      'BINARY' => shape(
        'protocol' => ThriftDynamicProtocol::BINARY,
        'writer' => $buffer ==> new TBinaryProtocol($buffer),
      ),
      'SIMPLE_JSON' => shape(
        'protocol' => ThriftDynamicProtocol::SIMPLE_JSON,
        'writer' => $buffer ==> TSimpleJSONProtocol::cppCompatible($buffer),
      ),
      'JSON5' => shape(
        'protocol' => ThriftDynamicProtocol::JSON5,
        'writer' => $buffer ==> new TJson5Protocol($buffer),
      ),
    ];
  }

  <<DataProvider('providerProtocolWriters')>>
  public function testWritesAndReadsInTheProtocol(
    ThriftDynamicProtocol $protocol,
    (function(TMemoryBuffer): TProtocol) $writer,
  ): void {
    $nested = self::nested();
    $buffer = new TMemoryBuffer();
    $nested->writeTo($writer($buffer));
    $bytes = ThriftDynamicSerializer::serialize($nested, $protocol);
    expect($bytes)->toEqual($buffer->getBuffer());
    expect(
      ThriftDynamicSerializer::deserialize($nested->type(), $bytes, $protocol)
        ->isEqualTo($nested),
    )->toBeTrue();
  }

  public function testSimpleJsonWritesAsCpp(): void {
    expect(ThriftDynamicSerializer::serialize(
      ThriftDynamicValue::makeBinary('a'),
      ThriftDynamicProtocol::SIMPLE_JSON,
    ))->toEqual('"YQ"');
    expect(ThriftDynamicSerializer::serialize(
      ThriftDynamicValue::makeString("\u{e9}"),
      ThriftDynamicProtocol::SIMPLE_JSON,
    ))->toEqual("\"\u{e9}\"");
  }

  /**
   * Enums in sets and as map keys and values are written by name, as
   * generated code writes them.
   */
  public function testEnumsInContainersByName(): void {
    $enum = ThriftTypeIds::uri(ThriftDynamicJson5TestTypes::ENUM);
    $types = (new ThriftTypeSystemBuilder())
      ->addType(
        'meta.com/thrift/test/EnumContainers',
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=12,
            name='enumAsKey',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::map($enum, $enum),
          ),
          ThriftTypeDefinitionHelper::field(
            id=50,
            name='enumSetValue',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::set($enum),
          ),
        ]),
      )
      ->buildLayeredOn(ThriftDynamicJson5TestTypes::typeSystem());
    $enum_type = $types->userDefined(ThriftDynamicJson5TestTypes::ENUM)
      ->asEnum();
    $one = ThriftDynamicValue::makeEnum($enum_type, 1);
    $two = ThriftDynamicValue::makeEnum($enum_type, 2);
    $example = ThriftDynamicValue::makeStruct(
      $types->userDefined('meta.com/thrift/test/EnumContainers')->asStruct(),
      dict[
        'enumAsKey' => ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf($enum_type, $enum_type),
          vec[tuple($one, $two)],
        ),
        'enumSetValue' => ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf($enum_type),
          vec[$two],
        ),
      ],
    );
    $generated = facebook\thrift\json5\Example::fromShape(shape(
      'enumAsKey' => dict[
        facebook\thrift\json5\Enum::ONE => facebook\thrift\json5\Enum::TWO,
      ],
      'enumSetValue' => keyset[facebook\thrift\json5\Enum::TWO],
    ));
    $json5 = TJson5Serializer::serialize($generated, TJson5Mode::JSON5);
    expect(ThriftDynamicSerializer::toJson5($example))->toEqual($json5);
    expect(
      ThriftDynamicSerializer::fromJson5($example->type(), $json5)
        ->isEqualTo($example),
    )->toBeTrue();
  }

  public function testUndeclaredEnumValueInJson5(): void {
    $value = ThriftDynamicValue::makeEnum(
      ThriftDynamicJson5TestTypes::typeSystem()
        ->userDefined(ThriftDynamicJson5TestTypes::ENUM)
        ->asEnum(),
      7,
    );
    expect(ThriftDynamicSerializer::toJson5($value))->toEqual('"(7)"');
    expect(
      ThriftDynamicSerializer::fromJson5($value->type(), '"(7)"')
        ->isEqualTo($value),
    )->toBeTrue();
  }

  private static function nested(): IThriftDynamicValue {
    return ThriftDynamicValue::makeStruct(
      ThriftDynamicJson5TestTypes::struct(ThriftDynamicJson5TestTypes::NESTED),
      dict['nested' => ThriftDynamicValue::makeString('n')],
    );
  }
}
