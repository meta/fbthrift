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
final class ThriftDynamicCodecTest extends WWWTest {
  use ClassLevelTest;

  const string COMPACT = 'compact';
  const string BINARY = 'binary';

  public static function providerProtocols(
  ): dict<string, shape('protocol' => string)> {
    return dict[
      self::COMPACT => shape('protocol' => self::COMPACT),
      self::BINARY => shape('protocol' => self::BINARY),
    ];
  }

  public static function providerUnionMembers(): dict<string, shape(
    'protocol' => string,
    'value' => IThriftDynamicValue,
    'generated' => facebook\thrift\json5\ExampleUnion,
  )> {
    $types = ThriftDynamicJson5TestTypes::typeSystem();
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
          ThriftDynamicJson5TestTypes::struct(
            ThriftDynamicJson5TestTypes::NESTED,
          ),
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
          $types->userDefined(ThriftDynamicJson5TestTypes::ENUM)
            as ThriftEnumTypeRef,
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
    $union = $types->userDefined(ThriftDynamicJson5TestTypes::UNION)
      as ThriftUnionTypeRef;
    $cases = dict[];
    foreach (self::providerProtocols() as $protocol => $_) {
      foreach ($members as $name => $member) {
        $cases[$protocol.' '.$name] = shape(
          'protocol' => $protocol,
          'value' => ThriftDynamicValue::makeUnion($union, $name, $member[0]),
          'generated' =>
            facebook\thrift\json5\ExampleUnion::fromShape($member[1]),
        );
      }
    }
    return $cases;
  }

  <<DataProvider('providerUnionMembers')>>
  public function testEveryKindMatchesGeneratedBytes(
    string $protocol,
    IThriftDynamicValue $value,
    facebook\thrift\json5\ExampleUnion $generated,
  ): void {
    self::expectGeneratedBytes($protocol, $value, $generated);
  }

  <<DataProvider('providerProtocols')>>
  public function testTerseFieldsAtDefaultAreOmitted(string $protocol): void {
    $terse =
      ThriftDynamicJson5TestTypes::struct(ThriftDynamicJson5TestTypes::TERSE);
    self::expectGeneratedBytes(
      $protocol,
      ThriftDynamicValue::makeDefault($terse),
      facebook\thrift\json5\Terse::withDefaultValues(),
    );
    self::expectGeneratedBytes(
      $protocol,
      ThriftDynamicValue::makeStruct($terse, dict[
        'doubleValue' => ThriftDynamicValue::makeDouble(-0.0),
        'i32Value' => ThriftDynamicValue::makeI32(4),
        'emptiableStruct' => ThriftDynamicValue::makeStruct(
          ThriftDynamicJson5TestTypes::struct(
            ThriftDynamicJson5TestTypes::EMPTIABLE,
          ),
          dict['optionalValue' => ThriftDynamicValue::makeI32(0)],
        ),
      ]),
      facebook\thrift\json5\Terse::fromShape(shape(
        'i32Value' => 4,
        'emptiableStruct' => facebook\thrift\json5\Emptiable::fromShape(
          shape('optionalValue' => 0),
        ),
      )),
    );
  }

  <<DataProvider('providerProtocols')>>
  public function testFieldsInDefinitionOrder(string $protocol): void {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    self::expectGeneratedBytes(
      $protocol,
      ThriftDynamicValue::makeStruct(
        ThriftDynamicJson5TestTypes::struct(
          ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ),
        dict['One' => $i32(1), 'Two' => $i32(2), 'Three' => $i32(3)],
      ),
      facebook\thrift\json5\OutOfOrderFields::fromShape(
        shape('One' => 1, 'Two' => 2, 'Three' => 3),
      ),
    );
  }

  /**
   * A protocol that asks for id order gets fields in id order, as the
   * generated writer gives it.
   */
  public function testFieldsInIdOrderWhenTheProtocolAsks(): void {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $buffer = new TMemoryBuffer();
    ThriftDynamicValue::makeStruct(
      ThriftDynamicJson5TestTypes::struct(
        ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
      ),
      dict['One' => $i32(1), 'Two' => $i32(2), 'Three' => $i32(3)],
    )->writeTo(new TJson5Protocol($buffer));
    $generated = new TMemoryBuffer();
    facebook\thrift\json5\OutOfOrderFields::fromShape(
      shape('One' => 1, 'Two' => 2, 'Three' => 3),
    )->write(new TJson5Protocol($generated));
    expect($buffer->getBuffer())->toEqual($generated->getBuffer());
  }

  public function testStableKeyOrderIsRefused(): void {
    $map = ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::string(),
        ThriftTypeSystem::i32(),
      ),
      vec[tuple('b', 1), tuple('a', 2)],
    );
    expect(() ==> $map->writeTo(new TJson5Protocol(new TMemoryBuffer())))
      ->toThrow(
        nameof ThriftInvalidValueException,
        'Writing set elements and map keys in stable order is not supported',
      );
  }

  <<DataProvider('providerProtocols')>>
  public function testTerseStructThatIsNeverEmptyIsWritten(
    string $protocol,
  ): void {
    self::expectGeneratedBytes(
      $protocol,
      ThriftDynamicValue::makeDefault(ThriftDynamicJson5TestTypes::struct(
        ThriftDynamicJson5TestTypes::TERSE_NON_EMPTIABLE,
      )),
      facebook\thrift\json5\TerseNonEmptiable::fromShape(
        shape('value' => facebook\thrift\json5\Nested::withDefaultValues()),
      ),
    );
  }

  <<DataProvider('providerProtocols')>>
  public function testFloatingPointKeysMatchGeneratedBytes(
    string $protocol,
  ): void {
    $map = (ThriftTypeRef $key, float $k, int $v) ==>
      ThriftDynamicValue::makeMap(
        ThriftTypeSystem::mapOf($key, ThriftTypeSystem::i32()),
        vec[tuple(
          $key->kind() === ThriftTypeRefKind::FLOAT
            ? ThriftDynamicValue::makeFloat($k)
            : ThriftDynamicValue::makeDouble($k),
          ThriftDynamicValue::makeI32($v),
        )],
      );
    self::expectGeneratedBytes(
      $protocol,
      ThriftDynamicValue::makeStruct(
        ThriftDynamicJson5TestTypes::struct(
          ThriftDynamicJson5TestTypes::EXAMPLE,
        ),
        dict[
          'doubleAsKey' => $map(ThriftTypeSystem::double(), 0.1, 3),
          'floatAsKey' => $map(ThriftTypeSystem::float(), 0.1, 1),
        ],
      ),
      facebook\thrift\json5\Example::fromShape(shape(
        'doubleAsKey' => ThriftMap::fromShape(
          vec[tuple(0.1, 3)],
          TType::DOUBLE,
          shape('type' => TType::DOUBLE),
        ),
        'floatAsKey' => ThriftMap::fromShape(
          vec[tuple(0.10000000149011612, 1)],
          TType::FLOAT,
          shape('type' => TType::FLOAT),
        ),
      )),
    );
  }

  public function testMissingFieldsTakeDefaultsAndUnknownFieldsAreSkipped(
  ): void {
    $bytes = TCompactSerializer::serialize(
      facebook\thrift\json5\Terse::fromShape(shape(
        'i32Value' => 4,
        'stringValue' => 's',
      )),
    );
    $unqualified = ThriftDynamicJson5TestTypes::struct(
      ThriftDynamicJson5TestTypes::UNQUALIFIED,
    );
    $value = ThriftDynamicValue::readFrom(
      $unqualified,
      new TCompactProtocolAccelerated(new TMemoryBuffer($bytes)),
    );
    expect($value->asStructured()->getField('enumValue')?->asEnum())->toEqual(
      0,
    );
    expect($value->asStructured()
      ->getField('structValue')
      ?->asStructured()
      ?->getField('nested')
      ?->asString())
      ->toEqual('');
  }

  public function testReadErrors(): void {
    $nested_bytes = TCompactSerializer::serialize(
      facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n')),
    );
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftDynamicJson5TestTypes::struct(
          ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
        ),
        new TCompactProtocolAccelerated(new TMemoryBuffer($nested_bytes)),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "type mismatch in field 'One' on struct 'facebook.com/thrift/json5/OutOfOrderFields': I32 vs STRING",
    );

    $buffer = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($buffer);
    $writer->writeStructBegin('ExampleUnion');
    $writer->writeFieldBegin('boolValue', TType::BOOL, 4);
    $writer->writeBool(true);
    $writer->writeFieldEnd();
    $writer->writeFieldBegin('i32Value', TType::I32, 7);
    $writer->writeI32(1);
    $writer->writeFieldEnd();
    $writer->writeFieldStop();
    $writer->writeStructEnd();
    $union = ThriftDynamicJson5TestTypes::typeSystem()
      ->userDefined(ThriftDynamicJson5TestTypes::UNION);
    expect(
      () ==> ThriftDynamicValue::readFrom(
        $union,
        new TCompactProtocolAccelerated(
          new TMemoryBuffer($buffer->getBuffer()),
        ),
      ),
    )->toThrow(
      nameof TProtocolException,
      'missing stop marker to terminate a union',
    );
  }

  public function testContainerWireTypeMismatches(): void {
    $list = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($list);
    $writer->writeListBegin(TType::STRING, 1);
    $writer->writeString('a');
    $writer->writeListEnd();
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        new TCompactProtocolAccelerated(new TMemoryBuffer($list->getBuffer())),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'type mismatch in list element: I32 vs STRING',
    );

    $map = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($map);
    $writer->writeMapBegin(TType::I32, TType::STRING, 1);
    $writer->writeI32(1);
    $writer->writeString('a');
    $writer->writeMapEnd();
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftTypeSystem::mapOf(
          ThriftTypeSystem::i32(),
          ThriftTypeSystem::i32(),
        ),
        new TCompactProtocolAccelerated(new TMemoryBuffer($map->getBuffer())),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'type mismatch in map value: I32 vs STRING',
    );

    $map_key = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($map_key);
    $writer->writeMapBegin(TType::STRING, TType::I32, 1);
    $writer->writeString('a');
    $writer->writeI32(1);
    $writer->writeMapEnd();
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftTypeSystem::mapOf(
          ThriftTypeSystem::i32(),
          ThriftTypeSystem::i32(),
        ),
        new TCompactProtocolAccelerated(
          new TMemoryBuffer($map_key->getBuffer()),
        ),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'type mismatch in map key: I32 vs STRING',
    );

    $set = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($set);
    $writer->writeSetBegin(TType::STRING, 1);
    $writer->writeString('a');
    $writer->writeSetEnd();
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
        new TCompactProtocolAccelerated(new TMemoryBuffer($set->getBuffer())),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'type mismatch in set element: I32 vs STRING',
    );

    $union = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($union);
    $writer->writeStructBegin('ExampleUnion');
    $writer->writeFieldBegin('i32Value', TType::STRING, 7);
    $writer->writeString('a');
    $writer->writeFieldEnd();
    $writer->writeFieldStop();
    $writer->writeStructEnd();
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftDynamicJson5TestTypes::typeSystem()
          ->userDefined(ThriftDynamicJson5TestTypes::UNION),
        new TCompactProtocolAccelerated(new TMemoryBuffer($union->getBuffer())),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "type mismatch in field 'i32Value' on union 'facebook.com/thrift/json5/ExampleUnion': I32 vs STRING",
    );
  }

  <<DataProvider('providerProtocols')>>
  public function testHashedKeysRoundTrip(string $protocol): void {
    $type = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::double(),
      ThriftTypeSystem::i32(),
    );
    $value = ThriftDynamicValue::makeMap($type, vec[
      tuple(
        ThriftDynamicValue::makeDouble(2.5),
        ThriftDynamicValue::makeI32(1),
      ),
      tuple(
        ThriftDynamicValue::makeDouble(-1.0),
        ThriftDynamicValue::makeI32(2),
      ),
    ]);
    $buffer = new TMemoryBuffer();
    $value->writeTo(self::protocol($protocol, $buffer));
    $read = ThriftDynamicValue::readFrom(
      $type,
      self::protocol($protocol, new TMemoryBuffer($buffer->getBuffer())),
    );
    expect($read->isEqualTo($value))->toBeTrue();
    expect($read->asMap()->get(2.5)?->asI32())->toEqual(1);
  }

  public function testFieldNameAndIdMustAgree(): void {
    $type = ThriftDynamicJson5TestTypes::struct(
      ThriftDynamicJson5TestTypes::OUT_OF_ORDER,
    );
    $read = (string $json) ==> ThriftDynamicValue::readFrom(
      $type,
      new TJson5Protocol(new TMemoryBuffer($json)),
    );
    expect($read('{"One (1)": 5}')->asStructured()->getField('One')?->asI32())
      ->toEqual(5);
    expect(() ==> $read('{"One (2)": 5}'))->toThrow(
      nameof TProtocolException,
      'Field One does not have id 2',
    );
    expect(() ==> $read('{"Zed (1)": 5}'))->toThrow(
      nameof TProtocolException,
      'Field Zed does not have id 1',
    );
  }

  public function testUnionWithOnlyAnUnknownFieldIsEmpty(): void {
    $buffer = new TMemoryBuffer();
    $writer = new TCompactProtocolAccelerated($buffer);
    $writer->writeStructBegin('ExampleUnion');
    $writer->writeFieldBegin('unknown', TType::I32, 999);
    $writer->writeI32(1);
    $writer->writeFieldEnd();
    $writer->writeFieldStop();
    $writer->writeStructEnd();
    $value = ThriftDynamicValue::readFrom(
      ThriftDynamicJson5TestTypes::typeSystem()
        ->userDefined(ThriftDynamicJson5TestTypes::UNION),
      new TCompactProtocolAccelerated(new TMemoryBuffer($buffer->getBuffer())),
    );
    expect($value->asUnion()->isEmpty())->toBeTrue();
  }

  /**
   * The bytes `$protocol` writes equal the generated class's, and reading
   * them back gives the same bytes again.
   */
  private static function expectGeneratedBytes(
    string $protocol,
    IThriftDynamicValue $value,
    IThriftSyncStruct $generated,
  ): void {
    $expected = $protocol === self::COMPACT
      ? TCompactSerializer::serialize($generated)
      : TBinarySerializer::serialize($generated);
    $buffer = new TMemoryBuffer();
    $value->writeTo(self::protocol($protocol, $buffer));
    expect(PHP\bin2hex($buffer->getBuffer()))->toEqual(PHP\bin2hex($expected));

    $read = ThriftDynamicValue::readFrom(
      $value->type(),
      self::protocol($protocol, new TMemoryBuffer($expected)),
    );
    $again = new TMemoryBuffer();
    $read->writeTo(self::protocol($protocol, $again));
    expect(PHP\bin2hex($again->getBuffer()))->toEqual(PHP\bin2hex($expected));
  }

  private static function protocol(
    string $protocol,
    TMemoryBuffer $buffer,
  ): TProtocol {
    return $protocol === self::COMPACT
      ? new TCompactProtocolAccelerated($buffer)
      : new TBinaryProtocolAccelerated($buffer);
  }

}
