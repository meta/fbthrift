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
    $cases = dict[];
    $members = ThriftDynamicJson5TestTypes::unionMembers();
    foreach (self::providerProtocols() as $protocol => $_) {
      foreach ($members as $name => $member) {
        $cases[$protocol.' '.$name] = shape(
          'protocol' => $protocol,
          'value' => $member['value'],
          'generated' => $member['generated'],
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

  /**
   * A map keyed by an alias of `string` reads and writes the key form a
   * `string`-keyed map does: a JSON5 object.
   */
  public function testMapKeyedByAnAliasOfString(): void {
    $name = (new ThriftTypeSystemBuilder())
      ->addType(
        'meta.com/thrift/test/Name',
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::string()),
      )
      ->build()
      ->userDefined('meta.com/thrift/test/Name')
      ->asOpaqueAlias();
    $type = ThriftTypeSystem::mapOf($name, ThriftTypeSystem::i32());
    $map = ThriftDynamicValue::makeMap(
      $type,
      vec[tuple(ThriftDynamicValue::makeOpaqueAlias($name, 'a'), 1)],
    );
    expect(
      ThriftDynamicValue::readFrom(
        $type,
        new TJson5Protocol(new TMemoryBuffer('{"a": 1}')),
      )->isEqualTo($map),
    )->toBeTrue();
    $buffer = new TMemoryBuffer();
    $map->writeTo(new TJson5Protocol($buffer));
    $string_keyed = new TMemoryBuffer();
    ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::string(),
        ThriftTypeSystem::i32(),
      ),
      vec[tuple('a', 1)],
    )->writeTo(new TJson5Protocol($string_keyed));
    expect($buffer->getBuffer())->toEqual($string_keyed->getBuffer());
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

  /**
   * A union value opens with `writeUnionBegin` and `readUnionBegin`, so
   * protocols can tell it from a struct.
   */
  public function testUnionsOpenAsUnions(): void {
    $union = ThriftDynamicJson5TestTypes::unionMembers()['mapValue']['value'];
    $transport = new TMemoryBuffer();
    $protocol = new ThriftUnionSerializationTraitTestProtocol($transport);

    $union->writeTo($protocol);
    expect($protocol->begins)->toEqual(vec['union']);
    $protocol->begins = vec[];
    $read = ThriftDynamicValue::readFrom($union->type(), $protocol);

    expect($protocol->begins)->toEqual(vec['union']);
    expect($read->isEqualTo($union))->toBeTrue();
  }

  public static function providerSetAndMapMembers(
  ): dict<string, shape('member' => string)> {
    return dict[
      'set' => shape('member' => 'setValue'),
      'map' => shape('member' => 'mapValue'),
    ];
  }

  /**
   * A protocol that writes set elements and map keys in a stable order gets
   * them sorted, as the generated serializer sorts them.
   */
  <<DataProvider('providerSetAndMapMembers')>>
  public function testStableOrderMatchesGeneratedBytes(string $member): void {
    $union = ThriftDynamicJson5TestTypes::unionMembers()[$member];
    $dynamic = new TMemoryBuffer();
    $union['value']->writeTo(new TJson5Protocol($dynamic));
    $generated = new TMemoryBuffer();
    $union['generated']->write(new TJson5Protocol($generated));

    expect($dynamic->getBuffer())->toEqual($generated->getBuffer());
  }

  /**
   * Sets and maps whose elements or keys are found by hash are sorted too;
   * other protocols keep the value's order.
   */
  public function testStableOrderSortsHashedSetsAndMaps(): void {
    $doubles = (vec<float> $values) ==>
      Vec\map($values, $d ==> ThriftDynamicValue::makeDouble($d));
    $set = (vec<float> $values) ==> ThriftDynamicValue::makeSet(
      ThriftTypeSystem::setOf(ThriftTypeSystem::double()),
      $doubles($values),
    );
    $map = (vec<(float, int)> $entries) ==> ThriftDynamicValue::makeMap(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::double(),
        ThriftTypeSystem::i32(),
      ),
      Vec\map(
        $entries,
        $entry ==> tuple(
          ThriftDynamicValue::makeDouble($entry[0]),
          ThriftDynamicValue::makeI32($entry[1]),
        ),
      ),
    );
    $json5 = (IThriftDynamicValue $value) ==> {
      $buffer = new TMemoryBuffer();
      $value->writeTo(new TJson5Protocol($buffer));
      return $buffer->getBuffer();
    };
    $compact = (IThriftDynamicValue $value) ==> {
      $buffer = new TMemoryBuffer();
      $value->writeTo(new TCompactProtocolAccelerated($buffer));
      return $buffer->getBuffer();
    };

    expect($json5($set(vec[2.5, -1.5])))->toEqual($json5($set(vec[-1.5, 2.5])));
    expect($json5($map(vec[tuple(2.5, 1), tuple(-1.5, 2)])))->toEqual(
      $json5($map(vec[tuple(-1.5, 2), tuple(2.5, 1)])),
    );
    expect($compact($set(vec[2.5, -1.5])))
      ->toNotEqual($compact($set(vec[-1.5, 2.5])));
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

  /**
   * Selectors and their SimpleJSON from the C++ conformance `path` cases.
   */
  public static function providerCppSimpleJson(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'simple_json' => string,
  )> {
    $i32 = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $unqualified = facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED;
    $point_type = (new ThriftTypeSystemBuilder())
      ->addType(
        'meta.com/thrift/test/XY',
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='x',
            presence=$unqualified,
            type_id=ThriftTypeIds::i32(),
          ),
          ThriftTypeDefinitionHelper::field(
            id=2,
            name='y',
            presence=$unqualified,
            type_id=ThriftTypeIds::i32(),
          ),
        ]),
      )
      ->build()
      ->userDefined('meta.com/thrift/test/XY')
      ->asStruct();
    $i32s = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    return dict[
      'string with path delimiters' => shape(
        'value' => ThriftDynamicValue::makeString('a.b[0]{"x"}'),
        'simple_json' => '"a.b[0]{\\"x\\"}"',
      ),
      'string with control bytes' => shape(
        'value' => ThriftDynamicValue::makeString("\x01\x1f\x7f\n"),
        'simple_json' => "\"\\u0001\\u001f\x7f\\n\"",
      ),
      'binary' => shape(
        'value' => ThriftDynamicValue::makeBinary("\xff"),
        'simple_json' => '"/w"',
      ),
      'bool' => shape(
        'value' => ThriftDynamicValue::makeBool(true),
        'simple_json' => 'true',
      ),
      'negative i32' => shape('value' => $i32(-7), 'simple_json' => '-7'),
      'float 1e7' => shape(
        'value' => ThriftDynamicValue::makeFloat(1e7),
        'simple_json' => '1e+07',
      ),
      'double infinity' => shape(
        'value' => ThriftDynamicValue::makeDouble(INF),
        'simple_json' => '"Infinity"',
      ),
      'struct' => shape(
        'value' => ThriftDynamicValue::makeStruct(
          $point_type,
          dict['x' => $i32(1), 'y' => $i32(-2)],
        ),
        'simple_json' => '{"x":1,"y":-2}',
      ),
      'list' => shape(
        'value' => ThriftDynamicValue::makeList($i32s, vec[$i32(1), $i32(2)]),
        'simple_json' => '[1,2]',
      ),
      'set' => shape(
        'value' => ThriftDynamicValue::makeSet(
          ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
          vec[$i32(3)],
        ),
        'simple_json' => '[3]',
      ),
      'map' => shape(
        'value' => ThriftDynamicValue::makeMap(
          ThriftTypeSystem::mapOf(
            ThriftTypeSystem::i32(),
            ThriftTypeSystem::i32(),
          ),
          vec[tuple($i32(1), $i32(2))],
        ),
        'simple_json' => '{"1":2}',
      ),
    ];
  }

  <<DataProvider('providerCppSimpleJson')>>
  public function testCppSimpleJson(
    IThriftDynamicValue $value,
    string $simple_json,
  ): void {
    expect(self::simpleJson($value))->toEqual($simple_json);
    list($alone, $alone_length) =
      self::readSimpleJson($value->type(), $simple_json);
    expect($alone_length)->toEqual(Str\length($simple_json));
    expect(self::simpleJson($alone))->toEqual($simple_json);
    list($read, $length) =
      self::readSimpleJson($value->type(), $simple_json.']trailing');
    expect($length)->toEqual(Str\length($simple_json));
    expect(self::simpleJson($read))->toEqual($simple_json);
  }

  public function testSimpleJsonUnionsAndUnknownFields(): void {
    $union = ThriftDynamicJson5TestTypes::typeSystem()
      ->userDefined(ThriftDynamicJson5TestTypes::UNION);
    $read = (ThriftTypeRef $type, string $json) ==>
      self::readSimpleJson($type, $json)[0];
    expect(
      $read($union, '{"i32Value":3}')->asUnion()
        ->getField('i32Value')
        ?->asI32(),
    )->toEqual(3);
    expect($read($union, '{}')->asUnion()->isEmpty())->toBeTrue();
    $nested =
      ThriftDynamicJson5TestTypes::struct(ThriftDynamicJson5TestTypes::NESTED);
    expect(
      $read($nested, '{"skipped":{"a":[1,2]},"nested":"n"}')
        ->asStructured()
        ->getField('nested')
        ?->asString(),
    )->toEqual('n');
  }

  /**
   * A JSON value of the wrong kind for its field is rejected, as C++
   * `isJsonTypeCompatible` rejects it: a number fills any numeric field, an
   * object a struct or map, a list a list or set. A string is accepted for a
   * floating-point field, since NaN and the infinities are written as strings.
   */
  public function testSimpleJsonValueOfTheWrongKind(): void {
    $union = ThriftDynamicJson5TestTypes::typeSystem()
      ->userDefined(ThriftDynamicJson5TestTypes::UNION);
    $active = (string $json) ==> self::readSimpleJson($union, $json)[0]
      ->asUnion()
      ->activeField()
      ?->name();
    expect($active('{"setValue":[1]}'))->toEqual('setValue');
    expect($active('{"mapValue":{"a":1}}'))->toEqual('mapValue');
    expect($active('{"byteValue":-1}'))->toEqual('byteValue');
    expect($active('{"enumValue":1}'))->toEqual('enumValue');
    expect(
      self::readSimpleJson($union, '{"doubleValue":"Infinity"}')[0]
        ->asUnion()
        ->getField('doubleValue')
        ?->asDouble(),
    )->toEqual(INF);
    $rejects = (string $json, string $field, string $kinds) ==> {
      expect(() ==> self::readSimpleJson($union, $json))->toThrow(
        nameof ThriftInvalidValueException,
        "type mismatch in field '".
        $field.
        "' on union 'facebook.com/thrift/json5/ExampleUnion': ".
        $kinds,
      );
    };
    $rejects('{"boolValue":1}', 'boolValue', 'BOOL vs DOUBLE');
    $rejects('{"stringValue":1}', 'stringValue', 'STRING vs DOUBLE');
    $rejects('{"listValue":{}}', 'listValue', 'LIST vs STRUCT');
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
    expect($read->asMap()->get(ThriftDynamicValue::makeDouble(2.5))?->asI32())
      ->toEqual(1);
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

  private static function simpleJson(IThriftDynamicValue $value): string {
    $buffer = new TMemoryBuffer();
    $value->writeTo(TSimpleJSONProtocol::cppCompatible($buffer));
    return $buffer->getBuffer();
  }

  private static function readSimpleJson(
    ThriftTypeRef $type,
    string $json,
  ): (IThriftDynamicValue, int) {
    $buffer = new TMemoryBuffer($json);
    $value = ThriftDynamicValue::readFrom(
      $type,
      TSimpleJSONProtocol::cppCompatible($buffer),
    );
    return tuple($value, Str\length($json) - $buffer->available());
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
