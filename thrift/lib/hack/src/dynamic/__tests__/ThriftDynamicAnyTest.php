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
final class ThriftDynamicAnyTest extends WWWTest {
  use ClassLevelTest;

  public static function providerStored(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'protocol' => apache_thrift_type_standard_StandardProtocol,
  )> {
    $point = ThriftDynamicValue::makeStruct(
      ThriftTypeSystemTestFixture::typeSystem()
        ->userDefined(ThriftTypeSystemTestFixture::POINT)
        ->asStruct(),
      dict[
        'x' => ThriftDynamicValue::makeI32(3),
        'label' => ThriftDynamicValue::makeString('p'),
      ],
    );
    $strings = ThriftDynamicValue::makeList(
      ThriftTypeSystem::listOf(ThriftTypeSystem::string()),
      vec[ThriftDynamicValue::makeString('a')],
    );
    $cases = dict[];
    foreach (
      dict[
        'compact' => apache_thrift_type_standard_StandardProtocol::Compact,
        'binary' => apache_thrift_type_standard_StandardProtocol::Binary,
        'simple json' =>
          apache_thrift_type_standard_StandardProtocol::SimpleJson,
      ] as $name => $protocol
    ) {
      $cases[$name.' i32'] = shape(
        'value' => ThriftDynamicValue::makeI32(7),
        'protocol' => $protocol,
      );
      $cases[$name.' struct'] =
        shape('value' => $point, 'protocol' => $protocol);
      $cases[$name.' list'] =
        shape('value' => $strings, 'protocol' => $protocol);
    }
    return $cases;
  }

  /**
   * A stored value loads back, by its type's name or as a given type.
   */
  <<DataProvider('providerStored')>>
  public function testStoreAndLoad(
    IThriftDynamicValue $value,
    apache_thrift_type_standard_StandardProtocol $protocol,
  ): void {
    $any = ThriftDynamicValue::makeAnyOf($value, $protocol);

    expect($any->type()->kind())->toEqual(ThriftTypeRefKind::ANY);
    expect(
      $any->asAny()
        ->load(ThriftTypeSystemTestFixture::typeSystem())
        ->isEqualTo($value),
    )->toBeTrue();
    expect($any->asAny()->loadAs($value->type())->isEqualTo($value))
      ->toBeTrue();
  }

  /**
   * The `AnyStruct` holds the type, the protocol and the value's bytes in
   * that protocol.
   */
  public function testStoredForm(): void {
    $any = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7))
      ->asAny()
      ->anyStruct();

    expect($any->type?->toThriftStruct()?->name?->getType())->toEqual(
      apache_thrift_type_standard_TypeNameEnum::i32Type,
    );
    expect($any->protocol?->getx_standard())->toEqual(
      apache_thrift_type_standard_StandardProtocol::Compact,
    );
    $buffer = new TMemoryBuffer();
    (new TCompactProtocol($buffer))->writeI32(7);
    expect($any->data)->toEqual($buffer->getBuffer());

    $value = ThriftDynamicValue::makeAny($any);
    $any->data = '';
    $copy = $value->anyStruct();
    expect($copy->data)->toEqual($buffer->getBuffer());
    $copy->data = '';
    expect($value->anyStruct()->data)->toEqual($buffer->getBuffer());
  }

  /**
   * Binary and SimpleJSON hold the bytes those protocols write, SimpleJSON as
   * C++ writes it.
   */
  public function testStoredBytes(): void {
    $binary = new TMemoryBuffer();
    (new TBinaryProtocol($binary))->writeI32(7);
    expect(
      ThriftDynamicValue::makeAnyOf(
        ThriftDynamicValue::makeI32(7),
        apache_thrift_type_standard_StandardProtocol::Binary,
      )->anyStruct()->data,
    )->toEqual($binary->getBuffer());
    expect(
      ThriftDynamicValue::makeAnyOf(
        ThriftDynamicValue::makeBinary('a'),
        apache_thrift_type_standard_StandardProtocol::SimpleJson,
      )->anyStruct()->data,
    )->toEqual('"YQ"');
  }

  /**
   * Equal when the type, protocol and bytes are, as C++ `AnyData` equality.
   */
  public function testEquality(): void {
    $seven = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7));

    expect(
      $seven->isEqualTo(
        ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7)),
      ),
    )->toBeTrue();
    expect(
      $seven->isEqualTo(
        ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(8)),
      ),
    )->toBeFalse();
    expect(
      $seven->isEqualTo(ThriftDynamicValue::makeAnyOf(
        ThriftDynamicValue::makeI32(7),
        apache_thrift_type_standard_StandardProtocol::Binary,
      )),
    )->toBeFalse();
  }

  /**
   * An `any` encodes as its `AnyStruct`, alone or inside a struct.
   */
  public function testCodec(): void {
    $any = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeString('x'));
    $buffer = new TMemoryBuffer();
    $any->writeTo(new TCompactProtocol($buffer));
    expect($buffer->getBuffer())->toEqual(
      TCompactSerializer::serialize($any->asAny()->anyStruct()),
    );

    $holder_type = self::holder();
    $holder =
      ThriftDynamicValue::makeStruct($holder_type, dict['payload' => $any]);
    $bytes = new TMemoryBuffer();
    $holder->writeTo(new TCompactProtocol($bytes));
    expect(
      ThriftDynamicValue::readFrom(
        $holder_type,
        new TCompactProtocol(new TMemoryBuffer($bytes->getBuffer())),
      )->isEqualTo($holder),
    )->toBeTrue();
  }

  public function testEmptyAny(): void {
    $empty = ThriftDynamicValue::makeDefault(ThriftTypeSystem::any());

    expect($empty->asAny()->anyStruct()->type)->toBeNull();
    expect(
      () ==> $empty->asAny()->load(ThriftTypeSystemTestFixture::typeSystem()),
    )
      ->toThrow(nameof ThriftInvalidValueException, 'Cannot load empty Any');
  }

  /**
   * A terse `any` field at its default is written: an `AnyStruct` is never
   * empty.
   */
  public function testTerseAnyIsWritten(): void {
    $buffer = new TMemoryBuffer();
    ThriftDynamicValue::makeDefault(self::holder())
      ->writeTo(TSimpleJSONProtocol::cppCompatible($buffer));
    expect($buffer->getBuffer())->toContainSubstring('"terse"');
  }

  public function testLoadAsAnotherType(): void {
    expect(
      () ==> ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7))
        ->asAny()
        ->loadAs(
          ThriftTypeSystemTestFixture::typeSystem()
            ->userDefined(ThriftTypeSystemTestFixture::COLOR),
        ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Type mismatch: Any contains different type than requested',
    );
  }

  public function testUnsupportedProtocol(): void {
    expect(
      () ==> ThriftDynamicValue::makeAnyOf(
        ThriftDynamicValue::makeI32(7),
        apache_thrift_type_standard_StandardProtocol::Json,
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Unsupported protocol for Any serialization',
    );
  }

  public static function providerUnloadableProtocols(
  ): dict<string, shape('protocol' => apache_thrift_type_rep_ProtocolUnion)> {
    return dict[
      'custom' => shape(
        'protocol' => apache_thrift_type_rep_ProtocolUnion::fromShape(
          shape('custom' => 'meta.com/thrift/test/Protocol'),
        ),
      ),
      'JSON' => shape(
        'protocol' => apache_thrift_type_rep_ProtocolUnion::fromShape(shape(
          'standard' => apache_thrift_type_standard_StandardProtocol::Json,
        )),
      ),
    ];
  }

  <<DataProvider('providerUnloadableProtocols')>>
  public function testUnsupportedProtocolOnLoad(
    apache_thrift_type_rep_ProtocolUnion $protocol,
  ): void {
    $any = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7))
      ->asAny()
      ->anyStruct();
    $any->protocol = $protocol;
    expect(
      () ==> ThriftDynamicValue::makeAny($any)
        ->asAny()
        ->load(ThriftTypeSystemTestFixture::typeSystem()),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Unsupported protocol for Any deserialization',
    );
  }

  public function testNoHashOrRecord(): void {
    $any = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7));
    expect(() ==> $any->hash())->toThrow(
      nameof ThriftInvalidValueException,
      "Values of type 'any' can't be hashed",
    );
    expect(() ==> $any->toRecord())->toThrow(
      nameof ThriftInvalidValueException,
      "Values of type 'any' have no record",
    );
    expect(
      () ==> ThriftDynamicValue::makeStruct(
        self::holder(),
        dict['payload' => $any],
      )->toRecord(),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Values of type 'any' have no record",
    );
    expect(
      () ==> ThriftDynamicValue::fromRecord(
        facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('fieldSetDatum' => dict[]),
        ),
        ThriftTypeSystem::any(),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Unimplemented: fromRecord(TypeRef::Any)',
    );
    expect(
      () ==> ThriftDynamicValue::makeSet(
        ThriftTypeSystem::setOf(ThriftTypeSystem::any()),
        vec[$any],
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Values of type 'any' can't be hashed",
    );
    expect(
      () ==> ThriftDynamicValue::makeList(
        ThriftTypeSystem::listOf(ThriftTypeSystem::any()),
        vec[$any],
      )->hash(),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Values of type 'any' can't be hashed",
    );
  }

  public static function providerInvalidData(
  ): dict<string, shape('any' => apache_thrift_type_AnyStruct)> {
    $stored = () ==> ThriftDynamicValue::makeAnyOf(
      ThriftDynamicValue::makeI32(7),
    )->anyStruct();
    $no_type = $stored();
    $no_type->type = null;
    $incomplete_type = $stored();
    $incomplete_type->type = ThriftTypeStructAdapter::fromThrift(
      apache_thrift_type_rep_TypeStruct::fromShape(shape(
        'name' => apache_thrift_type_standard_TypeName::fromShape(
          shape('listType' => apache_thrift_type_standard_Void::Unused),
        ),
      )),
    );
    $no_protocol = $stored();
    $no_protocol->protocol = null;
    $empty_protocol = $stored();
    $empty_protocol->protocol =
      apache_thrift_type_rep_ProtocolUnion::withDefaultValues();
    return dict[
      'no type' => shape('any' => $no_type),
      'incomplete type' => shape('any' => $incomplete_type),
      'no protocol' => shape('any' => $no_protocol),
      'empty protocol' => shape('any' => $empty_protocol),
    ];
  }

  /**
   * An `AnyStruct` with a payload but no valid type or no protocol is
   * rejected when made or read, as C++ `Any` rejects it.
   */
  <<DataProvider('providerInvalidData')>>
  public function testInvalidData(apache_thrift_type_AnyStruct $any): void {
    expect(() ==> ThriftDynamicValue::makeAny($any))->toThrow(
      nameof ThriftInvalidValueException,
      'Cannot create Any with invalid data',
    );
    expect(
      () ==> ThriftDynamicValue::readFrom(
        ThriftTypeSystem::any(),
        new TCompactProtocolAccelerated(
          new TMemoryBuffer(TCompactSerializer::serialize($any)),
        ),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      'Cannot create Any with invalid data',
    );
  }

  /**
   * An alias of `any` reads back with the alias type.
   */
  public function testOpaqueAliasOfAny(): void {
    $uri = 'meta.com/thrift/test/AnyAlias';
    $alias = (new ThriftTypeSystemBuilder())
      ->addType(
        $uri,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::any()),
      )
      ->build()
      ->userDefined($uri)
      ->asOpaqueAlias();
    $value = ThriftDynamicValue::makeOpaqueAlias(
      $alias,
      ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(7)),
    );
    $buffer = new TMemoryBuffer();
    $value->writeTo(new TCompactProtocolAccelerated($buffer));
    $read = ThriftDynamicValue::readFrom(
      $alias,
      new TCompactProtocolAccelerated(new TMemoryBuffer($buffer->getBuffer())),
    );
    expect($read->type()->typeName())->toEqual($uri);
    expect($read->isEqualTo($value))->toBeTrue();
  }

  private static function holder(): ThriftStructTypeRef {
    $uri = 'meta.com/thrift/test/Holder';
    return (new ThriftTypeSystemBuilder())
      ->addType(
        $uri,
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='payload',
            presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
            type_id=ThriftTypeIds::any(),
          ),
          ThriftTypeDefinitionHelper::field(
            id=2,
            name='terse',
            presence=facebook\thrift\type_system\PresenceQualifier::TERSE,
            type_id=ThriftTypeIds::any(),
          ),
        ]),
      )
      ->build()
      ->userDefined($uri)
      ->asStruct();
  }
}
