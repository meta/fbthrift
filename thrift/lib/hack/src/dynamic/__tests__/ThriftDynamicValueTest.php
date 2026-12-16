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
final class ThriftDynamicValueTest extends WWWTest {
  use ClassLevelTest;

  public function testScalars(): void {
    expect(ThriftDynamicValue::makeBool(true)->asBool())->toBeTrue();
    expect(ThriftDynamicValue::makeByte(-128)->asByte())->toEqual(-128);
    expect(ThriftDynamicValue::makeI16(Math\INT16_MAX)->asI16())->toEqual(
      Math\INT16_MAX,
    );
    expect(ThriftDynamicValue::makeI32(-2147483648)->asI32())
      ->toEqual(-2147483648);
    expect(ThriftDynamicValue::makeI64(PHP_INT_MAX)->asI64())
      ->toEqual(PHP_INT_MAX);
    expect(ThriftDynamicValue::makeDouble(0.1)->asDouble())->toEqual(0.1);
    expect(ThriftDynamicValue::makeString('é')->asString())->toEqual('é');
    expect(ThriftDynamicValue::makeBinary("\xff")->asBinary())
      ->toEqual("\xff");
  }

  public function testFloatHoldsThirtyTwoBits(): void {
    expect(ThriftDynamicValue::makeFloat(0.1)->asFloat())
      ->toEqual(0.10000000149011612);
  }

  public static function providerOutOfRange(
  ): dict<string, shape('make' => (function(): IThriftDynamicValue))> {
    return dict[
      'byte' => shape('make' => () ==> ThriftDynamicValue::makeByte(128)),
      'i16' => shape('make' => () ==> ThriftDynamicValue::makeI16(-32769)),
      'i32' => shape('make' => () ==> ThriftDynamicValue::makeI32(1 << 31)),
      'enum' => shape(
        'make' => () ==> ThriftDynamicValue::makeEnum(
          ThriftTypeSystemTestFixture::typeSystem()
            ->userDefined(ThriftTypeSystemTestFixture::COLOR)
            as ThriftEnumTypeRef,
          1 << 31,
        ),
      ),
    ];
  }

  <<DataProvider('providerOutOfRange')>>
  public function testOutOfRange(
    (function(): IThriftDynamicValue) $make,
  ): void {
    expect($make)->toThrow(nameof ThriftInvalidValueException);
  }

  public static function providerPrimitiveKinds(): dict<string, shape(
    'value' => IThriftDynamicValue,
    'class' => classname<IThriftDynamicValue>,
    'read' => (function(IThriftDynamicValue): mixed),
    'sibling' => (function(IThriftDynamicValue): mixed),
  )> {
    $color = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::COLOR) as ThriftEnumTypeRef;
    return dict[
      'bool' => shape(
        'value' => ThriftDynamicValue::makeBool(true),
        'class' => ThriftDynamicBool::class,
        'read' => $v ==> $v->asBool(),
        'sibling' => $v ==> $v->asByte(),
      ),
      'byte' => shape(
        'value' => ThriftDynamicValue::makeByte(1),
        'class' => ThriftDynamicByte::class,
        'read' => $v ==> $v->asByte(),
        'sibling' => $v ==> $v->asI16(),
      ),
      'i16' => shape(
        'value' => ThriftDynamicValue::makeI16(2),
        'class' => ThriftDynamicI16::class,
        'read' => $v ==> $v->asI16(),
        'sibling' => $v ==> $v->asI32(),
      ),
      'i32' => shape(
        'value' => ThriftDynamicValue::makeI32(3),
        'class' => ThriftDynamicI32::class,
        'read' => $v ==> $v->asI32(),
        'sibling' => $v ==> $v->asEnum(),
      ),
      'i64' => shape(
        'value' => ThriftDynamicValue::makeI64(4),
        'class' => ThriftDynamicI64::class,
        'read' => $v ==> $v->asI64(),
        'sibling' => $v ==> $v->asI32(),
      ),
      'enum' => shape(
        'value' => ThriftDynamicValue::makeEnum($color, 1),
        'class' => ThriftDynamicEnum::class,
        'read' => $v ==> $v->asEnum(),
        'sibling' => $v ==> $v->asI32(),
      ),
      'float' => shape(
        'value' => ThriftDynamicValue::makeFloat(0.5),
        'class' => ThriftDynamicFloat::class,
        'read' => $v ==> $v->asFloat(),
        'sibling' => $v ==> $v->asDouble(),
      ),
      'double' => shape(
        'value' => ThriftDynamicValue::makeDouble(0.1),
        'class' => ThriftDynamicDouble::class,
        'read' => $v ==> $v->asDouble(),
        'sibling' => $v ==> $v->asFloat(),
      ),
      'string' => shape(
        'value' => ThriftDynamicValue::makeString('a'),
        'class' => ThriftDynamicString::class,
        'read' => $v ==> $v->asString(),
        'sibling' => $v ==> $v->asBinary(),
      ),
      'binary' => shape(
        'value' => ThriftDynamicValue::makeBinary('b'),
        'class' => ThriftDynamicBinary::class,
        'read' => $v ==> $v->asBinary(),
        'sibling' => $v ==> $v->asString(),
      ),
    ];
  }

  /**
   * Each kind's class makes its defaults and reads it back from a container,
   * and accessors reject the classes that hold the same Hack type.
   */
  <<DataProvider('providerPrimitiveKinds')>>
  public function testPrimitiveKinds(
    IThriftDynamicValue $value,
    classname<IThriftDynamicValue> $class,
    (function(IThriftDynamicValue): mixed) $read,
    (function(IThriftDynamicValue): mixed) $sibling,
  ): void {
    $type = $value->type();
    expect(ThriftDynamicValue::makeDefault($type))->toBeInstanceOf($class);
    $element = C\onlyx(
      ThriftDynamicValue::makeList(ThriftTypeSystem::listOf($type), vec[$value])
        ->asList()
        ->elements(),
    );
    expect($element)->toBeInstanceOf($class);
    expect($read($element))->toEqual($read($value));
    expect(() ==> $sibling($value))->toThrow(
      nameof ThriftInvalidValueException,
    );
  }

  public function testWrongKind(): void {
    expect(() ==> ThriftDynamicValue::makeI32(1)->asI64())
      ->toThrow(ThriftInvalidValueException::class, 'Value is not an i64');
  }

  public function testEnumKeepsUnknownValues(): void {
    $color = self::color();
    $value = ThriftDynamicValue::makeEnum($color, 7);
    expect($value->asEnum())->toEqual(7);
    expect($value->type()->isEqualIdentityTo($color))->toBeTrue();
  }

  public function testNestedLists(): void {
    $inner = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $outer = ThriftTypeSystem::listOf($inner);
    $value = ThriftDynamicValue::makeList($outer, vec[
      ThriftDynamicValue::makeList($inner, vec[
        ThriftDynamicValue::makeI32(1),
        ThriftDynamicValue::makeI32(2),
      ]),
    ]);
    $elements = C\onlyx($value->asList()->elements())->asList()->elements();
    expect(Vec\map($elements, $e ==> $e->asI32()))->toEqual(vec[1, 2]);
  }

  public function testListRejectsWrongElementType(): void {
    expect(
      () ==> ThriftDynamicValue::makeList(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        vec[ThriftDynamicValue::makeI64(1)],
      ),
    )->toThrow(
      ThriftInvalidValueException::class,
      "Value of type 'i64' doesn't match type 'i32'",
    );
  }

  public function testDefaults(): void {
    expect(ThriftDynamicValue::makeDefault(ThriftTypeSystem::bool())->asBool())
      ->toBeFalse();
    expect(ThriftDynamicValue::makeDefault(self::color())->asEnum())
      ->toEqual(0);
    expect(
      ThriftDynamicValue::makeDefault(ThriftTypeSystem::float())->asFloat(),
    )->toEqual(0.0);
    expect(
      ThriftDynamicValue::makeDefault(ThriftTypeSystem::string())->asString(),
    )->toEqual('');
    expect(
      ThriftDynamicValue::makeDefault(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      )->asList()->elements(),
    )->toEqual(vec[]);
    expect(
      () ==> ThriftDynamicValue::makeDefault(
        ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
      ),
    )->toThrow(
      ThriftInvalidValueException::class,
      "Values of type 'set<i32>' aren't supported yet",
    );
  }

  private static function color(): ThriftEnumTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::COLOR) as ThriftEnumTypeRef;
  }
}
