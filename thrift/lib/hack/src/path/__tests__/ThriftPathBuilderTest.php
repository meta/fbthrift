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
 * Ported from the builder tests of C++ `PathTest`.
 */
<<Oncalls('thrift')>>
final class ThriftPathBuilderTest extends WWWTest {
  use ClassLevelTest;

  public function testInvalidFieldAccess(): void {
    $builder = ThriftPathTestFixture::myStruct();
    expect(() ==> $builder->enterField('nonexistent'))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "field 'nonexistent' does not exist on type 'MyStruct'",
    );
    $score = $builder->enterField('users')
      ->enterMapValue('alice')
      ->enterField('scores')
      ->enterListElement(0);
    expect(() ==> $score->enterField('foo'))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access field 'foo' on non-structured type 'i32'",
    );
  }

  public function testFieldById(): void {
    expect(
      ThriftPathTestFixture::myStruct()->enterField(2)->currentType()->kind(),
    )->toEqual(ThriftTypeRefKind::MAP);
    expect(() ==> ThriftPathTestFixture::myStruct()->enterField(9))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "field '9' does not exist on type 'MyStruct'",
    );
  }

  public function testInvalidContainerAccess(): void {
    $builder = ThriftPathTestFixture::myStruct();
    expect(() ==> $builder->enterListElement(0))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access list element on non-list type 'MyStruct'",
    );
    expect(() ==> $builder->enterSetElement(42))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access set element on non-set type 'MyStruct'",
    );
    expect(() ==> $builder->enterMapKey('key'))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access map key on non-map type 'MyStruct'",
    );
    expect(() ==> $builder->enterMapValue('key'))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access map value on non-map type 'MyStruct'",
    );
    expect(
      () ==> $builder->enterAnyType(
        ThriftPathTestFixture::type(ThriftPathTestFixture::USER_PROFILE),
      ),
    )->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access any type on non-any type 'MyStruct'",
    );
  }

  public function testNegativeListIndex(): void {
    expect(
      () ==> ThriftPathBuilder::forType(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      )->enterListElement(-1),
    )->toThrow(
      nameof ThriftInvalidPathAccessException,
      'list index -1 is negative',
    );
  }

  public static function providerHackSelectors(): dict<string, shape(
    'element' => mixed,
    'expected' => IThriftDynamicValue,
  )> {
    $json5 = ThriftDynamicJson5TestTypes::typeSystem();
    $nested = facebook\thrift\json5\Nested::fromShape(shape('nested' => 'n'));
    $any = ThriftDynamicValue::makeAnyOf(ThriftDynamicValue::makeI32(42));
    return dict[
      'bool' => shape(
        'element' => true,
        'expected' => ThriftDynamicValue::makeBool(true),
      ),
      'byte' =>
        shape('element' => 1, 'expected' => ThriftDynamicValue::makeByte(1)),
      'i16' =>
        shape('element' => 2, 'expected' => ThriftDynamicValue::makeI16(2)),
      'i64' =>
        shape('element' => 3, 'expected' => ThriftDynamicValue::makeI64(3)),
      'float' => shape(
        'element' => 1.5,
        'expected' => ThriftDynamicValue::makeFloat(1.5),
      ),
      'double' => shape(
        'element' => 2.5,
        'expected' => ThriftDynamicValue::makeDouble(2.5),
      ),
      'binary' => shape(
        'element' => 'b',
        'expected' => ThriftDynamicValue::makeBinary('b'),
      ),
      'enum' => shape(
        'element' => 2,
        'expected' => ThriftDynamicValue::makeEnum(
          $json5->userDefined(ThriftDynamicJson5TestTypes::ENUM)
            as ThriftEnumTypeRef,
          2,
        ),
      ),
      'struct' => shape(
        'element' => $nested,
        'expected' => ThriftDynamicBridge::toDynamicValue(
          $json5->userDefined(ThriftDynamicJson5TestTypes::NESTED)
            as ThriftStructTypeRef,
          $nested,
        ),
      ),
      'any' => shape('element' => $any->anyStruct(), 'expected' => $any),
    ];
  }

  /**
   * A Hack value becomes a set element of the set's element type.
   */
  <<DataProvider('providerHackSelectors')>>
  public function testHackSelectors(
    mixed $element,
    IThriftDynamicValue $expected,
  ): void {
    $builder = ThriftPathBuilder::forType(
      ThriftTypeSystem::setOf($expected->type()),
    )->enterSetElement($element);
    expect(
      (C\lastx($builder->path()->components()) as ThriftPathSetElement)
        ->value()
        ->isEqualTo($expected),
    )->toBeTrue();
  }

  /**
   * A float or double key must be a Hack `float`, as C++ requires a value of
   * the key's kind.
   */
  public function testIntIsNotAFloatSelector(): void {
    foreach (
      vec[ThriftTypeSystem::float(), ThriftTypeSystem::double()] as $type
    ) {
      expect(
        () ==> ThriftPathBuilder::forType(ThriftTypeSystem::setOf($type))
          ->enterSetElement(1),
      )->toThrow(
        nameof ThriftInvalidPathAccessException,
        'Dynamic value cannot be converted to target',
      );
    }
  }

  public function testRejectsMismatchedSelectors(): void {
    $i32_keys = ThriftPathBuilder::forType(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::i32(),
        ThriftTypeSystem::string(),
      ),
    );
    expect(
      () ==> $i32_keys->enterMapValue(ThriftDynamicValue::makeString('42')),
    )->toThrow(
      nameof ThriftInvalidPathAccessException,
      'DynamicValue type does not match target',
    );
    $string_keys = ThriftPathBuilder::forType(
      ThriftTypeSystem::mapOf(
        ThriftTypeSystem::string(),
        ThriftTypeSystem::string(),
      ),
    );
    expect(() ==> $string_keys->enterMapValue(42))->toThrow(
      nameof ThriftInvalidPathAccessException,
      'Dynamic value cannot be converted to target',
    );
  }

  public function testAnyType(): void {
    $metadata = ThriftPathTestFixture::myStruct()
      ->enterField('users')
      ->enterMapValue('alice')
      ->enterField('metadata');
    expect($metadata->currentType()->kind())->toEqual(ThriftTypeRefKind::ANY);
    $profile = $metadata->enterAnyType(
      ThriftPathTestFixture::type(ThriftPathTestFixture::USER_PROFILE),
    );
    expect($profile->currentType()->kind())->toEqual(ThriftTypeRefKind::STRUCT);
    expect($profile->enterField('name')->currentType()->kind())
      ->toEqual(ThriftTypeRefKind::STRING);
    expect(
      $profile->enterField('scores')
        ->enterListElement(0)
        ->currentType()
        ->kind(),
    )->toEqual(ThriftTypeRefKind::I32);
    expect(() ==> $profile->enterField('nonexistent'))
      ->toThrow(nameof ThriftInvalidPathAccessException);
    expect($metadata->currentType()->kind())->toEqual(ThriftTypeRefKind::ANY);
  }

  public function testCurrentType(): void {
    $root = ThriftPathTestFixture::myStruct();
    $users = $root->enterField('users');
    $alice = $users->enterMapValue('alice');
    $scores = $alice->enterField('scores');
    $score = $scores->enterListElement(0);
    expect(Vec\map(
      vec[$root, $users, $alice, $scores, $score],
      $b ==> $b->currentType()->kind(),
    ))->toEqual(vec[
      ThriftTypeRefKind::STRUCT,
      ThriftTypeRefKind::MAP,
      ThriftTypeRefKind::STRUCT,
      ThriftTypeRefKind::LIST,
      ThriftTypeRefKind::I32,
    ]);
  }

  public function testTypeContextAddsNoStep(): void {
    $context = ThriftPathTestFixture::myStruct()->enterTypeContext(
      ThriftPathTestFixture::type(ThriftPathTestFixture::ROOT),
    );
    expect($context->path()->components())->toEqual(vec[]);
    expect($context->enterField('a')->currentType()->kind())
      ->toEqual(ThriftTypeRefKind::STRUCT);
  }

  /**
   * A key of an opaque alias type is the value its target takes, as C++
   * `toDynamicValue` converts it.
   */
  public function testOpaqueAliasKeys(): void {
    $id = ThriftPathTestFixture::type(ThriftPathTestFixture::ID)
      as ThriftOpaqueAliasTypeRef;
    $names = ThriftPathBuilder::forType(
      ThriftTypeSystem::mapOf($id, ThriftTypeSystem::string()),
    );
    expect(
      (
        C\lastx($names->enterMapValue(7)->path()->components())
          as ThriftPathMapValue
      )
        ->key()
        ->isEqualTo(
          ThriftDynamicValue::makeOpaqueAlias(
            $id,
            ThriftDynamicValue::makeI64(7),
          ),
        ),
    )->toBeTrue();
    expect(() ==> $names->enterMapValue('7'))->toThrow(
      nameof ThriftInvalidPathAccessException,
      'Dynamic value cannot be converted to target',
    );
    $list_alias = ThriftPathTestFixture::type(ThriftPathTestFixture::LIST_ALIAS)
      as ThriftOpaqueAliasTypeRef;
    $element = ThriftPathBuilder::forType(ThriftTypeSystem::setOf($list_alias))
      ->enterSetElement(vec[1])
      ->path()
      ->components()
      |> C\onlyx($$) as ThriftPathSetElement;
    expect(
      $element->value()->isEqualTo(
        ThriftDynamicValue::makeOpaqueAlias(
          $list_alias,
          ThriftDynamicBridge::toDynamicValueOf(
            $list_alias->targetType(),
            vec[1],
          ),
        ),
      ),
    )->toBeTrue();
  }

  public function testContainerKeys(): void {
    $i32s = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $element = ThriftPathBuilder::forType(ThriftTypeSystem::setOf($i32s))
      ->enterSetElement(vec[1, 2])
      ->path()
      ->components()
      |> C\onlyx($$) as ThriftPathSetElement;
    expect(
      $element->value()
        ->isEqualTo(ThriftDynamicBridge::toDynamicValueOf($i32s, vec[1, 2])),
    )->toBeTrue();
    $tags = ThriftTypeSystem::setOf(ThriftTypeSystem::string());
    $by_tags = ThriftPathBuilder::forType(
      ThriftTypeSystem::mapOf($tags, ThriftTypeSystem::i32()),
    );
    $key = $by_tags->enterMapKey(keyset['a'])->path()->components()
      |> C\onlyx($$) as ThriftPathMapKey;
    expect(
      $key->key()
        ->isEqualTo(ThriftDynamicBridge::toDynamicValueOf($tags, keyset['a'])),
    )->toBeTrue();
    expect(() ==> $by_tags->enterMapValue(vec['a']))->toThrow(
      nameof ThriftInvalidPathAccessException,
      'Dynamic value cannot be converted to target',
    );
  }

  public function testKeysBecomeValuesOfTheKeyType(): void {
    $alice = ThriftPathTestFixture::myStruct()
      ->enterField('users')
      ->enterMapValue('alice');
    $component = C\lastx($alice->path()->components()) as ThriftPathMapValue;
    expect($component->key()->asString())->toEqual('alice');
    $count = ThriftPathTestFixture::myStruct()
      ->enterField('counts')
      ->enterMapKey(7);
    expect(
      (C\lastx($count->path()->components()) as ThriftPathMapKey)->key()
        ->asI32(),
    )
      ->toEqual(7);
    $e = expect(
      () ==> ThriftPathTestFixture::myStruct()
        ->enterField('counts')
        ->enterMapKey(1 << 40),
    )->toThrow(
      nameof ThriftInvalidPathAccessException,
      'Value 1099511627776 is out of range for i32',
    );
    expect($e->getPrevious())->toBeInstanceOf(
      nameof ThriftInvalidValueException,
    );
  }
}
