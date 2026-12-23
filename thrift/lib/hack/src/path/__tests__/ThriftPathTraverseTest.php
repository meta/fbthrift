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
 * Ported from the traversal tests of C++ `DynamicValueTest`.
 */
<<Oncalls('thrift')>>
final class ThriftPathTraverseTest extends WWWTest {
  use ClassLevelTest;

  public function testStructFields(): void {
    $root_type = ThriftPathTestFixture::type(ThriftPathTestFixture::ROOT)
      as ThriftStructTypeRef;
    $inner2 = ThriftDynamicValue::makeStruct(
      ThriftPathTestFixture::type(ThriftPathTestFixture::INNER2)
        as ThriftStructTypeRef,
      dict['c' => ThriftDynamicValue::makeI32(42)],
    );
    $root = ThriftDynamicValue::makeStruct($root_type, dict[
      'a' => ThriftDynamicValue::makeStruct(
        ThriftPathTestFixture::type(ThriftPathTestFixture::INNER1)
          as ThriftStructTypeRef,
        dict['b' => $inner2],
      ),
    ]);
    $path = ThriftPathBuilder::forType($root_type)
      ->enterField('a')
      ->enterField('b')
      ->enterField('c')
      ->path();
    expect($path->traverse($root)?->asI32())->toEqual(42);
  }

  public function testUnsetOptionalFieldSelectsNothing(): void {
    $path = ThriftPathBuilder::forType(self::profileType())
      ->enterField('metadata')
      ->path();
    expect($path->traverse(self::alice()))->toBeNull();
  }

  public function testListElements(): void {
    $scores = ThriftPathBuilder::forType(self::profileType())
      ->enterField('scores');
    expect(
      $scores->enterListElement(1)->path()->traverse(self::alice())?->asI32(),
    )->toEqual(20);
    expect($scores->enterListElement(99)->path()->traverse(self::alice()))
      ->toBeNull();
  }

  public function testMapValuesAndKeys(): void {
    $users = ThriftPathTestFixture::myStruct()->enterField('users');
    $value = ThriftDynamicValue::makeStruct(
      ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT)
        as ThriftStructTypeRef,
      dict[
        'users' => ThriftDynamicValue::makeMap(
          $users->currentType() as ThriftMapTypeRef,
          vec[tuple(ThriftDynamicValue::makeString('alice'), self::alice())],
        ),
      ],
    );
    expect(
      $users->enterMapValue('alice')
        ->enterField('name')
        ->path()
        ->traverse($value)
        ?->asString(),
    )->toEqual('alice');
    expect($users->enterMapValue('bob')->path()->traverse($value))
      ->toBeNull();
    expect($users->enterMapKey('alice')->path()->traverse($value)?->asString())
      ->toEqual('alice');
    expect($users->enterMapKey('bob')->path()->traverse($value))->toBeNull();
  }

  public function testSetElements(): void {
    $tags = ThriftPathBuilder::forType(self::profileType())->enterField('tags');
    expect($tags->enterSetElement(7)->path()->traverse(self::alice())?->asI32())
      ->toEqual(7);
    expect($tags->enterSetElement(8)->path()->traverse(self::alice()))
      ->toBeNull();
  }

  public function testUnionFields(): void {
    $choice_type = ThriftPathTestFixture::type(ThriftPathTestFixture::CHOICE)
      as ThriftUnionTypeRef;
    $choice = ThriftDynamicValue::makeUnion(
      $choice_type,
      'number',
      ThriftDynamicValue::makeI32(42),
    );
    $root = ThriftPathBuilder::forType($choice_type);
    expect($root->enterField('number')->path()->traverse($choice)?->asI32())
      ->toEqual(42);
    expect($root->enterField('text')->path()->traverse($choice))->toBeNull();
  }

  public function testEmptyPathSelectsTheValue(): void {
    $value = ThriftDynamicValue::makeI32(42);
    expect(
      ThriftPathBuilder::forType(ThriftTypeSystem::i32())
        ->path()
        ->traverse($value),
    )->toEqual($value);
  }

  public function testKeyMustFitTheContainer(): void {
    $wide_keys = ThriftPathBuilder::forType(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i64(), ThriftTypeSystem::i32()),
    )
      ->enterMapValue(42)
      ->path();
    $narrow_map = ThriftDynamicValue::makeDefault(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32()),
    );
    expect(() ==> $wide_keys->traverse($narrow_map))->toThrow(
      nameof ThriftInvalidPathAccessException,
      "selector type 'i64' does not match container type 'i32'",
    );
  }

  public function testFieldOfAnotherStruct(): void {
    expect(
      () ==> ThriftPathBuilder::forType(self::profileType())
        ->enterField('name')
        ->path()
        ->traverse(ThriftDynamicValue::makeDefault(
          ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT),
        )),
    )->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access field 'name' of 'UserProfile' on type 'MyStruct'",
    );
  }

  public static function providerStepsOnAnotherKind(): dict<string, shape(
    'path' => ThriftPathBuilder,
    'message' => string,
  )> {
    return dict[
      'field' => shape(
        'path' => ThriftPathBuilder::forType(self::profileType())
          ->enterField('name'),
        'message' => "cannot access field on non-structured type 'i32'",
      ),
      'list element' => shape(
        'path' => ThriftPathBuilder::forType(
          ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        )->enterListElement(0),
        'message' => "cannot access list element on non-list type 'i32'",
      ),
      'set element' => shape(
        'path' => ThriftPathBuilder::forType(
          ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
        )->enterSetElement(1),
        'message' => "cannot access set element on non-set type 'i32'",
      ),
      'map key' => shape(
        'path' => ThriftPathBuilder::forType(ThriftTypeSystem::mapOf(
          ThriftTypeSystem::i32(),
          ThriftTypeSystem::string(),
        ))->enterMapKey(1),
        'message' => "cannot access map key on non-map type 'i32'",
      ),
      'map value' => shape(
        'path' => ThriftPathBuilder::forType(ThriftTypeSystem::mapOf(
          ThriftTypeSystem::i32(),
          ThriftTypeSystem::string(),
        ))->enterMapValue(1),
        'message' => "cannot access map value on non-map type 'i32'",
      ),
    ];
  }

  /**
   * As in C++, the value isn't checked against the root type; each step
   * checks the value it reaches.
   */
  <<DataProvider('providerStepsOnAnotherKind')>>
  public function testStepOnAnotherKind(
    ThriftPathBuilder $path,
    string $message,
  ): void {
    expect(() ==> $path->path()->traverse(ThriftDynamicValue::makeI32(1)))
      ->toThrow(nameof ThriftInvalidPathAccessException, $message);
  }

  /**
   * A parsed path steps into an opaque alias of a container, but an alias
   * value isn't a container, as in C++.
   */
  public function testAliasValueIsNotAContainer(): void {
    $alias = ThriftPathTestFixture::type(ThriftPathTestFixture::LIST_ALIAS)
      as ThriftOpaqueAliasTypeRef;
    expect(
      () ==> ThriftPathBuilder::fromString(
        ThriftPathTestFixture::typeSystem(),
        $alias,
        'IntList[0]',
      )
        ->path()
        ->traverse(ThriftDynamicValue::makeDefault($alias)),
    )->toThrow(
      nameof ThriftInvalidPathAccessException,
      "cannot access list element on non-list type 'IntList'",
    );
  }

  public function testAnyStepsAreNotFollowed(): void {
    $path = ThriftPathBuilder::forType(ThriftTypeSystem::any())
      ->enterAnyType(ThriftTypeSystem::i32())
      ->path();
    expect(() ==> $path->traverse(ThriftDynamicValue::makeI32(1)))->toThrow(
      nameof ThriftInvalidPathAccessException,
      'AnyType traversal is not supported',
    );
  }

  public function testKeyStepsSelectTheStoredValue(): void {
    $set_type = ThriftTypeSystem::setOf(ThriftTypeSystem::double());
    $element = ThriftPathBuilder::forType($set_type)
      ->enterSetElement((float)'-0')
      ->path()
      ->traverse(ThriftDynamicValue::makeSet(
        $set_type,
        vec[ThriftDynamicValue::makeDouble(0.0)],
      ));
    expect((string)($element?->asDouble() ?? 1.0))->toEqual('0');

    $map_type = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::double(),
      ThriftTypeSystem::i32(),
    );
    $key = ThriftPathBuilder::forType($map_type)
      ->enterMapKey((float)'-0')
      ->path()
      ->traverse(ThriftDynamicValue::makeMap($map_type, vec[
        tuple(
          ThriftDynamicValue::makeDouble(0.0),
          ThriftDynamicValue::makeI32(1),
        ),
      ]));
    expect((string)($key?->asDouble() ?? 1.0))->toEqual('0');
  }

  /**
   * Looks up a map value by passing the underlying Hack int for an opaque
   * i64 alias key.
   */
  public function testOpaqueAliasMapKey(): void {
    $id = ThriftPathTestFixture::type(ThriftPathTestFixture::ID)
      as ThriftOpaqueAliasTypeRef;
    $map_type = ThriftTypeSystem::mapOf($id, ThriftTypeSystem::i32());
    $one = ThriftDynamicValue::makeI32(1);
    $map = ThriftDynamicValue::makeMap($map_type, vec[tuple(
      ThriftDynamicValue::makeOpaqueAlias($id, ThriftDynamicValue::makeI64(42)),
      $one,
    )]);
    expect(
      ThriftPathBuilder::forType($map_type)
        ->enterMapValue(42)
        ->path()
        ->traverse($map)
        ?->isEqualTo($one),
    )->toBeTrue();
  }

  private static function profileType(): ThriftStructTypeRef {
    return ThriftPathTestFixture::type(ThriftPathTestFixture::USER_PROFILE)
      as ThriftStructTypeRef;
  }

  /**
   * `{name: "alice", scores: [10, 20], tags: {7}}`
   */
  private static function alice(): IThriftDynamicValue {
    $type = self::profileType();
    return ThriftDynamicValue::makeStruct($type, dict[
      'name' => ThriftDynamicValue::makeString('alice'),
      'scores' => ThriftDynamicValue::makeList(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        vec[ThriftDynamicValue::makeI32(10), ThriftDynamicValue::makeI32(20)],
      ),
      'tags' => ThriftDynamicValue::makeSet(
        ThriftTypeSystem::setOf(ThriftTypeSystem::i32()),
        vec[ThriftDynamicValue::makeI32(7)],
      ),
    ]);
  }
}
