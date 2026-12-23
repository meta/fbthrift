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
 * Traversal tests ported from C++ `DynamicValueTest`, and tests of
 * `replace`, which C++ doesn't have.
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

  /**
   * Map keys of each declared key type select their entry, enum keys given
   * as an int or as a value.
   */
  public function testMapKeysOfDeclaredTypes(): void {
    $one = ThriftDynamicValue::makeI32(1);
    $level = (new ThriftTypeSystemBuilder())
      ->addType(
        'meta.com/thrift/test/Level',
        ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('LOW', 1),
          ThriftTypeDefinitionHelper::enumValue('HIGH', 2),
        ]),
      )
      ->build()
      ->userDefined('meta.com/thrift/test/Level')
      ->asEnum();
    $high = ThriftDynamicValue::makeEnum($level, 2);
    $cases = vec[
      tuple(
        ThriftTypeSystem::binary(),
        'alice',
        ThriftDynamicValue::makeBinary('alice'),
      ),
      tuple(ThriftTypeSystem::i64(), 42, ThriftDynamicValue::makeI64(42)),
      tuple($level, 2, $high),
      tuple($level, $high, $high),
    ];
    foreach ($cases as list($key_type, $key, $stored_key)) {
      $map_type = ThriftTypeSystem::mapOf($key_type, ThriftTypeSystem::i32());
      $map =
        ThriftDynamicValue::makeMap($map_type, vec[tuple($stored_key, $one)]);
      expect(
        ThriftPathBuilder::forType($map_type)
          ->enterMapValue($key)
          ->path()
          ->traverse($map)
          ?->isEqualTo($one),
      )->toBeTrue();
    }
  }

  public function testReplaceRebuildsTheValuesAlongThePath(): void {
    $users = ThriftPathTestFixture::myStruct()->enterField('users');
    $root_type = ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT)
      as ThriftStructTypeRef;
    $root = ThriftDynamicValue::makeStruct($root_type, dict[
      'users' => ThriftDynamicValue::makeMap(
        $users->currentType() as ThriftMapTypeRef,
        vec[tuple(ThriftDynamicValue::makeString('alice'), self::alice())],
      ),
    ]);
    $replaced = $users->enterMapValue('alice')
      ->enterField('scores')
      ->enterListElement(1)
      ->path()
      ->replace($root, ThriftDynamicValue::makeI32(25));
    $expected = ThriftDynamicValue::makeStruct($root_type, dict[
      'users' => ThriftDynamicValue::makeMap(
        $users->currentType() as ThriftMapTypeRef,
        vec[tuple(
          ThriftDynamicValue::makeString('alice'),
          self::alice()->asStructured()->withField(
            'scores',
            ThriftDynamicValue::makeList(
              ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
              vec[
                ThriftDynamicValue::makeI32(10),
                ThriftDynamicValue::makeI32(25),
              ],
            ),
          ),
        )],
      ),
    ]);
    expect($replaced->isEqualTo($expected))->toBeTrue();
    expect($root->isEqualTo($expected))->toBeFalse();
  }

  public function testReplaceSetsWhatTheLastStepLacks(): void {
    $profile = ThriftPathBuilder::forType(self::profileType());
    $metadata = ThriftDynamicValue::makeAny(
      apache_thrift_type_AnyStruct::withDefaultValues(),
    );
    expect(
      $profile->enterField('metadata')
        ->path()
        ->replace(self::alice(), $metadata)
        ->asStructured()
        ->getField('metadata')
        ?->isEqualTo($metadata),
    )->toBeTrue();

    $choice_type = ThriftPathTestFixture::type(ThriftPathTestFixture::CHOICE)
      as ThriftUnionTypeRef;
    expect(
      ThriftPathBuilder::forType($choice_type)
        ->enterField('text')
        ->path()
        ->replace(
          ThriftDynamicValue::makeDefault($choice_type),
          ThriftDynamicValue::makeString('hi'),
        )
        ->asUnion()
        ->activeField()
        ?->name(),
    )->toEqual('text');

    $map_type =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $map = ThriftPathBuilder::forType($map_type)
      ->enterMapValue(1)
      ->path()
      ->replace(
        ThriftDynamicValue::makeDefault($map_type),
        ThriftDynamicValue::makeI32(10),
      );
    expect($map->asMap()->get(ThriftDynamicValue::makeI32(1))?->asI32())
      ->toEqual(10);
  }

  public function testReplaceKeepsSetElementAndMapKeyPositions(): void {
    $int = (int $i) ==> ThriftDynamicValue::makeI32($i);
    $set_type = ThriftTypeSystem::setOf(ThriftTypeSystem::i32());
    $set = ThriftPathBuilder::forType($set_type)
      ->enterSetElement(1)
      ->path()
      ->replace(
        ThriftDynamicValue::makeSet($set_type, vec[$int(1), $int(2)]),
        $int(3),
      );
    expect(Vec\map($set->asSet()->elements(), $e ==> $e->asI32()))->toEqual(
      vec[3, 2],
    );

    $map_type =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $map = ThriftPathBuilder::forType($map_type)
      ->enterMapKey(1)
      ->path()
      ->replace(
        ThriftDynamicValue::makeMap($map_type, vec[
          tuple($int(1), $int(10)),
          tuple($int(2), $int(20)),
        ]),
        $int(3),
      );
    expect(Vec\map(
      $map->asMap()->entries(),
      $e ==> tuple($e[0]->asI32(), $e[1]->asI32()),
    ))
      ->toEqual(vec[tuple(3, 10), tuple(2, 20)]);
  }

  /**
   * A struct element or key rebuilt by later steps keeps its position, and
   * can't become equal to another element or key.
   */
  public function testReplaceInsideSetElementsAndMapKeys(): void {
    $inner_type = ThriftPathTestFixture::type(ThriftPathTestFixture::INNER2)
      as ThriftStructTypeRef;
    $inner = (int $c) ==> ThriftDynamicValue::makeStruct(
      $inner_type,
      dict['c' => ThriftDynamicValue::makeI32($c)],
    );
    $c_of = (IThriftDynamicValue $v) ==>
      ($v->asStruct()->getField('c') as nonnull)->asI32();
    $set_type = ThriftTypeSystem::setOf($inner_type);
    $set = ThriftDynamicValue::makeSet($set_type, vec[$inner(1), $inner(2)]);
    $in_set = ThriftPathBuilder::forType($set_type)
      ->enterSetElement($inner(1))
      ->enterField('c')
      ->path();
    expect(Vec\map(
      $in_set->replace($set, ThriftDynamicValue::makeI32(3))
        ->asSet()
        ->elements(),
      $c_of,
    ))->toEqual(vec[3, 2]);
    expect(() ==> $in_set->replace($set, ThriftDynamicValue::makeI32(2)))
      ->toThrow(
        nameof ThriftInvalidPathAccessException,
        'replacement set element is already in the set',
      );

    $map_type = ThriftTypeSystem::mapOf($inner_type, ThriftTypeSystem::i32());
    $map = ThriftDynamicValue::makeMap($map_type, vec[
      tuple($inner(1), ThriftDynamicValue::makeI32(10)),
      tuple($inner(2), ThriftDynamicValue::makeI32(20)),
    ]);
    $in_key = ThriftPathBuilder::forType($map_type)
      ->enterMapKey($inner(1))
      ->enterField('c')
      ->path();
    expect(Vec\map(
      $in_key->replace($map, ThriftDynamicValue::makeI32(3))
        ->asMap()
        ->entries(),
      $entry ==> tuple($c_of($entry[0]), $entry[1]->asI32()),
    ))->toEqual(vec[tuple(3, 10), tuple(2, 20)]);
    expect(() ==> $in_key->replace($map, ThriftDynamicValue::makeI32(2)))
      ->toThrow(
        nameof ThriftInvalidPathAccessException,
        'replacement map key is already in the map',
      );
  }

  public function testReplaceAnExistingMapValue(): void {
    $map_type =
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i32());
    $map = ThriftDynamicValue::makeMap($map_type, vec[
      tuple(ThriftDynamicValue::makeI32(1), ThriftDynamicValue::makeI32(10)),
      tuple(ThriftDynamicValue::makeI32(2), ThriftDynamicValue::makeI32(20)),
    ]);
    $replaced = ThriftPathBuilder::forType($map_type)
      ->enterMapValue(1)
      ->path()
      ->replace($map, ThriftDynamicValue::makeI32(11));
    expect(
      Vec\map(
        $replaced->asMap()->entries(),
        $entry ==> tuple($entry[0]->asI32(), $entry[1]->asI32()),
      ),
    )->toEqual(vec[tuple(1, 11), tuple(2, 20)]);
  }

  public function testReplaceWithAnEmptyPathReturnsTheReplacement(): void {
    $replacement = self::alice();
    expect(
      ThriftPathBuilder::forType(self::profileType())
        ->path()
        ->replace(
          ThriftDynamicValue::makeDefault(self::profileType()),
          $replacement,
        ),
    )->toEqual($replacement);
  }

  public static function providerReplaceErrors(): dict<
    string,
    shape('replace' => (function(): mixed), 'message' => string),
  > {
    $profile = ThriftPathBuilder::forType(self::profileType());
    $int = ThriftDynamicValue::makeI32(1);
    return dict[
      'below an unset optional field' => shape(
        'replace' => () ==> $profile->enterField('metadata')
          ->enterAnyType(ThriftTypeSystem::i32())
          ->path()
          ->replace(self::alice(), $int),
        'message' => "nothing to replace at 'UserProfile.metadata'",
      ),
      'list index past the end' => shape(
        'replace' => () ==> $profile->enterField('scores')
          ->enterListElement(2)
          ->path()
          ->replace(self::alice(), $int),
        'message' => "nothing to replace at 'UserProfile.scores[2]'",
      ),
      'missing set element' => shape(
        'replace' => () ==> $profile->enterField('tags')
          ->enterSetElement(8)
          ->path()
          ->replace(self::alice(), $int),
        'message' => "nothing to replace at 'UserProfile.tags{8}'",
      ),
      'root of the wrong type' => shape(
        'replace' => () ==> $profile->enterField('name')
          ->path()
          ->replace(
            ThriftDynamicValue::makeDefault(
              ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT),
            ),
            ThriftDynamicValue::makeString('bob'),
          ),
        'message' =>
          "value type 'MyStruct' does not match root type 'UserProfile'",
      ),
      'replacement of the wrong type' => shape(
        'replace' => () ==> $profile->enterField('name')
          ->path()
          ->replace(self::alice(), $int),
        'message' =>
          "replacement type 'i32' does not match target type 'string'",
      ),
      'missing map key in the last step' => shape(
        'replace' => () ==> ThriftPathTestFixture::myStruct()
          ->enterField('counts')
          ->enterMapKey(9)
          ->path()
          ->replace(
            ThriftDynamicValue::makeDefault(
              ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT),
            ),
            $int,
          ),
        'message' => "nothing to replace at 'MyStruct.counts{9}'",
      ),
      'inactive union field before the last step' => shape(
        'replace' => () ==> ThriftPathBuilder::forType(
          ThriftPathTestFixture::type(ThriftPathTestFixture::WRAPPER),
        )
          ->enterField('numbers')
          ->enterListElement(0)
          ->path()
          ->replace(
            ThriftDynamicValue::makeUnion(
              ThriftPathTestFixture::type(ThriftPathTestFixture::WRAPPER)
                as ThriftUnionTypeRef,
              'text',
              ThriftDynamicValue::makeString('t'),
            ),
            $int,
          ),
        'message' => "nothing to replace at 'Wrapper.numbers'",
      ),
      'any step' => shape(
        'replace' => () ==> ThriftPathBuilder::forType(ThriftTypeSystem::any())
          ->enterAnyType(ThriftTypeSystem::i32())
          ->path()
          ->replace(ThriftDynamicValue::makeAnyOf($int), $int),
        'message' => 'AnyType traversal is not supported',
      ),
      'replacement of a type context type' => shape(
        'replace' => () ==> $profile
          ->enterTypeContext(ThriftTypeSystem::string())
          ->path()
          ->replace(self::alice(), ThriftDynamicValue::makeString('bob')),
        'message' =>
          "replacement type 'string' does not match target type 'UserProfile'",
      ),
    ];
  }

  <<DataProvider('providerReplaceErrors')>>
  public function testReplaceErrors(
    (function(): mixed) $replace,
    string $message,
  ): void {
    expect($replace)->toThrow(
      nameof ThriftInvalidPathAccessException,
      $message,
    );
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
