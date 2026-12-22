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
 * Ported from C++ `AccumulatingTypeSystemTest`.
 */
<<Oncalls('thrift')>>
final class ThriftAccumulatingTypeSystemTest extends WWWTest {
  use ClassLevelTest;

  const string A = 'meta.com/thrift/test/A';
  const string B = 'meta.com/thrift/test/B';

  public function testDisjointBatchesAccumulate(): void {
    $types = new ThriftAccumulatingTypeSystem();
    expect($types->isEmpty())->toBeTrue();
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(
      dict[self::A => ThriftTypeDefinitionHelper::struct(vec[])],
    ));
    $types->addTypes(ThriftTypeSystemTestFixture::serialized());
    expect(Keyset\sort($types->getKnownUris() ?? keyset[]))->toEqual(
      Keyset\sort(keyset[
        self::A,
        ThriftTypeSystemTestFixture::POINT,
        ThriftTypeSystemTestFixture::SHAPE,
        ThriftTypeSystemTestFixture::COLOR,
        ThriftTypeSystemTestFixture::USER_ID,
      ]),
    );
    expect($types->size())->toEqual(5);
  }

  public function testEqualDefinitionsAreDeduplicated(): void {
    $types = new ThriftAccumulatingTypeSystem();
    $types->addTypes(ThriftTypeSystemTestFixture::serialized());
    $types->addTypes(ThriftTypeSystemTestFixture::serialized());
    expect($types->size())->toEqual(4);
  }

  public function testConflictThrowsAndLeavesStateUnchanged(): void {
    $types = new ThriftAccumulatingTypeSystem();
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(
      dict[self::A => ThriftTypeDefinitionHelper::struct(vec[])],
    ));
    $conflict = ThriftTypeSystemTestFixture::serializableOf(dict[
      self::A =>
        ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'x')]),
      self::B => ThriftTypeDefinitionHelper::struct(vec[]),
    ]);
    $e = expect(() ==> $types->addTypes($conflict))->toThrow(
      nameof ThriftTypeSystemMergeConflictException,
      "Conflicting definitions for URI '".self::A."' during TypeSystem merge",
    );
    expect($e->uri())->toEqual(self::A);
    expect($types->getKnownUris())->toEqual(keyset[self::A]);
  }

  public function testTakeFirstKeepsTheFirstDefinition(): void {
    $types = new ThriftAccumulatingTypeSystem(
      resolution=ThriftTypeSystemMergeResolution::TAKE_FIRST,
    );
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(
      dict[self::A => ThriftTypeDefinitionHelper::struct(vec[])],
    ));
    $types->addTypes(
      ThriftTypeSystemTestFixture::serializableOf(dict[
        self::A =>
          ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'x')]),
      ]),
    );
    expect($types->userDefined(self::A)->asStruct()->fields())
      ->toBeEmpty();
  }

  /**
   * As in C++, only a new type's definition is checked: one that repeats a
   * URI is compared and dropped.
   */
  public function testRepeatedUriIsNotChecked(): void {
    $types = new ThriftAccumulatingTypeSystem(
      resolution=ThriftTypeSystemMergeResolution::TAKE_FIRST,
    );
    $types->addTypes(
      ThriftTypeSystemTestFixture::serializableOf(dict[
        self::A =>
          ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'x')]),
      ]),
    );
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
      self::A => ThriftTypeDefinitionHelper::struct(vec[
        self::i32Field(1, 'x'),
        self::i32Field(1, 'y'),
      ]),
    ]));
    expect($types->userDefined(self::A)->asStruct()->fields())
      ->toHaveCount(1);
  }

  public function testStructuralModeIgnoresAnnotations(): void {
    $types = new ThriftAccumulatingTypeSystem(
      digest_mode=ThriftTypeSystemDigestMode::STRUCTURAL,
    );
    $types->addTypes(ThriftTypeSystemTestFixture::serialized());
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
      ThriftTypeSystemTestFixture::USER_ID =>
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::i32(),
          annotations=dict[
            ThriftTypeSystemTestFixture::POINT =>
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('fieldSetDatum' => dict[]),
              ),
          ],
        ),
    ]));
    expect($types->size())->toEqual(4);
  }

  public function testTerseFieldWithCustomDefaultIsRejected(): void {
    $types = new ThriftAccumulatingTypeSystem();
    expect(
      () ==> $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
        self::A => ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='a',
            presence=facebook\thrift\type_system\PresenceQualifier::TERSE,
            type_id=ThriftTypeIds::i32(),
            custom_default=facebook\thrift\type_system\SerializableRecord::fromShape(
              shape('int32Datum' => 42),
            ),
          ),
        ]),
      ])),
    )->toThrow(nameof ThriftInvalidTypeException);
    expect($types->isEmpty())->toBeTrue();
  }

  public function testStructuralModeSeesFieldNames(): void {
    $types = new ThriftAccumulatingTypeSystem(
      digest_mode=ThriftTypeSystemDigestMode::STRUCTURAL,
    );
    $types->addTypes(
      ThriftTypeSystemTestFixture::serializableOf(dict[
        self::A =>
          ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'a')]),
      ]),
    );
    expect(
      () ==> $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
        self::A => ThriftTypeDefinitionHelper::struct(
          vec[self::i32Field(1, 'different_name')],
        ),
      ])),
    )->toThrow(nameof ThriftTypeSystemMergeConflictException);
  }

  /**
   * A base type is compared in the type system's mode, as a type it holds
   * itself is.
   */
  public function testBaseTypesAreComparedInTheSameMode(): void {
    $annotated = ThriftTypeSystemTestFixture::serializableOf(dict[
      ThriftTypeSystemTestFixture::USER_ID =>
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::i32(),
          annotations=dict[
            ThriftTypeSystemTestFixture::POINT =>
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('fieldSetDatum' => dict[]),
              ),
          ],
        ),
    ]);
    $structural = new ThriftAccumulatingTypeSystem(
      digest_mode=ThriftTypeSystemDigestMode::STRUCTURAL,
      base=ThriftTypeSystemTestFixture::typeSystem(),
    );
    $structural->addTypes($annotated);
    expect($structural->size())->toEqual(0);
    $full = new ThriftAccumulatingTypeSystem(
      base=ThriftTypeSystemTestFixture::typeSystem(),
    );
    expect(() ==> $full->addTypes($annotated))->toThrow(
      nameof ThriftTypeSystemMergeConflictException,
      "Conflicting definitions for URI '".
      ThriftTypeSystemTestFixture::USER_ID.
      "' during TypeSystem merge",
    );
  }

  public function testUnresolvableReferenceLeavesStateUnchanged(): void {
    $types = new ThriftAccumulatingTypeSystem();
    expect(
      () ==> $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
        self::A => ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='b',
            presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
            type_id=ThriftTypeIds::uri(self::B),
          ),
        ]),
      ])),
    )->toThrow(nameof ThriftInvalidTypeException);
    expect($types->isEmpty())->toBeTrue();
  }

  public function testTypesStayValidAcrossBatches(): void {
    $types = new ThriftAccumulatingTypeSystem();
    expect($types->getUserDefinedType(self::A))->toBeNull();
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(
      dict[self::A => ThriftTypeDefinitionHelper::struct(vec[])],
    ));
    $a = $types->userDefined(self::A);
    $types->addTypes(ThriftTypeSystemTestFixture::serialized());
    expect($types->userDefined(self::A))->toEqual($a);
  }

  public function testNewTypesMayReferEarlierAndBaseTypes(): void {
    $types = new ThriftAccumulatingTypeSystem(
      base=ThriftTypeSystemTestFixture::typeSystem(),
    );
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
      self::A => ThriftTypeDefinitionHelper::struct(vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='point',
          presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
          type_id=ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT),
        ),
      ]),
    ]));
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
      self::B => ThriftTypeDefinitionHelper::struct(vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='a',
          presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
          type_id=ThriftTypeIds::uri(self::A),
        ),
      ]),
    ]));
    $types->addTypes(ThriftTypeSystemTestFixture::serialized());
    expect($types->size())->toEqual(2);
    expect(
      $types->userDefined(self::B)
        ->asStruct()
        ->atId(1)
        ->type()
        ->isEqualIdentityTo($types->userDefined(self::A)),
    )->toBeTrue();
  }

  public function testCopiesFromAnotherTypeSystem(): void {
    $source = ThriftTypeSystemTestFixture::typeSystem();
    $one = new ThriftAccumulatingTypeSystem();
    $one->addTypeFrom(
      $source,
      $source->userDefined(ThriftTypeSystemTestFixture::POINT),
    );
    expect(Keyset\sort($one->getKnownUris() ?? keyset[]))->toEqual(keyset[
      ThriftTypeSystemTestFixture::COLOR,
      ThriftTypeSystemTestFixture::POINT,
    ]);
    $all = new ThriftAccumulatingTypeSystem();
    $all->addTypesFrom($source);
    expect(Keyset\sort($all->getKnownUris() ?? keyset[]))
      ->toEqual(Keyset\sort($source->getKnownUris() ?? keyset[]));
  }

  public function testSourceInfoIsKeptAndMustBeUnique(): void {
    $types = new ThriftAccumulatingTypeSystem();
    $types->addType(
      self::A,
      facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
        shape(
          'definition' => ThriftTypeDefinitionHelper::struct(vec[]),
          'sourceInfo' =>
            ThriftTypeDefinitionHelper::sourceInfo('file://a.thrift', 'A'),
        ),
      ),
    );
    expect(
      $types->getUserDefinedTypeBySourceIdentifier(
        shape('location' => 'file://a.thrift', 'name' => 'A'),
      )
        ?->uri(),
    )->toEqual(self::A);
    expect(
      () ==> $types->addType(
        self::B,
        facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
          shape(
            'definition' =>
              ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'x')]),
            'sourceInfo' =>
              ThriftTypeDefinitionHelper::sourceInfo('file://a.thrift', 'A'),
          ),
        ),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Duplicate source identifier name 'A' at location 'file://a.thrift'",
    );
  }

  public function testDuplicateSourceIdentifierLeavesStateUnchanged(): void {
    $entry =
      facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
        shape(
          'definition' =>
            ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'a')]),
          'sourceInfo' => ThriftTypeDefinitionHelper::sourceInfo('loc', 'Dup'),
        ),
      );
    $types = new ThriftAccumulatingTypeSystem();
    expect(
      () ==> $types->addTypes(
        facebook\thrift\type_system\SerializableTypeSystem::fromShape(
          shape('types' => dict[self::A => $entry, self::B => $entry]),
        ),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Duplicate source identifier name 'Dup' at location 'loc'",
    );
    expect($types->size())->toEqual(0);
    expect($types->getUserDefinedTypesAtLocation('loc'))->toBeEmpty();
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
      self::A =>
        ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'a')]),
    ]));
    expect($types->size())->toEqual(1);
  }

  public function testCopyKeepsSourceInfo(): void {
    $source = (new ThriftTypeSystemBuilder())
      ->addType(
        self::A,
        ThriftTypeDefinitionHelper::struct(vec[self::i32Field(1, 'a')]),
        ThriftTypeDefinitionHelper::sourceInfo('a.thrift', 'A'),
      )
      ->build();
    $types = new ThriftAccumulatingTypeSystem();
    $types->addTypesFrom($source);
    $identifier = shape('location' => 'a.thrift', 'name' => 'A');
    expect($types->getUserDefinedTypeBySourceIdentifier($identifier)?->uri())
      ->toEqual(self::A);
    expect(
      $types->getSourceIdentifierForUserDefinedType(
        $types->userDefined(self::A),
      ),
    )->toEqual($identifier);
  }

  public function testBaseTypeWithTheSameSourceIdentifierIsShadowed(): void {
    $identifier = shape('location' => 'a.thrift', 'name' => 'A');
    $base = (new ThriftTypeSystemBuilder())
      ->addType(
        self::A,
        ThriftTypeDefinitionHelper::struct(vec[]),
        ThriftTypeDefinitionHelper::sourceInfo('a.thrift', 'A'),
      )
      ->build();
    $types = new ThriftAccumulatingTypeSystem(base=$base);
    $types->addType(
      self::B,
      facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
        shape(
          'definition' => ThriftTypeDefinitionHelper::struct(vec[]),
          'sourceInfo' =>
            ThriftTypeDefinitionHelper::sourceInfo('a.thrift', 'A'),
        ),
      ),
    );
    expect($types->getUserDefinedTypeBySourceIdentifier($identifier)?->uri())
      ->toEqual(self::B);
  }

  public function testEntryWithoutDefinitionIsRejected(): void {
    $types = new ThriftAccumulatingTypeSystem();
    expect(
      () ==> $types->addType(
        self::A,
        facebook\thrift\type_system\SerializableTypeDefinitionEntry::withDefaultValues(),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      'Invalid SerializableTypeDefinition::Type: __EMPTY__',
    );
    expect($types->isEmpty())->toBeTrue();
  }

  public function testTakeFirstKeepsTheBaseDefinition(): void {
    $types = new ThriftAccumulatingTypeSystem(
      resolution=ThriftTypeSystemMergeResolution::TAKE_FIRST,
      base=ThriftTypeSystemTestFixture::typeSystem(),
    );
    $types->addTypes(ThriftTypeSystemTestFixture::serializableOf(dict[
      ThriftTypeSystemTestFixture::USER_ID =>
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i64()),
    ]));
    expect($types->size())->toEqual(0);
    expect(
      $types->userDefined(ThriftTypeSystemTestFixture::USER_ID)
        ->asOpaqueAlias()
        ->targetType()
        ->isEqualIdentityTo(ThriftTypeSystem::i32()),
    )->toBeTrue();
  }

  private static function i32Field(
    int $id,
    string $name,
  ): facebook\thrift\type_system\SerializableFieldDefinition {
    return ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
      type_id=ThriftTypeIds::i32(),
    );
  }
}
