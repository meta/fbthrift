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
 * Digests within Hack, and against C++'s `digest_expected_values.thrift`.
 */
<<Oncalls('thrift')>>
final class ThriftTypeSystemHasherTest extends WWWTest {
  use ClassLevelTest;

  public function testTypesAndTheirDefinitionsDigestAlike(): void {
    $hasher = new ThriftTypeSystemHasher();
    $serialized = ThriftTypeSystemTestFixture::serialized();
    $types = ThriftTypeSystemTestFixture::typeSystem();
    expect($hasher->digestTypeSystem($types))
      ->toEqual($hasher->digestSerializableTypeSystem($serialized));
    expect(Dict\map_with_key(
      $serialized->types,
      ($uri, $_) ==> $hasher->digestTypeByUri($types, $uri),
    ))->toEqual(Dict\map(
      $serialized->types,
      $entry ==> $hasher->digestDefinition(
        $entry->definition ??
          facebook\thrift\type_system\SerializableTypeDefinition::withDefaultValues(),
      ),
    ));
    expect(() ==> $hasher->digestTypeByUri($types, 'meta.com/test/Missing'))
      ->toThrow(
        nameof ThriftInvalidTypeException,
        "Type with URI 'meta.com/test/Missing' is not defined in this TypeSystem.",
      );
  }

  public function testOrderDoesNotMatter(): void {
    $hasher = new ThriftTypeSystemHasher();
    $serialized = ThriftTypeSystemTestFixture::serialized();
    $reversed = facebook\thrift\type_system\SerializableTypeSystem::fromShape(
      shape('types' => Dict\reverse($serialized->types)),
    );
    expect($hasher->digestSerializableTypeSystem($reversed))
      ->toEqual($hasher->digestSerializableTypeSystem($serialized));

    $ints = (vec<int> $values) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(shape(
        'setDatum' => Vec\map(
          $values,
          $i ==> facebook\thrift\type_system\SerializableRecord::fromShape(
            shape('int32Datum' => $i),
          ),
        ),
      ));
    expect($hasher->digestDefinition(self::note(dict['a' => $ints(vec[1, 2])])))
      ->toEqual(
        $hasher->digestDefinition(self::note(dict['a' => $ints(vec[2, 1])])),
      );

    $int = (int $i) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('int32Datum' => $i),
      );
    $map = (vec<(int, int)> $entries) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(shape(
        'mapDatum' => Vec\map(
          $entries,
          $entry ==>
            facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
              shape('key' => $int($entry[0]), 'value' => $int($entry[1])),
            ),
        ),
      ));
    $forward = $hasher->digestDefinition(
      self::note(dict['a' => $map(vec[tuple(1, 10), tuple(2, 20)])]),
    );
    expect(
      $hasher->digestDefinition(
        self::note(dict['a' => $map(vec[tuple(2, 20), tuple(1, 10)])]),
      ),
    )->toEqual($forward);
    expect(
      $hasher->digestDefinition(
        self::note(dict['a' => $map(vec[tuple(1, 20), tuple(2, 10)])]),
      ),
    )->toNotEqual($forward);
  }

  public function testStructuralDigestIgnoresAnnotations(): void {
    $plain = self::note(dict[]);
    $annotated = self::note(dict[
      'b' => facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('boolDatum' => true),
      ),
    ]);
    $full = new ThriftTypeSystemHasher();
    $structural =
      new ThriftTypeSystemHasher(ThriftTypeSystemDigestMode::STRUCTURAL);
    expect($full->digestDefinition($annotated))
      ->toNotEqual($full->digestDefinition($plain));
    expect($structural->digestDefinition($annotated))
      ->toEqual($structural->digestDefinition($plain));
  }

  public function testStructuralDigestIgnoresCustomDefaultsOnly(): void {
    $field = (
      facebook\thrift\type_system\TypeId $type,
      ?facebook\thrift\type_system\SerializableRecord $default,
    ) ==> ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=1,
        name='n',
        presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        type_id=$type,
        custom_default=$default,
      ),
    ]);
    $seven = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => 7),
    );
    $structural =
      new ThriftTypeSystemHasher(ThriftTypeSystemDigestMode::STRUCTURAL);
    expect($structural->digestDefinition($field(ThriftTypeIds::i32(), $seven)))
      ->toEqual(
        $structural->digestDefinition($field(ThriftTypeIds::i32(), null)),
      );
    expect($structural->digestDefinition($field(ThriftTypeIds::i32(), null)))
      ->toNotEqual(
        $structural->digestDefinition($field(ThriftTypeIds::i64(), null)),
      );
  }

  /**
   * As in C++, the first of fields with the same id counts.
   */
  public function testFirstOfRepeatedFieldIds(): void {
    $field = (string $name) ==> ThriftTypeDefinitionHelper::field(
      id=1,
      name=$name,
      presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
      type_id=ThriftTypeIds::i32(),
    );
    $hasher = new ThriftTypeSystemHasher();
    expect(
      $hasher->digestDefinition(
        ThriftTypeDefinitionHelper::struct(vec[$field('a'), $field('b')]),
      ),
    )->toEqual(
      $hasher->digestDefinition(ThriftTypeDefinitionHelper::struct(vec[
        $field('a'),
      ])),
    );
  }

  public function testTypeIdsDigestByStructure(): void {
    $hasher = new ThriftTypeSystemHasher();
    expect($hasher->digestTypeId(ThriftTypeIds::list(ThriftTypeIds::i32())))
      ->toNotEqual(
        $hasher->digestTypeId(ThriftTypeIds::list(ThriftTypeIds::i64())),
      );
    expect($hasher->digestTypeId(ThriftTypeIds::list(ThriftTypeIds::i32())))
      ->toNotEqual(
        $hasher->digestTypeId(ThriftTypeIds::set(ThriftTypeIds::i32())),
      );
  }

  /**
   * The digests C++ `TypeSystemDigestFixtureTest` expects
   * (`digest_expected_values.thrift`).
   */
  /**
   * As C++ `TypeSystemHasher`, which writes field-set and list records, enum
   * values and type system entries without a count. Fails once the encoding
   * delimits them, which C++ has to do first.
   */
  public function testEncodingCollidesAsCpp(): void {
    $text = (string $s) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('textDatum' => $s),
      );
    $list = (vec<facebook\thrift\type_system\SerializableRecord> $e) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('listDatum' => $e),
      );
    $fields = (dict<int, facebook\thrift\type_system\SerializableRecord> $f) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('fieldSetDatum' => $f),
      );
    $annotated = (facebook\thrift\type_system\SerializableRecord $value) ==>
      ThriftTypeDefinitionHelper::struct(
        vec[],
        annotations=dict['meta.com/test/Note' => $value],
      );
    $hasher = new ThriftTypeSystemHasher();
    expect(
      $hasher->digestDefinition($annotated($fields(dict[
        1 => $fields(dict[2 => $text('x')]),
      ]))),
    )->toEqual(
      $hasher->digestDefinition($annotated($fields(dict[
        1 => $fields(dict[]),
        2 => $text('x'),
      ]))),
    );
    expect(
      $hasher->digestDefinition(
        $annotated($list(vec[$list(vec[$text('a')]), $text('b')])),
      ),
    )->toEqual(
      $hasher->digestDefinition(
        $annotated($list(vec[$list(vec[$text('a'), $text('b')])])),
      ),
    );

    // Enum `A`'s middle value reads as entry `B`: its URI, then the enum
    // kind, then `B`'s value.
    $enum_kind =
      (int)facebook\thrift\type_system\SerializableTypeDefinitionEnum::enumDef;
    $a = 'meta.com/test/A';
    $b = 'meta.com/test/B';
    $value = (string $name, int $datum) ==>
      ThriftTypeDefinitionHelper::enumValue($name, $datum);
    $structural =
      new ThriftTypeSystemHasher(ThriftTypeSystemDigestMode::STRUCTURAL);
    expect(
      $structural->digestSerializableTypeSystem(
        ThriftTypeSystemTestFixture::serializableOf(dict[
          $a =>
            ThriftTypeDefinitionHelper::enum(vec[$value('lo', $enum_kind - 1)]),
          $b =>
            ThriftTypeDefinitionHelper::enum(vec[$value('hi', $enum_kind + 1)]),
        ]),
      ),
    )->toEqual(
      $structural->digestSerializableTypeSystem(
        ThriftTypeSystemTestFixture::serializableOf(dict[
          $a => ThriftTypeDefinitionHelper::enum(vec[
            $value('lo', $enum_kind - 1),
            $value($b, $enum_kind),
            $value('hi', $enum_kind + 1),
          ]),
        ]),
      ),
    );
  }

  public function testCppDigests(): void {
    $hasher = new ThriftTypeSystemHasher();
    $hex = (
      dict<string, facebook\thrift\type_system\SerializableTypeDefinition>
        $types,
    ) ==> PHP\bin2hex(
      $hasher->digestSerializableTypeSystem(
        ThriftTypeSystemTestFixture::serializableOf($types),
      ),
    );
    $person = ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=1,
        name='name',
        presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        type_id=ThriftTypeIds::string(),
      ),
      ThriftTypeDefinitionHelper::field(
        id=2,
        name='age',
        presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
        type_id=ThriftTypeIds::i32(),
      ),
    ]);
    expect($hex(dict[]))->toEqual(
      'dbc1b4c900ffe48d575b5da5c638040125f65db0fe3e24494b76ea986457d986',
    );
    expect($hex(dict[
      'meta.com/test/Empty' => ThriftTypeDefinitionHelper::struct(vec[]),
    ]))->toEqual(
      'dde072c26c1b88f6a1d9f53a6e8232e4707bb55d1b5880f4e04791d13dc8c313',
    );
    expect($hex(dict['meta.com/test/Person' => $person]))->toEqual(
      '32ddd3926cbca4e2b25f751a56c9c7a4dc217c45b56637ffec0af2adb6fbccc8',
    );
    expect($hex(dict[
      'meta.com/test/Status' => ThriftTypeDefinitionHelper::enum(vec[
        ThriftTypeDefinitionHelper::enumValue('ACTIVE', 1),
        ThriftTypeDefinitionHelper::enumValue('INACTIVE', 2),
        ThriftTypeDefinitionHelper::enumValue('PENDING', 3),
      ]),
    ]))->toEqual(
      '26828b801c942b25ef863505af365b0e6a583de1c509c855d671970b0ef5052c',
    );
    expect($hex(dict[
      'meta.com/test/multi/Person' => $person,
      'meta.com/test/multi/Status' => ThriftTypeDefinitionHelper::enum(vec[
        ThriftTypeDefinitionHelper::enumValue('ACTIVE', 1),
        ThriftTypeDefinitionHelper::enumValue('INACTIVE', 2),
      ]),
      'meta.com/test/multi/UserId' =>
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i64()),
    ]))->toEqual(
      '8da9b088c9e75fbdf0532e1816a52c8b46109d0381e453a07b0c28fbbafd3db2',
    );
    $type_id_hex = (facebook\thrift\type_system\TypeId $id) ==>
      PHP\bin2hex($hasher->digestTypeId($id));
    expect($type_id_hex(ThriftTypeIds::bool()))->toEqual(
      '67abdd721024f0ff4e0b3f4c2fc13bc5bad42d0b7851d456d88d203d15aaa450',
    );
    expect($type_id_hex(ThriftTypeIds::i32()))->toEqual(
      'fb5e512425fc9449316ec95969ebe71e2d576dbab833d61e2a5b9330fd70ee02',
    );
    expect($type_id_hex(ThriftTypeIds::string()))->toEqual(
      'dc765660b06ee03dd16fd7ca5b957e8c805161ac2c4af28c5a100ab2ab432ca1',
    );
    expect($type_id_hex(ThriftTypeIds::uri('meta.com/test/MyStruct')))->toEqual(
      '7b366d852e328a4ca0cc6f000f41f3ca1c0540e08fd0a73fd6fc7458f0042b1b',
    );
  }

  /**
   * `struct Note {}` with annotations keyed by URI.
   */
  private static function note(
    dict<string, facebook\thrift\type_system\SerializableRecord> $annotations,
  ): facebook\thrift\type_system\SerializableTypeDefinition {
    return ThriftTypeDefinitionHelper::struct(vec[], annotations=$annotations);
  }
}
