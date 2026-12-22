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

<<Oncalls('thrift')>>
final class ThriftTypeDefinitionValidatorTest extends WWWTest {
  use ClassLevelTest;

  const string URI = 'meta.com/thrift/test/T';

  public static function providerInvalidDefinitions(): dict<string, shape(
    'definition' => facebook\thrift\type_system\SerializableTypeDefinition,
    'message' => string,
  )> {
    return dict[
      'duplicate field id' => shape(
        'definition' => ThriftTypeDefinitionHelper::struct(
          vec[self::field(1, 'a'), self::field(1, 'b')],
        ),
        'message' =>
          "Duplicate field id '1' in structured type 'meta.com/thrift/test/T'",
      ),
      'fields without identity' => shape(
        'definition' => ThriftTypeDefinitionHelper::struct(
          vec[self::bareField(), self::bareField()],
        ),
        'message' =>
          "Duplicate field id '0' in structured type 'meta.com/thrift/test/T'",
      ),
      'duplicate field name' => shape(
        'definition' => ThriftTypeDefinitionHelper::union(
          vec[self::field(1, 'a', self::optional()), self::field(2, 'a')],
        ),
        'message' =>
          "Duplicate field name 'a' in structured type 'meta.com/thrift/test/T'",
      ),
      'union field not optional' => shape(
        'definition' =>
          ThriftTypeDefinitionHelper::union(vec[self::field(1, 'a')]),
        'message' =>
          "field 'a' must be optional in union 'meta.com/thrift/test/T'",
      ),
      'terse field custom default' => shape(
        'definition' => self::terseWithDefault(5),
        'message' =>
          "terse field 'a' cannot have a custom default value in struct 'meta.com/thrift/test/T'",
      ),
      'duplicate enum name' => shape(
        'definition' => ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('A', 1),
          ThriftTypeDefinitionHelper::enumValue('A', 2),
        ]),
        'message' => "Duplicate name 'A' in enum 'meta.com/thrift/test/T'",
      ),
      'duplicate enum value' => shape(
        'definition' => ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('A', 1),
          ThriftTypeDefinitionHelper::enumValue('B', 1),
        ]),
        'message' => "Duplicate value '1' in enum 'meta.com/thrift/test/T'",
      ),
      'user-defined opaque alias target' => shape(
        'definition' => ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT),
        ),
        'message' =>
          "Opaque alias 'meta.com/thrift/test/T' cannot have target type of a user-defined type 'meta.com/thrift/test/Point'",
      ),
    ];
  }

  <<DataProvider('providerInvalidDefinitions')>>
  public function testInvalidDefinition(
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
    string $message,
  ): void {
    expect(() ==> self::add($definition))->toThrow(
      nameof ThriftInvalidTypeException,
      $message,
    );
  }

  public function testTerseFieldIntrinsicDefault(): void {
    expect(() ==> self::add(self::terseWithDefault(0)))->notToThrow();
  }

  public function testUnsetIdentityAndPresenceReadAsDefaults(): void {
    $field = C\onlyx(
      (
        self::add(ThriftTypeDefinitionHelper::struct(vec[self::bareField()]))
          ->build()
          ->userDefined(self::URI)
          ->asStruct()
      )->fields(),
    );
    expect(tuple($field->id(), $field->name(), $field->presence()))->toEqual(
      tuple(
        0,
        '',
        facebook\thrift\type_system\PresenceQualifier::DEFAULT_INITIALIZED,
      ),
    );
  }

  public function testReferencesAreDefined(): void {
    $builder = self::add(ThriftTypeDefinitionHelper::struct(vec[
      self::field(
        1,
        'a',
        null,
        ThriftTypeIds::list(ThriftTypeIds::uri('meta.com/thrift/test/X')),
      ),
    ]));
    expect(() ==> $builder->build())->toThrow(
      nameof ThriftInvalidTypeException,
      "Definition for uri 'meta.com/thrift/test/X' was not found",
    );
  }

  public function testAnnotations(): void {
    $annotated = (
      string $uri,
      facebook\thrift\type_system\SerializableRecord $value,
    ) ==> ThriftSerializedTypeSystem::fromStruct(
      (new ThriftTypeSystemBuilder())
        ->addTypes(ThriftTypeSystemTestFixture::serialized())
        ->addType(
          self::URI,
          ThriftTypeDefinitionHelper::struct(
            vec[self::field(1, 'a')],
            annotations=dict[$uri => $value],
          ),
        )
        ->toSerializable(),
    );
    $record = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('fieldSetDatum' => dict[]),
    );
    $annotated(ThriftTypeSystemTestFixture::POINT, $record);
    expect(() ==> $annotated(ThriftTypeSystemTestFixture::COLOR, $record))
      ->toThrow(
        nameof ThriftInvalidTypeException,
        "Definition for uri 'meta.com/thrift/test/Color' for annotation is not struct.",
      );
    expect(
      () ==> $annotated(
        ThriftTypeSystemTestFixture::POINT,
        facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('int32Datum' => 1),
        ),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Value for uri 'meta.com/thrift/test/Point' for annotation is not a struct.",
    );
  }

  public static function providerInvalidRecords(): dict<string, shape(
    'record' => facebook\thrift\type_system\SerializableRecord,
    'message' => string,
  )> {
    $i32 = (int $value) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('int32Datum' => $value),
      );
    $f32 = (float $value) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('float32Datum' => $value),
      );
    $fields = (dict<int, facebook\thrift\type_system\SerializableRecord> $f) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('fieldSetDatum' => $f),
      );
    $f64 = (float $value) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('float64Datum' => $value),
      );
    $set = (vec<facebook\thrift\type_system\SerializableRecord> $elements) ==>
      facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('setDatum' => $elements),
      );
    $map = (
      vec<(
        facebook\thrift\type_system\SerializableRecord,
        facebook\thrift\type_system\SerializableRecord,
      )> $entries,
    ) ==> facebook\thrift\type_system\SerializableRecord::fromShape(shape(
      'mapDatum' => Vec\map(
        $entries,
        $entry ==>
          facebook\thrift\type_system\SerializableRecordMapEntry::fromShape(
            shape('key' => $entry[0], 'value' => $entry[1]),
          ),
      ),
    ));
    return dict[
      'repeated set element' => shape(
        'record' => $set(vec[$i32(1), $i32(2), $i32(1)]),
        'message' => 'Duplicate element in setDatum',
      ),
      '-0.0' => shape(
        'record' => $f64((float)'-0'),
        'message' => '-0.0 is not a valid Thrift datum',
      ),
      'text that is not UTF-8' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('textDatum' => "a\xff"),
        ),
        'message' => "UTF-8 validation failed for 'a\xff'",
      ),
      'repeated set element in another order' => shape(
        'record' => $set(vec[
          $set(vec[$i32(1), $i32(2)]),
          $set(vec[$i32(2), $i32(1)]),
        ]),
        'message' => 'Duplicate element in setDatum',
      ),
      'repeated map element in another order' => shape(
        'record' => $set(vec[
          $map(vec[tuple($i32(1), $i32(10)), tuple($i32(2), $i32(20))]),
          $map(vec[tuple($i32(2), $i32(20)), tuple($i32(1), $i32(10))]),
        ]),
        'message' => 'Duplicate element in setDatum',
      ),
      'UTF-16 surrogate in text' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('textDatum' => "\xed\xa0\x80"),
        ),
        'message' => "UTF-8 validation failed for '\xed\xa0\x80'",
      ),
      'repeated field set in another order' => shape(
        'record' => $set(vec[
          $fields(dict[1 => $i32(10), 2 => $i32(20)]),
          $fields(dict[2 => $i32(20), 1 => $i32(10)]),
        ]),
        'message' => 'Duplicate element in setDatum',
      ),
      'float32 elements equal as 32-bit floats' => shape(
        'record' => $set(vec[$f32(0.1), $f32(0.10000000149011612)]),
        'message' => 'Duplicate element in setDatum',
      ),
      'float32 that is -0.0 as a 32-bit float' => shape(
        'record' => $f32(-1e-50),
        'message' => '-0.0 is not a valid Thrift datum',
      ),
      'NaN value under a repeated map key' => shape(
        'record' => $map(vec[
          tuple($i32(1), $i32(10)),
          tuple($i32(1), $f64(Math\NAN)),
        ]),
        'message' => 'NaN is not a valid Thrift datum',
      ),
      'repeated map key' => shape(
        'record' => $map(vec[
          tuple($i32(1), $i32(10)),
          tuple($i32(1), $i32(20)),
        ]),
        'message' => 'Duplicate element in mapDatum',
      ),
      'NaN in a list' => shape(
        'record' => facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('listDatum' => vec[$f64(Math\NAN)]),
        ),
        'message' => 'NaN is not a valid Thrift datum',
      ),
      'empty record' => shape(
        'record' =>
          facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
        'message' => 'SerializedRecord cannot be empty',
      ),
      'NaN in a field set in a map value' => shape(
        'record' => $fields(dict[
          1 => $map(vec[tuple($i32(1), $fields(dict[2 => $f64(Math\NAN)]))]),
        ]),
        'message' => 'NaN is not a valid Thrift datum',
      ),
      'empty record in a list in a field set' => shape(
        'record' => $fields(dict[
          1 => facebook\thrift\type_system\SerializableRecord::fromShape(
            shape(
              'listDatum' => vec[
                facebook\thrift\type_system\SerializableRecord::withDefaultValues(),
              ],
            ),
          ),
        ]),
        'message' => 'SerializedRecord cannot be empty',
      ),
    ];
  }

  <<DataProvider('providerInvalidRecords')>>
  public function testInvalidCustomDefault(
    facebook\thrift\type_system\SerializableRecord $record,
    string $message,
  ): void {
    $builder = self::add(ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=1,
        name='a',
        presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        type_id=ThriftTypeIds::i32(),
        custom_default=$record,
      ),
    ]));
    expect(() ==> $builder->build())->toThrow(
      nameof ThriftInvalidRecordException,
      $message,
    );
  }

  <<DataProvider('providerInvalidRecords')>>
  public function testInvalidAnnotationValue(
    facebook\thrift\type_system\SerializableRecord $record,
    string $message,
  ): void {
    $builder = (new ThriftTypeSystemBuilder())
      ->addTypes(ThriftTypeSystemTestFixture::serialized())
      ->addType(
        self::URI,
        ThriftTypeDefinitionHelper::struct(
          vec[self::field(1, 'a')],
          annotations=dict[
            ThriftTypeSystemTestFixture::POINT =>
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('fieldSetDatum' => dict[1 => $record]),
              ),
          ],
        ),
      );
    expect(() ==> $builder->build())->toThrow(
      nameof ThriftInvalidRecordException,
      $message,
    );
  }

  public function testDistinctRecordKindsAreNotRepeats(): void {
    $builder = self::add(ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=1,
        name='a',
        presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        type_id=ThriftTypeIds::i32(),
        custom_default=facebook\thrift\type_system\SerializableRecord::fromShape(
          shape(
            'setDatum' => vec[
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('int32Datum' => 1),
              ),
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('int64Datum' => 1),
              ),
            ],
          ),
        ),
      ),
    ]));
    expect(() ==> $builder->build())->notToThrow();
  }

  /**
   * C++ `ensureUTF8OrThrow` accepts an overlong encoding, which a strict
   * decoder rejects.
   */
  public function testTextCheckedAsCpp(): void {
    $builder = self::add(ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=1,
        name='a',
        presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        type_id=ThriftTypeIds::string(),
        custom_default=facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('textDatum' => "\xc0\x80"),
        ),
      ),
    ]));
    expect(() ==> $builder->build())->notToThrow();
  }

  public function testSourceIdentifiersAreUnique(): void {
    $source =
      ThriftTypeDefinitionHelper::sourceInfo('file://test.thrift', 'Point');
    $builder = (new ThriftTypeSystemBuilder())
      ->addType(self::URI, ThriftTypeDefinitionHelper::enum(vec[]), $source)
      ->addType(
        'meta.com/thrift/test/U',
        ThriftTypeDefinitionHelper::enum(vec[]),
        $source,
      );
    expect(() ==> $builder->build())->toThrow(
      nameof ThriftInvalidTypeException,
      "Duplicate source identifier name 'Point' at location 'file://test.thrift'",
    );
  }

  /**
   * A field with only a type: identity and presence unset.
   */
  private static function bareField(
  )[]: facebook\thrift\type_system\SerializableFieldDefinition {
    return facebook\thrift\type_system\SerializableFieldDefinition::fromShape(
      shape('type' => ThriftTypeIds::i32()),
    );
  }

  private static function terseWithDefault(
    int $value,
  ): facebook\thrift\type_system\SerializableTypeDefinition {
    return ThriftTypeDefinitionHelper::struct(vec[
      ThriftTypeDefinitionHelper::field(
        id=1,
        name='a',
        presence=facebook\thrift\type_system\PresenceQualifier::TERSE,
        type_id=ThriftTypeIds::i32(),
        custom_default=facebook\thrift\type_system\SerializableRecord::fromShape(
          shape('int32Datum' => $value),
        ),
      ),
    ]);
  }

  private static function add(
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  ): ThriftTypeSystemBuilder {
    return (new ThriftTypeSystemBuilder())->addType(self::URI, $definition);
  }

  private static function optional(
  )[]: facebook\thrift\type_system\PresenceQualifier {
    return facebook\thrift\type_system\PresenceQualifier::OPTIONAL;
  }

  private static function field(
    int $id,
    string $name,
    ?facebook\thrift\type_system\PresenceQualifier $presence = null,
    ?facebook\thrift\type_system\TypeId $type_id = null,
  )[]: facebook\thrift\type_system\SerializableFieldDefinition {
    return ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=$presence ??
      facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
      type_id=$type_id ?? ThriftTypeIds::i32(),
    );
  }
}
