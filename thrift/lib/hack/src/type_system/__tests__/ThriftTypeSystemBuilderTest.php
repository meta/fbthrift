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
final class ThriftTypeSystemBuilderTest extends WWWTest {
  use ClassLevelTest;

  public static function providerUris(): dict<string, shape('uri' => string)> {
    return dict[
      'struct' => shape('uri' => ThriftTypeSystemTestFixture::POINT),
      'union' => shape('uri' => ThriftTypeSystemTestFixture::SHAPE),
      'enum' => shape('uri' => ThriftTypeSystemTestFixture::COLOR),
      'opaque alias' => shape('uri' => ThriftTypeSystemTestFixture::USER_ID),
    ];
  }

  <<DataProvider('providerUris')>>
  public function testBuiltMatchesSerialized(string $uri): void {
    $serialized = ThriftSerializedTypeSystem::fromBytes(
      TCompactSerializer::serialize(ThriftTypeSystemTestFixture::serialized()),
    );
    expect(
      ThriftTypeSystemTestFixture::typeSystem()
        ->userDefined($uri)
        ->isEqualIdentityTo($serialized->userDefined($uri)),
    )->toBeTrue();
  }

  public function testTypeIds(): void {
    $ts = (new ThriftTypeSystemBuilder())->build();
    expect(
      $ts->resolveTypeId(
        ThriftTypeIds::map(
          ThriftTypeIds::string(),
          ThriftTypeIds::list(ThriftTypeIds::set(ThriftTypeIds::i64())),
        ),
      )
        ->typeName(),
    )->toEqual('map<string, list<set<i64>>>');
    expect(Vec\map(
      vec[
        ThriftTypeIds::bool(),
        ThriftTypeIds::byte(),
        ThriftTypeIds::i16(),
        ThriftTypeIds::i32(),
        ThriftTypeIds::i64(),
        ThriftTypeIds::float(),
        ThriftTypeIds::double(),
        ThriftTypeIds::string(),
        ThriftTypeIds::binary(),
        ThriftTypeIds::any(),
      ],
      $id ==> $ts->resolveTypeId($id)->typeName(),
    ))->toEqual(vec[
      'bool',
      'byte',
      'i16',
      'i32',
      'i64',
      'float',
      'double',
      'string',
      'binary',
      'any',
    ]);
  }

  public function testDefinitionHelperKeepsEveryFact(): void {
    $record = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('fieldSetDatum' => dict[]),
    );
    $annotations = dict[ThriftTypeSystemTestFixture::POINT => $record];
    $default = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => 7),
    );
    $struct = ThriftTypeDefinitionHelper::struct(
      vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='n',
          presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
          type_id=ThriftTypeIds::i32(),
          custom_default=$default,
          annotations=$annotations,
        ),
      ],
      is_sealed=true,
      annotations=$annotations,
    )->getx_structDef();
    expect($struct->isSealed)->toBeTrue();
    expect($struct->annotations)->toEqual($annotations);
    $field = C\onlyx($struct->fields);
    expect($field->customDefaultPartialRecord)->toEqual($default);
    expect($field->annotations)->toEqual($annotations);

    $enum = ThriftTypeDefinitionHelper::enum(
      vec[
        ThriftTypeDefinitionHelper::enumValue(
          'RED',
          1,
          annotations=$annotations,
        ),
      ],
      annotations=$annotations,
    )->getx_enumDef();
    expect($enum->annotations)->toEqual($annotations);
    expect(C\onlyx($enum->values)->annotations)->toEqual($annotations);
  }

  public function testAddTypesKeepsEntries(): void {
    $serialized = ThriftTypeSystemTestFixture::serialized();
    foreach (
      Dict\select_keys(
        $serialized->types,
        vec[ThriftTypeSystemTestFixture::COLOR],
      ) as $entry
    ) {
      $entry->sourceInfo =
        ThriftTypeDefinitionHelper::sourceInfo('file://test.thrift', 'Color');
    }
    expect(
      TCompactSerializer::serialize(
        (new ThriftTypeSystemBuilder())->addTypes($serialized)
          ->toSerializable(),
      ),
    )->toEqual(TCompactSerializer::serialize($serialized));
  }

  public function testRejectedTypes(): void {
    $builder = (new ThriftTypeSystemBuilder())->addType(
      ThriftTypeSystemTestFixture::COLOR,
      ThriftTypeDefinitionHelper::enum(vec[]),
    );
    expect(
      () ==> $builder->addType(
        ThriftTypeSystemTestFixture::COLOR,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i32()),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Duplicate definition for Uri 'meta.com/thrift/test/Color'",
    );
    expect(
      () ==> $builder->addType(
        ThriftTypeSystemTestFixture::POINT,
        facebook\thrift\type_system\SerializableTypeDefinition::withDefaultValues(),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      'Invalid SerializableTypeDefinition::Type: __EMPTY__',
    );
  }
}
