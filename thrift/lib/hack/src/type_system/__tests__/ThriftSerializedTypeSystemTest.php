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
final class ThriftSerializedTypeSystemTest extends WWWTest {
  use ClassLevelTest;

  public function testUserDefinedClasses(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    expect($ts->userDefined(ThriftTypeSystemTestFixture::POINT))
      ->toBeInstanceOf(ThriftStructTypeRef::class);
    expect($ts->userDefined(ThriftTypeSystemTestFixture::SHAPE))
      ->toBeInstanceOf(ThriftUnionTypeRef::class);
    expect($ts->userDefined(ThriftTypeSystemTestFixture::COLOR))
      ->toBeInstanceOf(ThriftEnumTypeRef::class);
    expect($ts->userDefined(ThriftTypeSystemTestFixture::USER_ID))
      ->toBeInstanceOf(ThriftOpaqueAliasTypeRef::class);
  }

  public function testUriAndInterning(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    $point = $ts->userDefined(ThriftTypeSystemTestFixture::POINT);
    expect($point->uri())->toEqual('meta.com/thrift/test/Point');
    expect($ts->userDefined(ThriftTypeSystemTestFixture::POINT))
      ->toEqual($point);
  }

  public function testOpaqueAliasTarget(): void {
    $alias = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::USER_ID)
      as ThriftOpaqueAliasTypeRef;
    expect($alias->targetType()->kind())->toEqual(ThriftTypeRefKind::I32);
  }

  public function testOpaqueAliasWithInvalidTargetFailsWhenCreated(): void {
    $uri = 'meta.com/thrift/test/Alias';
    $lookup = (
      facebook\thrift\type_system\SerializableTypeDefinition $alias,
    ) ==> () ==> ThriftSerializedTypeSystem::fromTrustedEntries(dict[
      $uri =>
        facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
          shape('definition' => $alias),
        ),
    ])->userDefined($uri);
    expect(
      $lookup(facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
        shape(
          'opaqueAliasDef' =>
            facebook\thrift\type_system\SerializableOpaqueAliasDefinition::withDefaultValues(),
        ),
      )),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Opaque alias '".$uri."' has no target type.",
    );
    expect(
      $lookup(ThriftTypeDefinitionHelper::opaqueAlias(
        facebook\thrift\type_system\TypeId::withDefaultValues(),
      )),
    )->toThrow(nameof ThriftInvalidTypeException, 'TypeId is empty.');
    expect(
      $lookup(ThriftTypeDefinitionHelper::opaqueAlias(
        ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT),
      )),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Opaque alias '".
      $uri.
      "' cannot have target type of a user-defined type '".
      ThriftTypeSystemTestFixture::POINT.
      "'",
    );
  }

  public function testUnknownUri(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    expect($ts->getUserDefinedType('meta.com/thrift/test/Missing'))->toBeNull();
    expect(() ==> $ts->userDefined('meta.com/thrift/test/Missing'))->toThrow(
      nameof ThriftInvalidTypeException,
      "Type with URI 'meta.com/thrift/test/Missing' is not defined in this TypeSystem.",
    );
  }

  public function testEmptyDefinition(): void {
    $serialized = facebook\thrift\type_system\SerializableTypeSystem::fromShape(
      shape(
        'types' => dict[
          ThriftTypeSystemTestFixture::POINT =>
            facebook\thrift\type_system\SerializableTypeDefinitionEntry::withDefaultValues(),
        ],
      ),
    );
    expect(() ==> ThriftSerializedTypeSystem::fromStruct($serialized))->toThrow(
      nameof ThriftInvalidTypeException,
      'Invalid SerializableTypeDefinition::Type: __EMPTY__',
    );
  }

  public function testResolveContainersOfUserTypes(): void {
    $map = ThriftTypeSystemTestFixture::typeSystem()->resolveTypeId(
      ThriftTypeIds::map(
        ThriftTypeIds::uri(ThriftTypeSystemTestFixture::COLOR),
        ThriftTypeIds::list(
          ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT),
        ),
      ),
    ) as ThriftMapTypeRef;

    expect($map->keyType()->isEnum())->toBeTrue();
    expect(($map->valueType() as ThriftListTypeRef)->elementType())
      ->toBeInstanceOf(ThriftStructTypeRef::class);
  }

  public function testResolveRejectsEmptyAndUnknown(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    expect(
      () ==> $ts->resolveTypeId(
        facebook\thrift\type_system\TypeId::withDefaultValues(),
      ),
    )
      ->toThrow(nameof ThriftInvalidTypeException, 'TypeId is empty.');
    expect(
      () ==>
        $ts->resolveTypeId(ThriftTypeIds::uri('meta.com/thrift/test/Missing')),
    )->toThrow(nameof ThriftInvalidTypeException, 'is not defined');
  }

  public function testFromBytes(): void {
    $ts = ThriftSerializedTypeSystem::fromBytes(
      TCompactSerializer::serialize(ThriftTypeSystemTestFixture::serialized()),
    );
    expect($ts->userDefined(ThriftTypeSystemTestFixture::SHAPE)->isUnion())
      ->toBeTrue();
  }
}
