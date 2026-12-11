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
final class ThriftTypeRefTest extends WWWTest {
  use ClassLevelTest;

  public static function providerPrimitives(): dict<string, shape(
    'type' => ThriftTypeRef,
    'expected' => ThriftTypeRefKind,
  )> {
    return dict[
      'bool' => shape(
        'type' => ThriftTypeSystem::bool(),
        'expected' => ThriftTypeRefKind::BOOL,
      ),
      'byte' => shape(
        'type' => ThriftTypeSystem::byte(),
        'expected' => ThriftTypeRefKind::BYTE,
      ),
      'i16' => shape(
        'type' => ThriftTypeSystem::i16(),
        'expected' => ThriftTypeRefKind::I16,
      ),
      'i32' => shape(
        'type' => ThriftTypeSystem::i32(),
        'expected' => ThriftTypeRefKind::I32,
      ),
      'i64' => shape(
        'type' => ThriftTypeSystem::i64(),
        'expected' => ThriftTypeRefKind::I64,
      ),
      'float' => shape(
        'type' => ThriftTypeSystem::float(),
        'expected' => ThriftTypeRefKind::FLOAT,
      ),
      'double' => shape(
        'type' => ThriftTypeSystem::double(),
        'expected' => ThriftTypeRefKind::DOUBLE,
      ),
      'string' => shape(
        'type' => ThriftTypeSystem::string(),
        'expected' => ThriftTypeRefKind::STRING,
      ),
      'binary' => shape(
        'type' => ThriftTypeSystem::binary(),
        'expected' => ThriftTypeRefKind::BINARY,
      ),
      'any' => shape(
        'type' => ThriftTypeSystem::any(),
        'expected' => ThriftTypeRefKind::ANY,
      ),
    ];
  }

  <<DataProvider('providerPrimitives')>>
  public function testPrimitiveKind(
    ThriftTypeRef $type,
    ThriftTypeRefKind $expected,
  ): void {
    expect($type->kind())->toEqual($expected);
    expect($type->isStructured())->toBeFalse();
  }

  public function testPrimitivesAreShared(): void {
    $element = ThriftTypeSystem::listOf(ThriftTypeSystem::string())
      ->elementType();
    expect($element)->toEqual(ThriftTypeSystem::string());
  }

  public function testAnyPredicate(): void {
    expect(ThriftTypeSystem::any()->isAny())->toBeTrue();
    expect(ThriftTypeSystem::i32()->isAny())->toBeFalse();
  }

  public function testNestedContainers(): void {
    $type = ThriftTypeSystem::listOf(ThriftTypeSystem::mapOf(
      ThriftTypeSystem::i64(),
      ThriftTypeSystem::setOf(ThriftTypeSystem::binary()),
    ));

    expect($type->isList())->toBeTrue();
    $map = $type->elementType() as ThriftMapTypeRef;
    expect($map->keyType()->kind())->toEqual(ThriftTypeRefKind::I64);
    $set = $map->valueType() as ThriftSetTypeRef;
    expect($set->isSet())->toBeTrue();
    expect($set->elementType()->kind())
      ->toEqual(ThriftTypeRefKind::BINARY);
  }

  private static function point(): ThriftStructTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT) as ThriftStructTypeRef;
  }

  public function testFieldsInDefinitionOrder(): void {
    expect(Vec\map(self::point()->fields(), $f ==> $f->name()))
      ->toEqual(vec['x', 'label', 'tags', 'next', 'color']);
  }

  public static function providerFields(): dict<string, shape(
    'name' => string,
    'id' => int,
    'presence' => facebook\thrift\type_system\PresenceQualifier,
    'kind' => ThriftTypeRefKind,
  )> {
    return dict[
      'unqualified' => shape(
        'name' => 'x',
        'id' => 1,
        'presence' =>
          facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        'kind' => ThriftTypeRefKind::I32,
      ),
      'optional' => shape(
        'name' => 'label',
        'id' => 2,
        'presence' => facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
        'kind' => ThriftTypeRefKind::STRING,
      ),
      'terse' => shape(
        'name' => 'tags',
        'id' => 3,
        'presence' => facebook\thrift\type_system\PresenceQualifier::TERSE,
        'kind' => ThriftTypeRefKind::LIST,
      ),
      'recursive' => shape(
        'name' => 'next',
        'id' => 4,
        'presence' => facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
        'kind' => ThriftTypeRefKind::STRUCT,
      ),
      'enum' => shape(
        'name' => 'color',
        'id' => 5,
        'presence' =>
          facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
        'kind' => ThriftTypeRefKind::ENUM,
      ),
    ];
  }

  <<DataProvider('providerFields')>>
  public function testFieldLookup(
    string $name,
    int $id,
    facebook\thrift\type_system\PresenceQualifier $presence,
    ThriftTypeRefKind $kind,
  ): void {
    $point = self::point();
    $by_name = $point->atName($name);
    expect($by_name->id())->toEqual($id);
    expect($by_name->presence())->toEqual($presence);
    expect($by_name->type()->kind())->toEqual($kind);
    expect($point->atId($id)->name())->toEqual($name);
  }

  public function testRecursiveFieldIsTheSameType(): void {
    $point = self::point();
    expect($point->atName('next')->type())->toEqual($point);
  }

  public function testUnionFields(): void {
    $shape = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE) as ThriftUnionTypeRef;
    expect($shape->atId(2)->type()->kind())
      ->toEqual(ThriftTypeRefKind::DOUBLE);
  }

  public function testMissingFields(): void {
    $point = self::point();
    expect($point->tryAtId(9))->toBeNull();
    expect($point->tryAtName('y'))->toBeNull();
    expect(() ==> $point->atId(9))->toThrow(
      nameof ThriftInvalidTypeException,
      "Field id 9 does not exist on 'meta.com/thrift/test/Point'",
    );
    expect(() ==> $point->atName('y'))->toThrow(
      nameof ThriftInvalidTypeException,
      "Field name 'y' does not exist on 'meta.com/thrift/test/Point'",
    );
  }

  public static function providerTypeNames(): dict<string, shape(
    'type' => ThriftTypeRef,
    'expected' => string,
  )> {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    return dict[
      'i32' => shape('type' => ThriftTypeSystem::i32(), 'expected' => 'i32'),
      'binary' =>
        shape('type' => ThriftTypeSystem::binary(), 'expected' => 'binary'),
      'any' => shape('type' => ThriftTypeSystem::any(), 'expected' => 'any'),
      'struct' => shape(
        'type' => $ts->userDefined(ThriftTypeSystemTestFixture::POINT),
        'expected' => 'meta.com/thrift/test/Point',
      ),
      'opaque alias' => shape(
        'type' => $ts->userDefined(ThriftTypeSystemTestFixture::USER_ID),
        'expected' => 'meta.com/thrift/test/UserId',
      ),
      'nested containers' => shape(
        'type' => ThriftTypeSystem::listOf(ThriftTypeSystem::mapOf(
          ThriftTypeSystem::i64(),
          ThriftTypeSystem::setOf(
            $ts->userDefined(ThriftTypeSystemTestFixture::COLOR),
          ),
        )),
        'expected' => 'list<map<i64, set<meta.com/thrift/test/Color>>>',
      ),
    ];
  }

  <<DataProvider('providerTypeNames')>>
  public function testTypeName(ThriftTypeRef $type, string $expected): void {
    expect($type->typeName())->toEqual($expected);
  }

  public function testPrimitiveNamesAndIdentity(): void {
    $primitives = vec[
      ThriftTypeSystem::bool(),
      ThriftTypeSystem::byte(),
      ThriftTypeSystem::i16(),
      ThriftTypeSystem::i32(),
      ThriftTypeSystem::i64(),
      ThriftTypeSystem::float(),
      ThriftTypeSystem::double(),
      ThriftTypeSystem::string(),
      ThriftTypeSystem::binary(),
      ThriftTypeSystem::any(),
    ];
    expect(Vec\map($primitives, $type ==> $type->typeName()))->toEqual(vec[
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
    expect(ThriftTypeSystem::i32()->isEqualIdentityTo(ThriftTypeSystem::i32()))
      ->toBeTrue();
    expect(ThriftTypeSystem::i32()->isEqualIdentityTo(ThriftTypeSystem::i64()))
      ->toBeFalse();
  }

  public function testIdentityAcrossTypeSystems(): void {
    $point_a = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT);
    $point_b = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT);
    expect($point_a)->toNotEqual($point_b);
    expect($point_a->isEqualIdentityTo($point_b))->toBeTrue();
    expect(
      ThriftTypeSystem::listOf($point_a)
        ->isEqualIdentityTo(ThriftTypeSystem::listOf($point_b)),
    )->toBeTrue();
  }

  public function testIdentityDiffers(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    expect(
      $ts->userDefined(ThriftTypeSystemTestFixture::POINT)
        ->isEqualIdentityTo(
          $ts->userDefined(ThriftTypeSystemTestFixture::SHAPE),
        ),
    )->toBeFalse();
    expect(
      ThriftTypeSystem::mapOf(ThriftTypeSystem::i32(), ThriftTypeSystem::i64())
        ->isEqualIdentityTo(
          ThriftTypeSystem::mapOf(
            ThriftTypeSystem::i32(),
            ThriftTypeSystem::i32(),
          ),
        ),
    )->toBeFalse();
    expect(
      ThriftTypeSystem::setOf(ThriftTypeSystem::i32())
        ->isEqualIdentityTo(ThriftTypeSystem::listOf(ThriftTypeSystem::i32())),
    )->toBeFalse();
  }
}
