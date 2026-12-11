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
}
