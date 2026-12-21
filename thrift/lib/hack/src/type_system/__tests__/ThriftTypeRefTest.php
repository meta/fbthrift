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
    $map = $type->elementType()->asMap();
    expect($map->keyType()->kind())->toEqual(ThriftTypeRefKind::I64);
    $set = $map->valueType()->asSet();
    expect($set->isSet())->toBeTrue();
    expect($set->elementType()->kind())
      ->toEqual(ThriftTypeRefKind::BINARY);
  }

  /**
   * Each narrowing answers only for its own kind: an opaque alias answers
   * only `asOpaqueAlias()`.
   */
  public function testNarrowingIsStrict(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    $alias = $ts->userDefined(ThriftTypeSystemTestFixture::USER_ID);
    $shape = $ts->userDefined(ThriftTypeSystemTestFixture::SHAPE);
    expect($alias->asOpaqueAlias())->toEqual($alias);
    expect($shape->asStructured())->toEqual($shape);

    $alias_name = "Type '".ThriftTypeSystemTestFixture::USER_ID."'";
    $mismatches = dict[
      $alias_name.' is not a list.' => () ==> $alias->asList(),
      $alias_name.' is not a set.' => () ==> $alias->asSet(),
      $alias_name.' is not an enum.' => () ==> $alias->asEnum(),
      "Type 'set<binary>' is not a map." => () ==>
        ThriftTypeSystem::setOf(ThriftTypeSystem::binary())->asMap(),
      "Type 'i32' is not a struct or union." => () ==>
        ThriftTypeSystem::i32()->asStructured(),
      "Type '".ThriftTypeSystemTestFixture::SHAPE."' is not a struct." => () ==>
        $shape->asStruct(),
      "Type '".ThriftTypeSystemTestFixture::POINT."' is not a union." => () ==>
        self::point()->asUnion(),
      "Type 'i32' is not an opaque alias." => () ==>
        ThriftTypeSystem::i32()->asOpaqueAlias(),
    ];
    foreach ($mismatches as $message => $narrow) {
      expect($narrow)->toThrow(nameof ThriftInvalidTypeException, $message);
    }
  }

  /**
   * An opaque alias takes its target's wire type, read from the target's id,
   * so an alias that contains itself is built without recursing.
   */
  public function testWireType(): void {
    $ts = ThriftTypeSystemTestFixture::typeSystem();
    expect(ThriftTypeSystem::binary()->wireType())->toEqual(TType::STRING);
    expect(ThriftTypeSystem::any()->wireType())->toEqual(TType::STRUCT);
    expect($ts->userDefined(ThriftTypeSystemTestFixture::COLOR)->wireType())
      ->toEqual(TType::I32);
    expect($ts->userDefined(ThriftTypeSystemTestFixture::SHAPE)->wireType())
      ->toEqual(TType::STRUCT);
    expect($ts->userDefined(ThriftTypeSystemTestFixture::USER_ID)->wireType())
      ->toEqual(TType::I32);

    $binary_alias = 'meta.com/thrift/test/BinaryAlias';
    $any_alias = 'meta.com/thrift/test/AnyAlias';
    $self_list = 'meta.com/thrift/test/SelfList';
    $aliases = (new ThriftTypeSystemBuilder())
      ->addType(
        $binary_alias,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::binary()),
      )
      ->addType(
        $any_alias,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::any()),
      )
      ->addType(
        $self_list,
        ThriftTypeDefinitionHelper::opaqueAlias(
          ThriftTypeIds::list(ThriftTypeIds::uri($self_list)),
        ),
      )
      ->build();
    expect($aliases->userDefined($binary_alias)->wireType())
      ->toEqual(TType::STRING);
    expect($aliases->userDefined($any_alias)->wireType())
      ->toEqual(TType::STRUCT);
    expect($aliases->userDefined($self_list)->wireType())
      ->toEqual(TType::LST);
  }

  private static function point(): ThriftStructTypeRef {
    return ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT)
      ->asStruct();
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
      ->userDefined(ThriftTypeSystemTestFixture::SHAPE)
      ->asUnion();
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

  public function testDefinitionFacts(): void {
    $note = 'meta.com/thrift/test/Note';
    $annotations = dict[
      $note => facebook\thrift\type_system\SerializableRecord::fromShape(
        shape('fieldSetDatum' => dict[]),
      ),
    ];
    $default = facebook\thrift\type_system\SerializableRecord::fromShape(
      shape('int32Datum' => 7),
    );
    $types = (new ThriftTypeSystemBuilder())
      ->addType($note, ThriftTypeDefinitionHelper::struct(vec[]))
      ->addType(
        ThriftTypeSystemTestFixture::POINT,
        ThriftTypeDefinitionHelper::struct(
          vec[
            ThriftTypeDefinitionHelper::field(
              id=1,
              name='x',
              presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
              type_id=ThriftTypeIds::i32(),
              custom_default=$default,
              annotations=$annotations,
            ),
          ],
          is_sealed=true,
          annotations=$annotations,
        ),
      )
      ->addType(
        ThriftTypeSystemTestFixture::COLOR,
        ThriftTypeDefinitionHelper::enum(
          vec[
            ThriftTypeDefinitionHelper::enumValue(
              'RED',
              1,
              annotations=$annotations,
            ),
            ThriftTypeDefinitionHelper::enumValue('GREEN', 2),
          ],
          annotations=$annotations,
        ),
      )
      ->build();

    $point =
      $types->userDefined(ThriftTypeSystemTestFixture::POINT)->asStruct();
    expect($point->isSealed())->toBeTrue();
    expect($point->annotations())->toEqual($annotations);
    $x = $point->atId(1);
    expect($x->customDefault())->toEqual($default);
    expect($x->annotations())->toEqual($annotations);

    $color = $types->userDefined(ThriftTypeSystemTestFixture::COLOR)->asEnum();
    expect($color->annotations())->toEqual($annotations);
    $values = $color->values();
    expect(Vec\map($values, $v ==> tuple($v->name(), $v->datum())))
      ->toEqual(vec[tuple('RED', 1), tuple('GREEN', 2)]);
    expect($values[0]->annotations())->toEqual($annotations);
    expect($values[1]->annotations())->toEqual(dict[]);
  }

  public function testDefinitionFactsWhenAbsent(): void {
    $point = self::point();
    expect($point->isSealed())->toBeFalse();
    expect($point->annotations())->toEqual(dict[]);
    expect($point->atId(1)->customDefault())->toBeNull();
    expect($point->atId(1)->annotations())->toEqual(dict[]);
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

  public static function providerIds(): dict<string, shape(
    'type' => ThriftTypeRef,
    'id' => facebook\thrift\type_system\TypeId,
  )> {
    $point = ThriftTypeSystemTestFixture::typeSystem()
      ->userDefined(ThriftTypeSystemTestFixture::POINT);
    $point_id = ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT);
    return dict[
      'bool' => shape(
        'type' => ThriftTypeSystem::bool(),
        'id' => ThriftTypeIds::bool(),
      ),
      'byte' => shape(
        'type' => ThriftTypeSystem::byte(),
        'id' => ThriftTypeIds::byte(),
      ),
      'i16' => shape(
        'type' => ThriftTypeSystem::i16(),
        'id' => ThriftTypeIds::i16(),
      ),
      'i32' => shape(
        'type' => ThriftTypeSystem::i32(),
        'id' => ThriftTypeIds::i32(),
      ),
      'i64' => shape(
        'type' => ThriftTypeSystem::i64(),
        'id' => ThriftTypeIds::i64(),
      ),
      'float' => shape(
        'type' => ThriftTypeSystem::float(),
        'id' => ThriftTypeIds::float(),
      ),
      'double' => shape(
        'type' => ThriftTypeSystem::double(),
        'id' => ThriftTypeIds::double(),
      ),
      'string' => shape(
        'type' => ThriftTypeSystem::string(),
        'id' => ThriftTypeIds::string(),
      ),
      'binary' => shape(
        'type' => ThriftTypeSystem::binary(),
        'id' => ThriftTypeIds::binary(),
      ),
      'any' => shape(
        'type' => ThriftTypeSystem::any(),
        'id' => ThriftTypeIds::any(),
      ),
      'user-defined' => shape('type' => $point, 'id' => $point_id),
      'containers' => shape(
        'type' => ThriftTypeSystem::listOf(
          ThriftTypeSystem::mapOf(
            ThriftTypeSystem::string(),
            ThriftTypeSystem::setOf($point),
          ),
        ),
        'id' => ThriftTypeIds::list(ThriftTypeIds::map(
          ThriftTypeIds::string(),
          ThriftTypeIds::set($point_id),
        )),
      ),
    ];
  }

  <<DataProvider('providerIds')>>
  public function testId(
    ThriftTypeRef $type,
    facebook\thrift\type_system\TypeId $id,
  ): void {
    expect(TCompactSerializer::serialize($type->id()))
      ->toEqual(TCompactSerializer::serialize($id));
    expect(
      ThriftTypeSystemTestFixture::typeSystem()
        ->resolveTypeId($type->id())
        ->isEqualIdentityTo($type),
    )->toBeTrue();
  }
}
