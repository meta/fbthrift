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
 * Over the classes generated from the conformance fixture and from
 * `linked_type_system_fixture.thrift`, whose packages compile with
 * `type_definitions`.
 */
<<Oncalls('thrift')>>
final class ThriftLinkedTypeSystemTest extends WWWTest {
  use ClassLevelTest;

  const string URI_PREFIX = 'facebook.com/thrift/conformance/fixture/';

  public function testStructFromItsClass(): void {
    $point = ThriftLinkedTypeSystem::get()
      ->forStruct<apache_thrift_fixture_Point>();

    expect($point->kind())->toEqual(ThriftTypeRefKind::STRUCT);
    expect($point->uri())->toEqual(self::URI_PREFIX.'Point');
    expect(Vec\map($point->fields(), $f ==> $f->name()))
      ->toEqual(vec['x', 'y']);
    expect($point->atName('y')->type()->kind())
      ->toEqual(ThriftTypeRefKind::I32);
  }

  public function testException(): void {
    $failure = ThriftLinkedTypeSystem::get()
      ->forStruct<apache_thrift_fixture_Failure>();

    expect($failure->kind())->toEqual(ThriftTypeRefKind::STRUCT);
    expect($failure->uri())->toEqual(self::URI_PREFIX.'Failure');
    expect($failure->atName('message')->type()->kind())
      ->toEqual(ThriftTypeRefKind::STRING);
  }

  /**
   * The source is `file://` and the IDL's path, and the IDL name, so a
   * renamed type keeps its IDL name.
   */
  public function testSourceIdentifiers(): void {
    $types = ThriftLinkedTypeSystem::get();
    expect(Vec\map(
      vec[
        $types->forStruct<LinkedTypeSystemFixture\Holder>(),
        $types->forStruct<apache_thrift_fixture_HackRenamed>(),
      ],
      $type ==> $types->getSourceIdentifierForUserDefinedType($type),
    ))->toEqual(vec[
      shape(
        'location' =>
          'file://flib/thrift/core/type_system/__tests__/linked_type_system_fixture.thrift',
        'name' => 'Holder',
      ),
      shape(
        'location' =>
          'file://flib/thrift/if/fbcode/thrift/conformance/if/type_system_fixture.thrift',
        'name' => 'Renamed',
      ),
    ]);
  }

  /**
   * `@hack.Name` renames the class and its fields, not the type: the struct
   * keeps its IDL URI and field names, and refers to the renamed enum by its
   * URI.
   */
  public function testRenamedType(): void {
    $types = ThriftLinkedTypeSystem::get();
    $renamed = $types->forStruct<apache_thrift_fixture_HackRenamed>();

    expect($renamed->uri())->toEqual(self::URI_PREFIX.'Renamed');
    expect(Vec\map($renamed->fields(), $f ==> $f->name()))
      ->toEqual(vec['count', 'kind']);
    expect($renamed->atName('kind')->type())
      ->toEqual($types->forEnum(apache_thrift_fixture_HackRenamedKind::class));
  }

  /**
   * Adapters and field wrappers are how Hack stores a field, not part of its
   * type. A recursive field resolves to the same object as its parent.
   */
  public function testAdaptedWrappedAndRecursiveFields(): void {
    $types = ThriftLinkedTypeSystem::get();
    $holder = $types->forStruct<LinkedTypeSystemFixture\Holder>();

    expect($holder->atName('adapted')->type()->kind())
      ->toEqual(ThriftTypeRefKind::I64);
    expect($holder->atName('wrapped')->type()->kind())
      ->toEqual(ThriftTypeRefKind::I64);
    $child = $holder->atName('child');
    expect($child->presence())
      ->toEqual(facebook\thrift\type_system\PresenceQualifier::OPTIONAL);
    expect($child->type())->toEqual($holder);
  }

  /**
   * A struct with a field whose type comes from a package without
   * `type_definitions` is found, but its fields, which resolve together,
   * can't be read.
   */
  public function testStructReferringToPackageWithoutDefinitions(): void {
    $foreign = ThriftLinkedTypeSystem::get()
      ->forStruct<LinkedTypeSystemFixture\Foreign>();

    expect($foreign->uri())
      ->toEqual('meta.com/thrift/test/linked_type_system/Foreign');
    expect(() ==> $foreign->fields())->toThrow(
      nameof ThriftInvalidTypeException,
      "Type with URI 'facebook.com/thrift/annotation/hack/Name' is not defined in this TypeSystem.",
    );
  }

  /**
   * Every caller shares the request's linked type system, so a type is
   * decoded and created once.
   */
  public function testOneTypeSystemPerRequest(): void {
    $types = ThriftLinkedTypeSystem::get();
    $point = $types->forStruct<apache_thrift_fixture_Point>();

    expect(ThriftLinkedTypeSystem::get())->toEqual($types);
    expect(
      ThriftLinkedTypeSystem::get()->forStruct<apache_thrift_fixture_Point>(),
    )->toEqual($point);
  }

  public function testEnum(): void {
    $color = ThriftLinkedTypeSystem::get()
      ->forEnum(apache_thrift_fixture_Color::class);

    expect($color->uri())->toEqual(self::URI_PREFIX.'Color');
    expect(Vec\map($color->values(), $v ==> tuple($v->name(), $v->datum())))
      ->toEqual(vec[tuple('RED', 0), tuple('GREEN', 1), tuple('BLUE', 2)]);
  }

  /**
   * A URI no class has, and the URI of a class whose package doesn't emit
   * type definitions, aren't types of the linked type system.
   */
  public function testTypesItDoesNotHave(): void {
    $types = ThriftLinkedTypeSystem::get();

    expect($types->getUserDefinedType(self::URI_PREFIX.'Missing'))->toBeNull();
    expect(
      $types->getUserDefinedType(
        'facebook.com/thrift/type_system/SerializableTypeSystem',
      ),
    )->toBeNull();
    expect(
      () ==> $types->forStructClass(
        facebook\thrift\type_system\SerializableTypeSystem::class,
      ),
    )
      ->toThrow(nameof ThriftInvalidTypeException);
  }
}
