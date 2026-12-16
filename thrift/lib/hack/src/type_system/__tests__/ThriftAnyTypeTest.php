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
final class ThriftAnyTypeTest extends WWWTest {
  use ClassLevelTest;

  public static function providerTypes(
  ): dict<string, shape('type' => ThriftTypeRef)> {
    $types = ThriftTypeSystemTestFixture::typeSystem();
    $cases = dict[
      'bool' => ThriftTypeSystem::bool(),
      'byte' => ThriftTypeSystem::byte(),
      'i16' => ThriftTypeSystem::i16(),
      'i32' => ThriftTypeSystem::i32(),
      'i64' => ThriftTypeSystem::i64(),
      'float' => ThriftTypeSystem::float(),
      'double' => ThriftTypeSystem::double(),
      'string' => ThriftTypeSystem::string(),
      'binary' => ThriftTypeSystem::binary(),
      'any' => ThriftTypeSystem::any(),
      'nested containers' => ThriftTypeSystem::mapOf(
        ThriftTypeSystem::string(),
        ThriftTypeSystem::listOf(
          ThriftTypeSystem::setOf(ThriftTypeSystem::i64()),
        ),
      ),
      'struct' => $types->userDefined(ThriftTypeSystemTestFixture::POINT),
      'union' => $types->userDefined(ThriftTypeSystemTestFixture::SHAPE),
      'enum' => $types->userDefined(ThriftTypeSystemTestFixture::COLOR),
    ];
    return Dict\map($cases, $type ==> shape('type' => $type));
  }

  <<DataProvider('providerTypes')>>
  public function testRoundTrip(ThriftTypeRef $type): void {
    expect(
      ThriftTypeSystemTestFixture::typeSystem()
        ->resolveAnyType(ThriftTypeSystem::toAnyType($type))
        ->isEqualIdentityTo($type),
    )->toBeTrue();
  }

  /**
   * User-defined types are named by URI, and `any` by the `AnyStruct` URI,
   * as C++ `toAnyType` names them.
   */
  public function testNames(): void {
    $types = ThriftTypeSystemTestFixture::typeSystem();
    $point = ThriftTypeSystem::toAnyType(
      $types->userDefined(ThriftTypeSystemTestFixture::POINT),
    );
    expect($point->name?->getx_structType()?->getx_uri())->toEqual(
      ThriftTypeSystemTestFixture::POINT,
    );
    $shape = ThriftTypeSystem::toAnyType(
      $types->userDefined(ThriftTypeSystemTestFixture::SHAPE),
    );
    expect($shape->name?->getx_unionType()?->getx_uri())->toEqual(
      ThriftTypeSystemTestFixture::SHAPE,
    );
    $color = ThriftTypeSystem::toAnyType(
      $types->userDefined(ThriftTypeSystemTestFixture::COLOR),
    );
    expect($color->name?->getx_enumType()?->getx_uri())->toEqual(
      ThriftTypeSystemTestFixture::COLOR,
    );
    expect(
      ThriftTypeSystem::toAnyType(ThriftTypeSystem::any())
        ->name
        ?->getx_structType()
        ?->getx_uri(),
    )->toEqual('facebook.com/thrift/type/Any');
  }

  public static function providerUriNames(): dict<string, shape(
    'name' => apache_thrift_type_standard_TypeName,
  )> {
    $uri = apache_thrift_type_standard_TypeUri::fromShape(
      shape('uri' => ThriftTypeSystemTestFixture::POINT),
    );
    return dict[
      'exception' => shape(
        'name' => apache_thrift_type_standard_TypeName::fromShape(
          shape('exceptionType' => $uri),
        ),
      ),
      'typedef' => shape(
        'name' => apache_thrift_type_standard_TypeName::fromShape(
          shape('typedefType' => $uri),
        ),
      ),
    ];
  }

  /**
   * Exception and typedef names resolve as the types their URIs name.
   */
  <<DataProvider('providerUriNames')>>
  public function testResolvesByUri(
    apache_thrift_type_standard_TypeName $name,
  ): void {
    $types = ThriftTypeSystemTestFixture::typeSystem();
    expect(
      $types->resolveAnyType(
        apache_thrift_type_rep_TypeStruct::fromShape(shape('name' => $name)),
      )
        ->isEqualIdentityTo(
          $types->userDefined(ThriftTypeSystemTestFixture::POINT),
        ),
    )->toBeTrue();
  }

  public static function providerInvalid(): dict<string, shape(
    'type' => apache_thrift_type_rep_TypeStruct,
    'message' => string,
  )> {
    $void = apache_thrift_type_standard_Void::Unused;
    $type = (
      apache_thrift_type_standard_TypeName::TConstructorShape $name,
      vec<apache_thrift_type_rep_TypeStruct> $params = vec[],
    ) ==> apache_thrift_type_rep_TypeStruct::fromShape(shape(
      'name' => apache_thrift_type_standard_TypeName::fromShape($name),
      'params' => $params,
    ));
    return dict[
      'empty name' => shape(
        'type' => apache_thrift_type_rep_TypeStruct::withDefaultValues(),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'list of an empty name' => shape(
        'type' => $type(
          shape('listType' => $void),
          vec[apache_thrift_type_rep_TypeStruct::withDefaultValues()],
        ),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'list without its element' => shape(
        'type' => $type(shape('listType' => $void)),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'map without its value' => shape(
        'type' => $type(
          shape('mapType' => $void),
          vec[$type(shape('i32Type' => $void))],
        ),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'scoped name' => shape(
        'type' => $type(shape(
          'structType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('scopedName' => 'test.Point'),
          ),
        )),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'hashed URI' => shape(
        'type' => $type(shape(
          'structType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('typeHashPrefixSha2_256' => 'abcdefgh'),
          ),
        )),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'URI without a domain' => shape(
        'type' => $type(
          shape('listType' => $void),
          vec[$type(shape(
            'structType' => apache_thrift_type_standard_TypeUri::fromShape(
              shape('uri' => 'Point'),
            ),
          ))],
        ),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'URI with a trailing newline' => shape(
        'type' => $type(shape(
          'structType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('uri' => ThriftTypeSystemTestFixture::POINT."\n"),
          ),
        )),
        'message' =>
          'resolveType received abstract/incomplete type as argument',
      ),
      'typedef by scoped name' => shape(
        'type' => $type(shape(
          'typedefType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('scopedName' => 'test.UserId'),
          ),
        )),
        'message' => 'resolveType received invalid type uri',
      ),
      'unknown URI' => shape(
        'type' => $type(shape(
          'structType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('uri' => 'meta.com/thrift/test/Missing'),
          ),
        )),
        'message' => 'meta.com/thrift/test/Missing',
      ),
    ];
  }

  <<DataProvider('providerInvalid')>>
  public function testInvalid(
    apache_thrift_type_rep_TypeStruct $type,
    string $message,
  ): void {
    expect(
      () ==> ThriftTypeSystemTestFixture::typeSystem()->resolveAnyType($type),
    )->toThrow(nameof ThriftInvalidTypeException, $message);
  }

  public function testOpaqueAliasHasNoAnyType(): void {
    expect(
      () ==> ThriftTypeSystem::toAnyType(
        ThriftTypeSystemTestFixture::typeSystem()
          ->userDefined(ThriftTypeSystemTestFixture::USER_ID),
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      'Opaque aliases are not supported in toAnyType conversion',
    );
  }

  /**
   * As in C++, a typedef URI naming an opaque alias resolves to it, though
   * `toAnyType` rejects the alias.
   */
  public function testResolvesOpaqueAlias(): void {
    $types = ThriftTypeSystemTestFixture::typeSystem();
    expect(
      $types->resolveAnyType(apache_thrift_type_rep_TypeStruct::fromShape(shape(
        'name' => apache_thrift_type_standard_TypeName::fromShape(shape(
          'typedefType' => apache_thrift_type_standard_TypeUri::fromShape(
            shape('uri' => ThriftTypeSystemTestFixture::USER_ID),
          ),
        )),
      )))
        ->isEqualIdentityTo(
          $types->userDefined(ThriftTypeSystemTestFixture::USER_ID),
        ),
    )->toBeTrue();
  }
}
