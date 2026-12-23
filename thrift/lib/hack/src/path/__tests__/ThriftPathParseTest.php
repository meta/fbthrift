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

module thrift.path;

/**
 * Ported from the parse tests of C++ `PathTest`.
 */
<<Oncalls('thrift')>>
final class ThriftPathParseTest extends WWWTest {
  use ClassLevelTest;

  public static function provideRoundTrips(): dict<string, shape(
    'root_type' => ThriftTypeRef,
    'path' => string,
    'target_type' => string,
    'step_count' => int,
  )> {
    $my_struct = ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT);
    $profile = ThriftPathTestFixture::USER_PROFILE;
    $int_map = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::i32(),
      ThriftTypeSystem::string(),
    );
    $cases = vec[
      shape(
        'root_type' => ThriftTypeSystem::bool(),
        'path' => 'bool',
        'target_type' => 'bool',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::byte(),
        'path' => 'byte',
        'target_type' => 'byte',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::i16(),
        'path' => 'i16',
        'target_type' => 'i16',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::i32(),
        'path' => 'i32',
        'target_type' => 'i32',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::i64(),
        'path' => 'i64',
        'target_type' => 'i64',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::float(),
        'path' => 'float',
        'target_type' => 'float',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::double(),
        'path' => 'double',
        'target_type' => 'double',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::string(),
        'path' => 'string',
        'target_type' => 'string',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::binary(),
        'path' => 'binary',
        'target_type' => 'binary',
        'step_count' => 0,
      ),
      shape(
        'root_type' => ThriftTypeSystem::any(),
        'path' => 'any',
        'target_type' => 'any',
        'step_count' => 0,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct',
        'target_type' => ThriftPathTestFixture::MY_STRUCT,
        'step_count' => 0,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users',
        'target_type' => 'map<string, '.$profile.'>',
        'step_count' => 1,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users["alice"]',
        'target_type' => $profile,
        'step_count' => 2,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users{"alice"}',
        'target_type' => 'string',
        'step_count' => 2,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users["alice"].scores[0]',
        'target_type' => 'i32',
        'step_count' => 4,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users["alice"].tags{-42}',
        'target_type' => 'i32',
        'step_count' => 4,
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users["alice"].metadata['.$profile.'].name',
        'target_type' => 'string',
        'step_count' => 5,
      ),
      shape(
        'root_type' =>
          ThriftPathTestFixture::type(ThriftPathTestFixture::BOOL_PREFIX),
        'path' => 'boolRecord.value',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' => ThriftTypeSystem::any(),
        'path' => 'any['.ThriftPathTestFixture::BOOL_PREFIX.'].value',
        'target_type' => 'i32',
        'step_count' => 2,
      ),
      shape(
        'root_type' =>
          ThriftPathTestFixture::type(ThriftPathTestFixture::LIST_ALIAS),
        'path' => 'IntList[2]',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' =>
          ThriftPathTestFixture::type(ThriftPathTestFixture::SET_ALIAS),
        'path' => 'IntSet{3}',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' =>
          ThriftPathTestFixture::type(ThriftPathTestFixture::MAP_ALIAS),
        'path' => 'IntMap[4]',
        'target_type' => 'string',
        'step_count' => 1,
      ),
      shape(
        'root_type' => ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        'path' => 'list<i32>[42]',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' => ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        'path' => 'list<i32>[9223372036854775807]',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' => ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
        'path' => 'set<string>{"hello"}',
        'target_type' => 'string',
        'step_count' => 1,
      ),
      shape(
        'root_type' => $int_map,
        'path' => 'map<i32, string>{-42}',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' => $int_map,
        'path' => 'map<i32, string>[42]',
        'target_type' => 'string',
        'step_count' => 1,
      ),
      shape(
        'root_type' => ThriftTypeSystem::mapOf(
          ThriftTypeSystem::string(),
          ThriftTypeSystem::listOf(
            ThriftTypeSystem::setOf(ThriftTypeSystem::i64()),
          ),
        ),
        'path' => 'map<string, list<set<i64>>>["key"][3]{-1}',
        'target_type' => 'i64',
        'step_count' => 3,
      ),
      shape(
        'root_type' => ThriftTypeSystem::mapOf(
          ThriftTypeSystem::string(),
          ThriftTypeSystem::i32(),
        ),
        'path' => 'map<string, i32>["a.b[0]{\"x\"}"]',
        'target_type' => 'i32',
        'step_count' => 1,
      ),
      shape(
        'root_type' => ThriftTypeSystem::mapOf(
          ThriftTypeSystem::string(),
          ThriftTypeSystem::mapOf(
            ThriftTypeSystem::i32(),
            ThriftTypeSystem::string(),
          ),
        ),
        'path' => 'map<string, map<i32, string>>["a"]{-7}',
        'target_type' => 'i32',
        'step_count' => 2,
      ),
      shape(
        'root_type' => ThriftTypeSystem::mapOf(
          ThriftPathTestFixture::type(ThriftPathTestFixture::ID),
          ThriftTypeSystem::string(),
        ),
        'path' => 'map<Id, string>[7]',
        'target_type' => 'string',
        'step_count' => 1,
      ),
    ];
    return Dict\pull($cases, $case ==> $case, $case ==> $case['path']);
  }

  <<DataProvider('provideRoundTrips')>>
  public function testRoundTrip(
    ThriftTypeRef $root_type,
    string $path,
    string $target_type,
    int $step_count,
  ): void {
    $parsed = self::parse($root_type, $path);
    expect($parsed->toString())->toEqual($path);
    expect($parsed->currentType()->typeName())->toEqual($target_type);
    expect(C\count($parsed->path()->components()))->toEqual($step_count);
  }

  public function testComponentsWithOrWithoutRootName(): void {
    $steps = '.users["alice"].metadata['.
      ThriftPathTestFixture::USER_PROFILE.
      '].scores[2]';
    foreach (vec['MyStruct'.$steps, $steps] as $path) {
      $components = self::parse(
        ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT),
        $path,
      )->path()->components();
      expect(C\count($components))->toEqual(6);
      $users = $components[0] as ThriftPathFieldAccess;
      expect($users->field()->name())->toEqual('users');
      expect($users->field()->id())->toEqual(1);
      expect($users->structuredType()->typeName())
        ->toEqual(ThriftPathTestFixture::MY_STRUCT);
      expect(($components[1] as ThriftPathMapValue)->key()->asString())
        ->toEqual('alice');
      $metadata = $components[2] as ThriftPathFieldAccess;
      expect($metadata->field()->name())->toEqual('metadata');
      expect($metadata->field()->id())->toEqual(4);
      expect($metadata->structuredType()->typeName())
        ->toEqual(ThriftPathTestFixture::USER_PROFILE);
      expect(($components[3] as ThriftPathAnyType)->type()->typeName())
        ->toEqual(ThriftPathTestFixture::USER_PROFILE);
      $scores = $components[4] as ThriftPathFieldAccess;
      expect($scores->field()->name())->toEqual('scores');
      expect($scores->field()->id())->toEqual(2);
      expect($scores->structuredType()->typeName())
        ->toEqual(ThriftPathTestFixture::USER_PROFILE);
      expect(($components[5] as ThriftPathListElement)->index())->toEqual(2);
    }
  }

  /**
   * The error, as C++ words it up to the key-literal detail. Indexes stop at
   * 2^63 - 1, where C++ reads up to 2^64 - 1.
   */
  public static function provideInvalidPaths(): dict<string, shape(
    'root_type' => ThriftTypeRef,
    'path' => string,
    'message' => string,
  )> {
    $my_struct = ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT);
    $list = ThriftTypeSystem::listOf(ThriftTypeSystem::i32());
    $set = ThriftTypeSystem::setOf(ThriftTypeSystem::string());
    $map = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::i32(),
      ThriftTypeSystem::string(),
    );
    $any = ThriftTypeSystem::any();
    $profile = ThriftPathTestFixture::USER_PROFILE;
    $cases = vec[
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.',
        'message' => 'Invalid identifier: ',
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.unknown',
        'message' =>
          'Invalid field name `unknown` in traversal of structured type '.
          '`meta.com/thrift/test/MyStruct`: ',
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users.',
        'message' => 'Invalid map traversal: .',
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users["alice"]name',
        'message' => 'Invalid structured traversal: name',
      ),
      shape(
        'root_type' => $my_struct,
        'path' => 'MyStruct.users-name',
        'message' => 'Invalid map traversal: -name',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[]',
        'message' => 'Invalid list traversal: ]',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[-1]',
        'message' => 'Invalid list traversal: -1]',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[abc]',
        'message' => 'Invalid list traversal: abc]',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[1',
        'message' => 'Invalid list traversal: ',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[1]trailing',
        'message' => 'Invalid traversal target: trailing',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[184467440737095516160]',
        'message' => 'Invalid list traversal: 184467440737095516160]',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32>[9223372036854775808]',
        'message' => 'Invalid list traversal: 9223372036854775808]',
      ),
      shape(
        'root_type' => $set,
        'path' => 'set<string>["value"]',
        'message' => 'Invalid set traversal: ["value"]',
      ),
      shape(
        'root_type' => $set,
        'path' => 'set<string>{"value"]',
        'message' => 'Invalid set traversal: ]',
      ),
      shape(
        'root_type' => $set,
        'path' => 'set<string>{not-json}',
        'message' => 'Invalid serialized value literal',
      ),
      shape(
        'root_type' => $set,
        'path' => 'set<string>{"value',
        'message' => 'Invalid serialized value literal',
      ),
      shape(
        'root_type' => $set,
        'path' => 'set<string>{"value"}trailing',
        'message' => 'Invalid traversal target: trailing',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32, string>(42)',
        'message' => 'Invalid map traversal: (42)',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32, string>{"wrong type"}',
        'message' => 'Invalid serialized value literal',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32, string>[42',
        'message' => 'Invalid map value traversal: ',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32, string>{42]',
        'message' => 'Invalid map key traversal: ]',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32, string>[42]trailing',
        'message' => 'Invalid traversal target: trailing',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<i32[0]',
        'message' => 'Invalid container name: i32[0]',
      ),
      shape(
        'root_type' => $list,
        'path' => 'list<list<i32>[0]',
        'message' => 'Invalid container name: list<i32>[0]',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32 string>[42]',
        'message' => 'Invalid map name: i32 string>[42]',
      ),
      shape(
        'root_type' => $map,
        'path' => 'map<i32, string[42]',
        'message' => 'Invalid map name: string[42]',
      ),
      shape(
        'root_type' => $any,
        'path' => 'any[]',
        'message' => 'Invalid type name: ',
      ),
      shape(
        'root_type' => $any,
        'path' => 'any['.$profile,
        'message' => 'Invalid any traversal: '.$profile,
      ),
      shape(
        'root_type' => $any,
        'path' => 'any[list<i32,junk>]',
        'message' => 'Invalid container element type: ,junk',
      ),
      shape(
        'root_type' => $any,
        'path' => 'any['.$profile.']trailing',
        'message' => 'Invalid structured traversal: trailing',
      ),
      shape(
        'root_type' => ThriftTypeSystem::bool(),
        'path' => 'bool.value',
        'message' => 'Invalid traversal target: .value',
      ),
      shape(
        'root_type' => ThriftTypeSystem::i32(),
        'path' => 'i32[0]',
        'message' => 'Invalid traversal target: [0]',
      ),
      shape(
        'root_type' => ThriftTypeSystem::string(),
        'path' => 'string{"value"}',
        'message' => 'Invalid traversal target: {"value"}',
      ),
    ];
    return Dict\pull($cases, $case ==> $case, $case ==> $case['path']);
  }

  <<DataProvider('provideInvalidPaths')>>
  public function testInvalidPath(
    ThriftTypeRef $root_type,
    string $path,
    string $message,
  ): void {
    expect(() ==> self::parse($root_type, $path))
      ->toThrow(nameof ThriftInvalidPathAccessException, $message);
  }

  public function testIndexWithLeadingZeros(): void {
    $parsed = self::parse(
      ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      'list<i32>[007]',
    );
    expect(
      (
        C\firstx($parsed->path()->components()) as ThriftPathListElement
      )->index(),
    )
      ->toEqual(7);
  }

  public function testUnknownAnyTypeIsInvalidType(): void {
    expect(
      () ==> self::parse(ThriftTypeSystem::any(), 'any[unknown.example/Type]'),
    )->toThrow(nameof ThriftInvalidTypeException);
  }

  public function testErrorQuotesTheUnreadText(): void {
    expect(
      () ==> self::parse(
        ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT),
        'MyStruct.users[7]',
      ),
    )->toThrow(nameof ThriftInvalidPathAccessException, ': 7]');
  }

  public function testInvalidKeyLiteralKeepsItsCause(): void {
    $e = expect(
      () ==> self::parse(
        ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
        'set<string>{not-json}',
      ),
    )->toThrow(nameof ThriftInvalidPathAccessException);
    expect(Str\ends_with($e->getMessage(), '): not-json}'))->toBeTrue();
    expect($e->getPrevious())->toBeInstanceOf(nameof TException);
  }

  private static function parse(
    ThriftTypeRef $root_type,
    string $path,
  ): ThriftPathBuilder {
    return ThriftPathBuilder::fromString(
      ThriftPathTestFixture::typeSystem(),
      $root_type,
      $path,
    );
  }
}
