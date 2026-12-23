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
 * Ported from the path tests of C++ `PathTest`.
 */
<<Oncalls('thrift')>>
final class ThriftPathTest extends WWWTest {
  use ClassLevelTest;

  public function testTargetTypeTracksTraversal(): void {
    $profile = ThriftPathTestFixture::type(ThriftPathTestFixture::USER_PROFILE);
    $users = ThriftPathTestFixture::myStruct()->enterField('users');
    $alice = $users->enterMapValue('alice');
    $metadata = $alice->enterField('metadata');
    expect(Vec\map(
      vec[
        ThriftPathTestFixture::myStruct(),
        $users,
        $users->enterMapKey('alice'),
        $alice,
        $alice->enterField('scores'),
        $alice->enterField('scores')->enterListElement(0),
        $alice->enterField('tags'),
        $alice->enterField('tags')->enterSetElement(42),
        $metadata,
        $metadata->enterAnyType($profile),
      ],
      $b ==> $b->path()->targetType()->typeName(),
    ))->toEqual(vec[
      ThriftPathTestFixture::MY_STRUCT,
      'map<string, '.ThriftPathTestFixture::USER_PROFILE.'>',
      'string',
      ThriftPathTestFixture::USER_PROFILE,
      'list<i32>',
      'i32',
      'set<i32>',
      'i32',
      'any',
      ThriftPathTestFixture::USER_PROFILE,
    ]);
  }

  public function testTargetTypeIgnoresTypeContexts(): void {
    $strings = ThriftTypeSystem::listOf(ThriftTypeSystem::string());
    $context = ThriftPathTestFixture::myStruct()->enterTypeContext($strings);
    expect($context->path()->targetType()->typeName())
      ->toEqual(ThriftPathTestFixture::MY_STRUCT);
    expect(
      ThriftPathTestFixture::myStruct()
        ->enterField('users')
        ->enterTypeContext($strings)
        ->path()
        ->targetType()
        ->typeName(),
    )->toEqual('map<string, '.ThriftPathTestFixture::USER_PROFILE.'>');
    expect($context->enterListElement(0)->path()->targetType()->typeName())
      ->toEqual('string');
  }

  /**
   * Builders are immutable: a path taken earlier doesn't change when its
   * builder takes more steps.
   */
  public function testPathOutlivesLaterSteps(): void {
    $scores = ThriftPathTestFixture::myStruct()
      ->enterField('users')
      ->enterMapValue('alice')
      ->enterField('scores');
    $path = $scores->enterListElement(0)->path();
    $scores->enterListElement(1);
    expect($path->toString())->toEqual('MyStruct.users["alice"].scores[0]');
    expect($scores->path()->toString())
      ->toEqual('MyStruct.users["alice"].scores');
  }

  public function testInspectComponents(): void {
    $my_struct = ThriftPathTestFixture::type(ThriftPathTestFixture::MY_STRUCT);
    $profile = ThriftPathTestFixture::type(ThriftPathTestFixture::USER_PROFILE);
    $path = ThriftPathTestFixture::myStruct()
      ->enterField('users')
      ->enterMapValue('alice')
      ->enterField('metadata')
      ->enterAnyType($profile)
      ->enterField('scores')
      ->enterListElement(2)
      ->path();
    expect($path->rootType()->isEqualIdentityTo($my_struct))->toBeTrue();
    $components = $path->components();
    expect(C\count($components))->toEqual(6);

    $users = $components[0] as ThriftPathFieldAccess;
    expect($users->structuredType()->isEqualIdentityTo($my_struct))
      ->toBeTrue();
    expect($users->field()->id())->toEqual(1);
    expect($users->field()->name())->toEqual('users');
    expect($users->field()->type()->isMap())->toBeTrue();
    expect(($components[1] as ThriftPathMapValue)->key()->asString())
      ->toEqual('alice');
    expect(
      ($components[3] as ThriftPathAnyType)->type()
        ->isEqualIdentityTo($profile),
    )->toBeTrue();
    expect(($components[5] as ThriftPathListElement)->index())->toEqual(2);

    $map_key = ThriftPathTestFixture::myStruct()
      ->enterField('counts')
      ->enterMapKey(42)
      ->path();
    expect(
      (C\lastx($map_key->components()) as ThriftPathMapKey)->key()->asI32(),
    )
      ->toEqual(42);
    $set_element = ThriftPathBuilder::forType(
      ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
    )
      ->enterSetElement('value')
      ->path();
    expect(
      (C\firstx($set_element->components()) as ThriftPathSetElement)
        ->value()
        ->asString(),
    )->toEqual('value');
  }
}
