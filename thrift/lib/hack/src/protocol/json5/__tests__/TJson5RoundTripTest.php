<?hh
// (c) Meta Platforms, Inc. and affiliates. Confidential and proprietary.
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

<<Oncalls('thrift')>>
final class TJson5RoundTripTest extends WWWTest {
  use ClassLevelTest;

  // Shared cases with enum values without a name, which Hack coerces to null
  // and does not write: `{"enumValue": "(-5)"}` writes back as `{}`. Hack also
  // does not write a terse struct field that holds only default values, even
  // when the struct has an unqualified field, and reads only ASCII letters in
  // an unquoted member name.
  const keyset<string> SKIPPED_SHARED_CASES = keyset[
    'EnumUnregistered',
    'EnumI32Max',
    'EnumI32Min',
    'EnumKeyI32Limits',
    'TerseNonEmptiableStruct',
    'UnquotedUnicodeKeys',
  ];

  public static function providerSharedCase(): dict<
    string,
    shape('input' => string, 'json' => string, 'json5' => string),
  > {
    $cases = dict[];
    foreach (facebook\thrift\json5\json5_test_CONSTANTS::testCases() as $case) {
      if (C\contains_key(self::SKIPPED_SHARED_CASES, $case->name)) {
        continue;
      }
      $inputs =
        Vec\concat(vec[$case->json, $case->json5], $case->additionalInputs);
      foreach ($inputs as $i => $input) {
        $cases[$case->name.' '.$i] = shape(
          'input' => $input,
          'json' => $case->json,
          'json5' => $case->json5,
        );
      }
    }
    return $cases;
  }

  // Every input decodes, then writes back as the case's text in both modes.
  <<DataProvider('providerSharedCase')>>
  public function testSharedCase(
    string $input,
    string $json,
    string $json5,
  ): void {
    $example = self::decode($input);
    expect(TJson5Serializer::serialize($example, TJson5Mode::BASIC_JSON))
      ->toEqual($json);
    expect(TJson5Serializer::serialize($example, TJson5Mode::JSON5))
      ->toEqual($json5);
  }

  // Not shared: thrift-python orders NaN keys differently.
  public static function providerNanAndInfinityKeys(
  ): dict<string, shape('input' => string)> {
    return dict[
      'entries' => shape(
        'input' => '{"doubleAsKey": [{"key": NaN, "value": 1}, '.
          '{"key": 1.0, "value": 2}, {"key": -NaN, "value": 3}, '.
          '{"key": -1.0, "value": 4}, {"key": Infinity, "value": 5}, '.
          '{"key": -Infinity, "value": 6}]}',
      ),
      'members' => shape(
        'input' => '{"doubleAsKey": {"NaN": 1, "1": 2, "-NaN": 3, "-1": 4, '.
          '"Infinity": 5, "-Infinity": 6}}',
      ),
    ];
  }

  <<DataProvider('providerNanAndInfinityKeys')>>
  public function testNanAndInfinityKeys(string $input): void {
    expect(
      TJson5Serializer::serialize(self::decode($input), TJson5Mode::JSON5, 0),
    )->toEqual(
      '{doubleAsKey:[{key:-NaN,value:3,},{key:-Infinity,value:6,},'.
      '{key:-1.0,value:4,},{key:1.0,value:2,},{key:Infinity,value:5,},'.
      '{key:NaN,value:1,},],}',
    );
  }

  // Containers in the `'collection'` and legacy `'array'` formats, exceptions,
  // terse fields and unions.
  public static function providerOtherStruct(
  ): dict<string, shape('object' => IThriftStruct)> {
    return dict[
      'collection map' => shape(
        'object' => ObjectKeyContainerStruct::fromShape(
          shape('normal_map' => Map {'b' => 2, 'a' => 1}),
        ),
      ),
      'union set' => shape(
        'object' => ObjectKeyContainerStruct::fromShape(shape(
          'value_set' => ThriftSet::forStruct<ObjectKeyValue>()
            ->add(ObjectKeyValue::fromShape(shape('bool_value' => true)))
            ->add(new ObjectKeyValue())
            ->add(ObjectKeyValue::fromShape(shape('string_value' => 's'))),
        )),
      ),
      'legacy array set' => shape(
        'object' => CompactTestStruct::fromShape(
          shape('ints' => dict[3 => true, -1 => true]),
        ),
      ),
      'exception' => shape(
        'object' =>
          new CompactTestExn(CompactTestStruct::fromShape(shape('i1' => 1))),
      ),
      'terse fields' => shape(
        'object' => TestTerseWriteStruct::fromShape(shape(
          'a_bool' => true,
          'a_binary' => 'b',
          'set_of_ints' => Set {2},
        )),
      ),
      'terse union' => shape(
        'object' => ComplexStruct::fromShape(
          shape('a_simple_union' => (new SimpleUnion())->set_a_byte(0)),
        ),
      ),
      'terse enum' => shape(
        'object' =>
          apache\thrift\test\testset\TerseStandardEnumStruct::fromShape(
            shape('field' => apache\thrift\test\testset\Standard::value_1),
          ),
      ),
    ];
  }

  <<DataProvider('providerOtherStruct')>>
  public function testOtherStruct(IThriftStruct $object): void {
    $text = TJson5Serializer::serialize($object, TJson5Mode::JSON5, 0);
    $class = HH\get_class_from_object($object);
    $back = TJson5Serializer::deserialize($text, $class::withDefaultValues());
    expect(TJson5Serializer::serialize($back, TJson5Mode::JSON5, 0))
      ->toEqual($text);
  }

  public function testAdapters(): void {
    $object = TJson5Serializer::deserialize(
      '{"intField": 42, "reversedListField": [1, 2, 3], '.
      '"structField": {"field": 7}}',
      AdapterTest\Foo::withDefaultValues(),
    );
    expect($object->intField)->toEqual('42');
    expect($object->reversedListField)->toEqual(vec[3, 2, 1]);
    expect($object->structField)->toEqual(dict['str' => '7']);
    $back = TJson5Serializer::deserialize(
      TJson5Serializer::serialize($object),
      AdapterTest\Foo::withDefaultValues(),
    );
    expect($back->intField)->toEqual('42');
    expect($back->reversedListField)->toEqual(vec[3, 2, 1]);
    expect($back->structField)->toEqual(dict['str' => '7']);
  }

  public async function testFieldWrapper(): Awaitable<void> {
    $object = TJson5Serializer::deserialize(
      '{"wrapped_field": 5}',
      FieldWrapperTest\MyStruct::withDefaultValues(),
    );
    expect(await $object->get_wrapped_field()->genUnwrap())->toEqual(5);
    $back = TJson5Serializer::deserialize(
      TJson5Serializer::serialize($object),
      FieldWrapperTest\MyStruct::withDefaultValues(),
    );
    expect(await $back->get_wrapped_field()->genUnwrap())->toEqual(5);
  }

  private static function decode(string $input): facebook\thrift\json5\Example {
    return TJson5Serializer::deserialize(
      $input,
      facebook\thrift\json5\Example::withDefaultValues(),
    );
  }
}
