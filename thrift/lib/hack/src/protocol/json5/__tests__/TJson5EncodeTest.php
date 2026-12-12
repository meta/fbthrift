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

<<Oncalls('thrift')>>
final class TJson5EncodeTest extends WWWTest {
  use ClassLevelTest;

  const dict<string, string> SKIPPED_SHARED_CASES = dict[
    'EnumUnregistered' => 'Hack coerces an enum value without a name to null',
    'EnumI32Max' => 'Hack coerces an enum value without a name to null',
    'EnumI32Min' => 'Hack coerces an enum value without a name to null',
    'UnqualifiedFieldsWithDefaultValues' =>
      'Hack leaves unset unqualified struct and enum fields null and does '.
      'not write them; the expected text has their default values',
    'TerseNonEmptiableStruct' =>
      'Hack does not write a terse struct field that holds only default '.
      'values, even when the struct has an unqualified field',
  ];

  // `name => (object, basic JSON, JSON5)` as one case per mode.
  private static function inBothModes<T as IThriftStruct>(
    dict<string, (T, string, string)> $cases,
  ): dict<
    string,
    shape('object' => T, 'mode' => TJson5Mode, 'expected' => string),
  > {
    $result = dict[];
    foreach ($cases as $name => list($object, $json, $json5)) {
      $result['basic JSON: '.$name] = shape(
        'object' => $object,
        'mode' => TJson5Mode::BASIC_JSON,
        'expected' => $json,
      );
      $result['JSON5: '.$name] = shape(
        'object' => $object,
        'mode' => TJson5Mode::JSON5,
        'expected' => $json5,
      );
    }
    return $result;
  }

  public static function providerSharedTestCases(): dict<string, shape(
    'object' => facebook\thrift\json5\Example,
    'mode' => TJson5Mode,
    'expected' => string,
  )> {
    $cases = dict[];
    foreach (facebook\thrift\json5\json5_test_CONSTANTS::testCases() as $case) {
      $example = $case->example;
      if (
        $example is nonnull &&
        !C\contains_key(self::SKIPPED_SHARED_CASES, $case->name)
      ) {
        $cases[$case->name] = tuple($example, $case->json, $case->json5);
      }
    }
    // TJson5Writer still writes identifier member names unquoted in JSON5.
    return Dict\filter(
      self::inBothModes($cases),
      $case ==> $case['mode'] === TJson5Mode::BASIC_JSON,
    );
  }

  <<DataProvider('providerSharedTestCases')>>
  public function testSharedTestCases(
    facebook\thrift\json5\Example $object,
    TJson5Mode $mode,
    string $expected,
  ): void {
    expect(TJson5Serializer::serialize($object, $mode))->toEqual($expected);
  }

  public function testScalars(): void {
    expect(TJson5Serializer::serializeData(true, shape('type' => TType::BOOL)))
      ->toEqual('true');
    expect(TJson5Serializer::serializeData(
      facebook\thrift\json5\Enum::ONE,
      shape('type' => TType::I32, 'enum' => nameof facebook\thrift\json5\Enum),
    ))->toEqual('"ONE (1)"');
    $binary = shape('type' => TType::STRING, 'is_binary' => true);
    expect(TJson5Serializer::serializeData("\xff", $binary))
      ->toEqual("{\n  \"base64url\": \"_w\"\n}");
    // A C1 control character, U+0085, is not printable.
    expect(TJson5Serializer::serializeData("a\u{85}b", $binary))
      ->toEqual("{\n  \"base64url\": \"YcKFYg\"\n}");
  }

  public static function providerUnindented(): dict<string, shape(
    'object' => IThriftStruct,
    'mode' => TJson5Mode,
    'expected' => string,
  )> {
    $negative_zero = (float)'-0';
    return self::inBothModes(dict[
      'float set elements' => tuple(
        ObjectKeyContainerStruct::fromShape(shape(
          'float_set' => ThriftSet::forFloat()
            ->add(0.1)
            ->add(0.0),
        )),
        '{"float_set":[0.0,0.1],"normal_field":"","normal_map":{}}',
        '{float_set:[0.0,0.1,],normal_field:"",normal_map:{},}',
      ),
      'collection map in key order' => tuple(
        ObjectKeyContainerStruct::fromShape(
          shape('normal_map' => Map {'b' => 2, 'a' => 1}),
        ),
        '{"normal_field":"","normal_map":{"a":1,"b":2}}',
        '{normal_field:"",normal_map:{a:1,b:2,},}',
      ),
      'legacy array set' => tuple(
        CompactTestStruct::fromShape(
          shape('ints' => dict[3 => true, -1 => true]),
        ),
        '{"ints":[-1,3]}',
        '{ints:[-1,3,],}',
      ),
      // Like the other protocols, values out of the field's range are written
      // as they are.
      'i32 out of range' => tuple(
        facebook\thrift\json5\Example::fromShape(
          shape('i32Value' => Math\INT32_MAX + 1),
        ),
        '{"i32Value":2147483648}',
        '{i32Value:2147483648,}',
      ),
      // `-0.0` counts as empty, as in the other Hack protocols.
      'terse negative zero' => tuple(
        TestTerseWriteStruct::fromShape(shape(
          'a_float' => $negative_zero,
          'a_double' => $negative_zero,
        )),
        '{}',
        '{}',
      ),
    ]);
  }

  <<DataProvider('providerUnindented')>>
  public function testUnindented(
    IThriftStruct $object,
    TJson5Mode $mode,
    string $expected,
  ): void {
    expect(TJson5Serializer::serialize($object, $mode, 0))->toEqual($expected);
  }

  // Hack code cannot assign an enum value without a name, but the HHVM compact
  // extension keeps one when decoding.
  public function testEnumValueWithoutName(): void {
    $object = TCompactSerializer::deserialize(
      "\x15\x54\0", // field 1: i32 42
      apache\thrift\test\testset\StandardEnumStruct::withDefaultValues(),
    );
    expect(TJson5Serializer::serialize($object, TJson5Mode::BASIC_JSON, 0))
      ->toEqual('{"field":"(42)"}');
  }

  public function testTwoValuesThroughOneProtocol(): void {
    $buffer = new TMemoryBuffer();
    $protocol = new TJson5Protocol($buffer);
    facebook\thrift\json5\Example::fromShape(shape('i64Value' => 1))
      ->write($protocol);
    facebook\thrift\json5\Example::fromShape(shape('i64Value' => 2))
      ->write($protocol);
    expect($buffer->getBuffer())->toEqual('{"i64Value":1}{"i64Value":2}');
  }
}
