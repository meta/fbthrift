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
final class TJson5DecodeTest extends WWWTest {
  use ClassLevelTest;

  const ThriftStructTypes::TGenericSpec EXAMPLE_SPEC = shape(
    'type' => TType::STRUCT,
    'class' => facebook\thrift\json5\Example::class,
  );

  // Shared cases whose expected value Hack cannot hold.
  const dict<string, string> SKIPPED_SHARED_CASES = dict[
    'UnqualifiedFieldsWithDefaultValues' =>
      'the expected constant leaves unset unqualified struct and enum fields '.
      'null, while the decoded value holds the defaults the text spells out',
    'TerseFieldsEmpty' =>
      'the expected constant leaves unset terse enum, union and struct '.
      'fields null, while the decoded value holds the empty values the text '.
      'spells out',
    'TerseNonEmptiableStruct' =>
      'Hack does not write a terse struct field that holds only default '.
      'values, even when the struct has an unqualified field',
  ];

  public static function providerSharedCase(): dict<string, shape(
    'input' => string,
    'expected' => ?facebook\thrift\json5\Example,
  )> {
    $cases = dict[];
    foreach (facebook\thrift\json5\json5_test_CONSTANTS::testCases() as $case) {
      if (C\contains_key(self::SKIPPED_SHARED_CASES, $case->name)) {
        continue;
      }
      // A generated constant spells a `float` in its shortest form, like
      // `-1.0000001` in `FloatNegativeNearBinary32Midpoint`, while the decoder
      // gives the binary32 value, `-1.00000011920928955078125`; Compact rounds
      // the constant the same way. Cases with unnamed enum values, like
      // `EnumUnregistered`, hold null there, and cases without an example, like
      // `NaN`, check only that their inputs are accepted.
      $example = $case->example;
      $expected = $example is null
        ? null
        : TCompactSerializer::deserialize(
            TCompactSerializer::serialize($example),
            facebook\thrift\json5\Example::withDefaultValues(),
          );
      $inputs =
        Vec\concat(vec[$case->json, $case->json5], $case->additionalInputs);
      foreach ($inputs as $i => $input) {
        $cases[$case->name.' '.$i] =
          shape('input' => $input, 'expected' => $expected);
      }
    }
    return $cases;
  }

  // Every input of every shared case decodes, to its example if it has one.
  <<DataProvider('providerSharedCase')>>
  public function testSharedCase(
    string $input,
    ?facebook\thrift\json5\Example $expected,
  ): void {
    $actual = self::decode($input);
    if ($expected is nonnull) {
      self::expectSameExample($actual, $expected);
    }
  }

  // Shared negative cases that Hack accepts: like its other protocols, Hack
  // skips unknown union members without counting them, so
  // `{"unionValue": {"intValue": 1, "unknown": 2}}` reads as `intValue` 1.
  const keyset<string> ACCEPTED_NEGATIVE_CASES = keyset[
    'EmptyUnionMultipleFields',
    'UnionKnownThenUnknownField',
    'UnionUnknownThenKnownField',
  ];

  public static function providerRejected(
  ): dict<string, shape('input' => string)> {
    $lists = dict[
      'enum' =>
        facebook\thrift\json5\json5_negative_test_CONSTANTS::enumValidationNegativeCases(),
      'type' =>
        facebook\thrift\json5\json5_negative_test_CONSTANTS::typeValidationNegativeCases(),
      'type mismatch' =>
        facebook\thrift\json5\json5_negative_test_CONSTANTS::typeMismatchNegativeCases(),
      'format' =>
        facebook\thrift\json5\json5_negative_test_CONSTANTS::formatValidationNegativeCases(),
      'overflow' =>
        facebook\thrift\json5\json5_negative_test_CONSTANTS::overflowValidationNegativeCases(),
      'utf8' =>
        facebook\thrift\json5\json5_negative_test_CONSTANTS::invalidUtf8NegativeCases(),
    ];
    $cases = dict[];
    foreach ($lists as $list => $list_cases) {
      foreach ($list_cases as $case) {
        if (!C\contains_key(self::ACCEPTED_NEGATIVE_CASES, $case->name)) {
          $cases[$list.': '.$case->name] = shape('input' => $case->json);
        }
      }
    }
    // A name may not start with a digit, and the text is no id either.
    $cases['field name starting with a digit'] =
      shape('input' => '{"1abc": 1}');
    return $cases;
  }

  <<DataProvider('providerRejected')>>
  public function testRejected(string $input): void {
    expect(() ==> self::decode($input))->toThrow(nameof TProtocolException);
  }

  public static function providerHackLocalCase(): dict<
    string,
    shape('input' => string, 'expected' => facebook\thrift\json5\Example),
  > {
    return dict[
      // As `ACCEPTED_NEGATIVE_CASES` says.
      'unknown union member' => shape(
        'input' => '{"unionValue": {"intValue": 1, "unknown": 2}}',
        'expected' => facebook\thrift\json5\Example::fromShape(shape(
          'unionValue' =>
            (new facebook\thrift\json5\ExampleUnion())->set_intValue(1),
        )),
      ),
      'single-quoted scalars' => shape(
        'input' => "{\"i64Value\": '42', \"boolValue\": 'true'}",
        'expected' => facebook\thrift\json5\Example::fromShape(
          shape('i64Value' => 42, 'boolValue' => true),
        ),
      ),
      'object map with several entries' => shape(
        'input' => '{"i32AsKey": {"1": 2, "3": 4}}',
        'expected' => facebook\thrift\json5\Example::fromShape(
          shape('i32AsKey' => dict[1 => 2, 3 => 4]),
        ),
      ),
      'repeated member replaces' => shape(
        'input' =>
          '{"listValue": [{"nested": "a"}], "listValue": [{"nested": "b"}]}',
        'expected' => facebook\thrift\json5\Example::fromShape(
          shape(
            'listValue' => vec[
              facebook\thrift\json5\Nested::fromShape(shape('nested' => 'b')),
            ],
          ),
        ),
      ),
      // Accepted, as the spec accepts enum values without a name, but Hack
      // coerces them to null, which drops the map entries holding them.
      'unknown enum value' => shape(
        'input' => '{"enumValue": "SomeName (-5)"}',
        'expected' => facebook\thrift\json5\Example::fromShape(shape()),
      ),
      'unknown enum map entries' => shape(
        'input' => '{"enumAsKey": {"(-5)": "ONE", "TWO": -5, "ONE": "TWO"}}',
        'expected' => facebook\thrift\json5\Example::fromShape(shape(
          'enumAsKey' => dict[
            facebook\thrift\json5\Enum::ONE => facebook\thrift\json5\Enum::TWO,
          ],
        )),
      ),
    ];
  }

  <<DataProvider('providerHackLocalCase')>>
  public function testHackLocalCase(
    string $input,
    facebook\thrift\json5\Example $expected,
  ): void {
    self::expectSameExample(self::decode($input), $expected);
  }

  public static function providerTopLevelEnum(
  ): dict<string, shape('input' => string, 'expected' => ?int)> {
    return dict[
      'name and value' => shape('input' => '"ONE (1)"', 'expected' => 1),
      'name' => shape('input' => '"TWO"', 'expected' => 2),
      'value' => shape('input' => '3', 'expected' => 3),
      'unknown name' => shape('input' => '"THREE"', 'expected' => null),
      'mismatched name and value' =>
        shape('input' => '"ONE (2)"', 'expected' => null),
      'trailing content' => shape('input' => '"ONE", 1', 'expected' => null),
    ];
  }

  <<DataProvider('providerTopLevelEnum')>>
  public function testTopLevelEnum(string $input, ?int $expected): void {
    $decode = () ==> TJson5Serializer::deserializeData(
      $input,
      shape('type' => TType::I32, 'enum' => nameof facebook\thrift\json5\Enum),
    );
    if ($expected is null) {
      expect($decode)->toThrow(nameof TProtocolException);
    } else {
      expect($decode())->toEqual($expected);
    }
  }

  // Checked directly: reading a value this long takes about a minute.
  public function testLongBase64(): void {
    $data = Str\repeat('QUJD', 70000);
    expect(TJson5Protocol::isValidBase64($data))->toBeTrue();
    expect(TJson5Protocol::isValidBase64($data.'QQ=='))->toBeTrue();
    expect(TJson5Protocol::isValidBase64($data.'Q'))->toBeFalse();
  }

  private static function decode(string $input): facebook\thrift\json5\Example {
    return TJson5Serializer::deserialize(
      $input,
      facebook\thrift\json5\Example::withDefaultValues(),
    );
  }

  // The canonical Compact bytes see unset fields and the signs of zero and
  // NaN; `toBePHPEqual()` sees float32 rounding, which writing a `FLOAT`
  // hides.
  private static function expectSameExample(
    facebook\thrift\json5\Example $actual,
    facebook\thrift\json5\Example $expected,
  ): void {
    $spec = self::EXAMPLE_SPEC;
    expect(ThriftKeySerializer::serialize($actual, TType::STRUCT, $spec))
      ->toEqual(
        ThriftKeySerializer::serialize($expected, TType::STRUCT, $spec),
      );
    expect($actual)->toBePHPEqual($expected);
  }
}
