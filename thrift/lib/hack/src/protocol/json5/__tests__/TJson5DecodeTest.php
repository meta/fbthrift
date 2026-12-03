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

  public static function providerHackLocalCase(): dict<
    string,
    shape('input' => string, 'expected' => facebook\thrift\json5\Example),
  > {
    return dict[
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
