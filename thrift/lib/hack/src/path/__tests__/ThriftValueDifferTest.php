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

<<Oncalls('thrift')>>
final class ThriftValueDifferTest extends WWWTest {
  use ClassLevelTest;

  public function testEqualValuesHaveNoDifferences(): void {
    expect(ThriftValueDiffer::diff(self::record(), self::record()))->toEqual(
      vec[],
    );
  }

  /**
   * One difference per differing leaf, field, element or entry, in
   * definition, index and map order. `0.0` and `-0.0` are equal.
   */
  public function testDifferencesAndTheirPaths(): void {
    $left = self::record();
    $right = self::record(
      'b',
      vec[1, 3, 4],
      vec['y', 'z'],
      dict['p' => tuple(1, 5), 'r' => tuple(0, 0)],
      3,
      tuple('text', ThriftDynamicValue::makeString('t')),
      -0.0,
    );

    $differences = ThriftValueDiffer::diff($left, $right);

    expect(Vec\map($differences, $d ==> $d->toString()))->toEqual(vec[
      'Record.name: "a" != "b"',
      'Record.scores[1]: 2 != 3',
      'Record.scores[2]: (absent) != 4',
      'Record.tags{"x"}: "x" != (absent)',
      'Record.tags{"z"}: (absent) != "z"',
      'Record.points["p"].y: 2 != 5',
      'Record.points["q"]: {"x":3,"y":4} != (absent)',
      'Record.points["r"]: (absent) != {"x":0,"y":0}',
      'Record.rank: (absent) != 3',
      'Record.choice: {"number":1} != {"text":"t"}',
    ]);
  }

  /**
   * A difference's path selects its value on each side.
   */
  public function testPathsSelectTheDifferingValues(): void {
    $left = self::record();
    $right = self::record(
      'b',
      vec[1],
      vec['z'],
      dict['p' => tuple(1, 5)],
      3,
      tuple('number', ThriftDynamicValue::makeI32(2)),
      0.5,
    );

    $differences = ThriftValueDiffer::diff($left, $right);

    expect(C\count($differences))->toEqual(10);
    expect(Vec\map(
      $differences,
      $d ==> tuple(
        self::show($d->path()->traverse($left)),
        self::show($d->path()->traverse($right)),
      ),
    ))->toEqual(Vec\map(
      $differences,
      $d ==> tuple(self::show($d->left()), self::show($d->right())),
    ));
  }

  /**
   * The same active field compares its value; different active fields, or
   * an empty union against a set one, differ at the union.
   */
  public function testUnionFields(): void {
    expect(
      Vec\map(
        ThriftValueDiffer::diff(
          self::choice('number', ThriftDynamicValue::makeI32(1)),
          self::choice('number', ThriftDynamicValue::makeI32(2)),
        ),
        $d ==> $d->toString(),
      ),
    )->toEqual(vec['Choice.number: 1 != 2']);
    expect(
      Vec\map(
        ThriftValueDiffer::diff(
          ThriftDynamicValue::makeDefault(
            ThriftPathTestFixture::type(ThriftPathTestFixture::CHOICE),
          ),
          self::choice('number', ThriftDynamicValue::makeI32(1)),
        ),
        $d ==> $d->path()->toString(),
      ),
    )->toEqual(vec['Choice']);
  }

  public function testValuesOfDifferentTypes(): void {
    expect(
      () ==> ThriftValueDiffer::diff(
        ThriftDynamicValue::makeI32(1),
        ThriftDynamicValue::makeI64(1),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Can't compare values of type 'i32' and 'i64'",
    );
  }

  /**
   * Generated objects, typed by the linked type system.
   */
  public function testGeneratedObjects(): void {
    $point = (int $y) ==>
      apache_thrift_fixture_Point::fromShape(shape('x' => 1, 'y' => $y));

    expect(
      Vec\map(
        ThriftValueDiffer::diffStructs($point(2), $point(3)),
        $d ==> $d->toString(),
      ),
    )->toEqual(vec['Point.y: 2 != 3']);
    expect(ThriftValueDiffer::diffStructs($point(2), $point(2)))->toEqual(
      vec[],
    );
    expect(
      () ==> ThriftValueDiffer::diffStructs(
        $point(2),
        LinkedTypeSystemFixture\Holder::withDefaultValues(),
      ),
    )->toThrow(
      nameof ThriftInvalidValueException,
      "Can't compare a apache_thrift_fixture_Point with a ".
      'LinkedTypeSystemFixture\\Holder',
    );
  }

  public function testNaNLeafDiffers(): void {
    $nan = self::record(
      'a',
      vec[1, 2],
      vec['x', 'y'],
      dict['p' => tuple(1, 2), 'q' => tuple(3, 4)],
      null,
      null,
      Math\NAN,
    );
    expect(
      Vec\map(
        ThriftValueDiffer::diff($nan, $nan),
        $d ==> $d->path()->toString(),
      ),
    )->toEqual(vec['Record.ratio']);
  }

  /**
   * A NaN set element or map key differs from itself, and its path selects
   * nothing.
   */
  public function testNaNKeysDifferButCantBeTraversed(): void {
    $set_type = ThriftTypeSystem::setOf(ThriftTypeSystem::double());
    $set = ThriftDynamicValue::makeSet(
      $set_type,
      vec[ThriftDynamicValue::makeDouble(Math\NAN)],
    );
    $map_type = ThriftTypeSystem::mapOf(
      ThriftTypeSystem::double(),
      ThriftTypeSystem::i32(),
    );
    $map = ThriftDynamicValue::makeMap($map_type, vec[
      tuple(
        ThriftDynamicValue::makeDouble(Math\NAN),
        ThriftDynamicValue::makeI32(1),
      ),
    ]);
    foreach (
      vec[
        tuple($set, vec[
          'set<double>{"NaN"}: "NaN" != (absent)',
          'set<double>{"NaN"}: (absent) != "NaN"',
        ]),
        tuple($map, vec[
          'map<double, i32>["NaN"]: 1 != (absent)',
          'map<double, i32>["NaN"]: (absent) != 1',
        ]),
      ] as list($value, $expected)
    ) {
      $differences = ThriftValueDiffer::diff($value, $value);
      expect(Vec\map($differences, $d ==> $d->toString()))->toEqual($expected);
      foreach ($differences as $difference) {
        expect($difference->path()->traverse($value))->toBeNull();
      }
    }
  }

  public function testEmptyUnionsAreEqual(): void {
    $empty = ThriftDynamicValue::makeDefault(
      ThriftPathTestFixture::type(ThriftPathTestFixture::CHOICE),
    );
    expect(ThriftValueDiffer::diff($empty, $empty))->toEqual(vec[]);
  }

  private static function show(?IThriftDynamicValue $value): string {
    return $value is null
      ? 'null'
      : ThriftDynamicSerializer::serialize(
          $value,
          ThriftDynamicProtocol::SIMPLE_JSON,
        );
  }

  private static function record(
    string $name = 'a',
    vec<int> $scores = vec[1, 2],
    vec<string> $tags = vec['x', 'y'],
    dict<string, (int, int)> $points =
      dict['p' => tuple(1, 2), 'q' => tuple(3, 4)],
    ?int $rank = null,
    ?(string, IThriftDynamicValue) $choice = null,
    float $ratio = 0.0,
  ): IThriftDynamicValue {
    $fields = dict[
      'name' => ThriftDynamicValue::makeString($name),
      'scores' => ThriftDynamicValue::makeList(
        ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
        Vec\map($scores, $s ==> ThriftDynamicValue::makeI32($s)),
      ),
      'tags' => ThriftDynamicValue::makeSet(
        ThriftTypeSystem::setOf(ThriftTypeSystem::string()),
        Vec\map($tags, $t ==> ThriftDynamicValue::makeString($t)),
      ),
      'points' => ThriftDynamicValue::makeMap(
        ThriftTypeSystem::mapOf(
          ThriftTypeSystem::string(),
          ThriftPathTestFixture::type(ThriftPathTestFixture::POINT),
        ),
        Vec\map_with_key(
          $points,
          ($key, $xy) ==> tuple(
            ThriftDynamicValue::makeString($key),
            ThriftDynamicValue::makeStruct(
              ThriftPathTestFixture::type(ThriftPathTestFixture::POINT)
                as ThriftStructTypeRef,
              dict[
                'x' => ThriftDynamicValue::makeI32($xy[0]),
                'y' => ThriftDynamicValue::makeI32($xy[1]),
              ],
            ),
          ),
        ),
      ),
      'choice' => $choice is null
        ? self::choice('number', ThriftDynamicValue::makeI32(1))
        : self::choice($choice[0], $choice[1]),
      'ratio' => ThriftDynamicValue::makeDouble($ratio),
    ];
    if ($rank is nonnull) {
      $fields['rank'] = ThriftDynamicValue::makeI32($rank);
    }
    return ThriftDynamicValue::makeStruct(
      ThriftPathTestFixture::type(ThriftPathTestFixture::RECORD)
        as ThriftStructTypeRef,
      $fields,
    );
  }

  private static function choice(
    string $name,
    IThriftDynamicValue $value,
  ): IThriftDynamicValue {
    return ThriftDynamicValue::makeUnion(
      ThriftPathTestFixture::type(ThriftPathTestFixture::CHOICE)
        as ThriftUnionTypeRef,
      $name,
      $value,
    );
  }
}
