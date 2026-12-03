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
final class TJson5WriterTest extends WWWTest {
  use ClassLevelTest;

  // Each case runs as basic JSON and as JSON5:
  // `(indent width, writes, basic JSON output, JSON5 output)`.
  private static function presetCases(
  ): dict<string, (int, (function(TJson5Writer): void), string, string)> {
    return dict[
      'Bool' =>
        tuple(2, (TJson5Writer $w) ==> $w->writeBool(true), 'true', 'true'),
      'StringWithEscapes' => tuple(
        2,
        (TJson5Writer $w) ==> $w->writeString("Say \"\nHello\"!"),
        '"Say \"\nHello\"!"',
        '"Say \"\nHello\"!"',
      ),
      // Only `"`, `\` and characters below U+0020 are escaped.
      'Escapes' => tuple(
        0,
        (TJson5Writer $w) ==> $w->writeString("/\x01\x08\t\x7F\u{E9}"),
        "\"/\\u0001\\b\\t\x7F\u{E9}\"",
        "\"/\\u0001\\b\\t\x7F\u{E9}\"",
      ),
      'EmptyContainers' => tuple(
        2,
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('empty');
          $w->writeString('');
          $w->writeObjectName('emptyObj');
          $w->writeObjectBegin();
          $w->writeObjectEnd();
          $w->writeObjectName('emptyList');
          $w->writeListBegin();
          $w->writeListEnd();
          $w->writeObjectEnd();
        },
        <<<'JSON'
{
  "empty": "",
  "emptyObj": {},
  "emptyList": []
}
JSON
        ,
        <<<'JSON5'
{
  empty: "",
  emptyObj: {},
  emptyList: [],
}
JSON5
      ),
      'PrimitiveTypes' => tuple(
        2,
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('bool');
          $w->writeBool(false);
          $w->writeObjectName('integer');
          $w->writeInt(42);
          $w->writeObjectName('$float');
          $w->writeDouble(3.14);
          $w->writeObjectEnd();
        },
        <<<'JSON'
{
  "bool": false,
  "integer": 42,
  "$float": 3.14
}
JSON
        ,
        <<<'JSON5'
{
  bool: false,
  integer: 42,
  $float: 3.14,
}
JSON5
      ),
      'MoreFloats' => tuple(
        2,
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('-Zero');
          $w->writeDouble((float)'-0');
          $w->writeObjectName('0.1');
          $w->writeFloat(0.100000001490116119384765625);
          $w->writeObjectName('0.10000001');
          $w->writeFloat(0.10000000894069671630859375);
          $w->writeObjectEnd();
        },
        <<<'JSON'
{
  "-Zero": -0.0,
  "0.1": 0.1,
  "0.10000001": 0.10000001
}
JSON
        ,
        <<<'JSON5'
{
  "-Zero": -0.0,
  "0.1": 0.1,
  "0.10000001": 0.10000001,
}
JSON5
      ),
      'ScientificNotationFloats' => tuple(
        2,
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('tiny');
          $w->writeDouble(1e-05);
          $w->writeObjectName('big');
          $w->writeDouble(1e20);
          $w->writeObjectName('withFrac');
          $w->writeDouble(1.5e-10);
          $w->writeObjectName('whole');
          $w->writeDouble(100000.0);
          $w->writeObjectEnd();
        },
        <<<'JSON'
{
  "tiny": 1e-05,
  "big": 1e+20,
  "withFrac": 1.5e-10,
  "whole": 100000.0
}
JSON
        ,
        <<<'JSON5'
{
  tiny: 1e-05,
  big: 1e+20,
  withFrac: 1.5e-10,
  whole: 100000.0,
}
JSON5
      ),
      'Containers' => tuple(
        2,
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('list');
          $w->writeListBegin();
          $w->writeInt(1);
          $w->writeInt(3);
          $w->writeInt(2);
          $w->writeListEnd();
          $w->writeObjectName('object');
          $w->writeObjectBegin();
          $w->writeObjectName('1');
          $w->writeInt(3);
          $w->writeObjectName('2');
          $w->writeInt(4);
          $w->writeObjectEnd();
          $w->writeObjectEnd();
        },
        <<<'JSON'
{
  "list": [
    1,
    3,
    2
  ],
  "object": {
    "1": 3,
    "2": 4
  }
}
JSON
        ,
        <<<'JSON5'
{
  list: [
    1,
    3,
    2,
  ],
  object: {
    "1": 3,
    "2": 4,
  },
}
JSON5
      ),
      'CompactList' => tuple(
        0,
        (TJson5Writer $w) ==> {
          $w->writeListBegin();
          $w->writeInt(1);
          $w->writeInt(2);
          $w->writeListEnd();
        },
        '[1,2]',
        '[1,2,]',
      ),
      'NanInf' => tuple(
        0,
        (TJson5Writer $w) ==> {
          $w->writeListBegin();
          $w->writeFloat(Math\NAN);
          $w->writeFloat(ThriftFloatText::negativeNaN());
          $w->writeFloat(1e39);
          $w->writeFloat(-1e39);
          $w->writeDouble(ThriftFloatText::negativeNaN());
          $w->writeDouble(INF);
          $w->writeDouble(-INF);
          $w->writeListEnd();
        },
        '["NaN","-NaN","Infinity","-Infinity","-NaN","Infinity","-Infinity"]',
        '[NaN,-NaN,Infinity,-Infinity,-NaN,Infinity,-Infinity,]',
      ),
      'CompactObject' => tuple(
        0,
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('name');
          $w->writeString('Alice');
          $w->writeObjectEnd();
        },
        '{"name":"Alice"}',
        '{name:"Alice",}',
      ),
      'CompactNested' => tuple(
        0,
        (TJson5Writer $w) ==> {
          $w->writeListBegin();
          $w->writeListBegin();
          $w->writeInt(1);
          $w->writeListBegin();
          $w->writeListEnd();
          $w->writeListEnd();
          $w->writeObjectBegin();
          $w->writeObjectEnd();
          $w->writeListEnd();
        },
        '[[1,[]],{}]',
        '[[1,[],],{},]',
      ),
    ];
  }

  // Cases that need one preset or other options:
  // `name => (writer, writes, output)`.
  private static function optionCases(
  ): dict<string, (TJson5Writer, (function(TJson5Writer): void), string)> {
    return dict[
      // A float from `1e7` up is written in scientific notation, a double from
      // `1e16` up.
      'scientific notation' => tuple(
        new TJson5Writer(),
        (TJson5Writer $w) ==> {
          $w->writeListBegin();
          $w->writeFloat(1234567.0);
          $w->writeFloat(16777216.0);
          $w->writeDouble(16777216.0);
          $w->writeDouble(1e16);
          $w->writeListEnd();
        },
        '[1234567.0,1.6777216e+07,16777216.0,1e+16]',
      ),
      'indentWidth 4' => tuple(
        new TJson5Writer(indentWidth=4),
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('a');
          $w->writeListBegin();
          $w->writeInt(1);
          $w->writeListEnd();
          $w->writeObjectName('b');
          $w->writeObjectBegin();
          $w->writeObjectName('c');
          $w->writeInt(2);
          $w->writeObjectEnd();
          $w->writeObjectEnd();
        },
        <<<'JSON'
{
    "a": [
        1
    ],
    "b": {
        "c": 2
    }
}
JSON
      ),
      'json5: quoted names' => tuple(
        new TJson5Writer(json5=true),
        (TJson5Writer $w) ==> {
          $w->writeObjectBegin();
          $w->writeObjectName('');
          $w->writeInt(1);
          $w->writeObjectName("caf\u{E9}");
          $w->writeInt(2);
          $w->writeObjectEnd();
        },
        "{\"\":1,\"caf\u{E9}\":2,}",
      ),
    ];
  }

  public static function providerOutput(): dict<string, shape(
    'writer' => TJson5Writer,
    'write' => (function(TJson5Writer): void),
    'expected' => string,
  )> {
    $cases = dict[];
    foreach (
      self::presetCases() as $name => list($indent, $write, $json, $json5)
    ) {
      $cases['basicJson: '.$name] = shape(
        'writer' => new TJson5Writer(indentWidth=$indent),
        'write' => $write,
        'expected' => $json,
      );
      $cases['json5: '.$name] = shape(
        'writer' =>
          new TJson5Writer(json5=true, allowNanInf=true, indentWidth=$indent),
        'write' => $write,
        'expected' => $json5,
      );
    }
    foreach (self::optionCases() as $name => list($writer, $write, $expected)) {
      $cases[$name] = shape(
        'writer' => $writer,
        'write' => $write,
        'expected' => $expected,
      );
    }
    return $cases;
  }

  <<DataProvider('providerOutput')>>
  public function testOutput(
    TJson5Writer $writer,
    (function(TJson5Writer): void) $write,
    string $expected,
  ): void {
    $write($writer);
    expect($writer->takeOutput())->toEqual($expected);
  }

  public function testInvalidUtf8String(): void {
    $e = expect(() ==> (new TJson5Writer())->writeString("\xff"))
      ->toThrow(nameof TProtocolException);
    expect($e->getCode())->toEqual(TProtocolException::INVALID_DATA);
  }
}
