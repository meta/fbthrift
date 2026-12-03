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
final class TJson5ReaderTest extends WWWTest {
  use ClassLevelTest;

  public static function providerSharedCase(
  ): dict<string, shape('input' => string, 'output' => ?string)> {
    return Dict\pull(
      facebook\thrift\json5\json5_reader_test_CONSTANTS::readerTestCases(),
      $case ==> shape('input' => $case->input, 'output' => $case->output),
      $case ==> $case->name,
    );
  }

  <<DataProvider('providerSharedCase')>>
  public function testSharedCase(string $input, ?string $output): void {
    if ($output is null) {
      self::expectInvalidData(() ==> self::transcode($input));
    } else {
      expect(self::transcode($input))->toEqual($output);
    }
  }

  // The json5-tests corpus, as `path => (input, whether it must be accepted)`.
  // Its extensions give the verdict, and `todo/` holds cases it has not
  // settled.
  private static function corpusCases(): dict<string, (string, bool)> {
    $root = abs_www_path('flib/third-party/json5-tests');
    $cases = dict[];
    foreach (
      Vec\sort(Filesystem::listDirectoryRecursively($root, false)) as $path
    ) {
      if (Str\starts_with($path, 'todo/')) {
        continue;
      }
      if (Str\ends_with($path, '.json') || Str\ends_with($path, '.json5')) {
        $accepted = true;
      } else if (Str\ends_with($path, '.js') || Str\ends_with($path, '.txt')) {
        $accepted = false;
      } else {
        continue;
      }
      $cases['corpus: '.$path] =
        tuple(Filesystem::readFile($root.'/'.$path), $accepted);
    }
    return $cases;
  }

  public static function providerCorpusAccepted(
  ): dict<string, shape('input' => string)> {
    return Dict\filter(self::corpusCases(), $case ==> $case[1])
      |> Dict\map($$, $case ==> shape('input' => $case[0]));
  }

  <<DataProvider('providerCorpusAccepted')>>
  public function testCorpusAccepted(string $input): void {
    expect(() ==> self::transcode($input))->notToThrow();
  }

  public static function providerCorpusRejected(
  ): dict<string, shape('input' => string)> {
    return Dict\filter(self::corpusCases(), $case ==> !$case[1])
      |> Dict\map($$, $case ==> shape('input' => $case[0]));
  }

  <<DataProvider('providerCorpusRejected')>>
  public function testCorpusRejected(string $input): void {
    self::expectInvalidData(() ==> self::transcode($input));
  }

  public function testPeek(): void {
    $reader = new TJson5Reader(
      "{\n".
      "  string: 'hello', // comment\n".
      "  array: [-1, \"two\", false,],\n".
      "  nested: {inner: /* comment */ +99,},\n".
      "}",
    );
    expect($reader->peek())->toEqual(TJson5Token::OBJECT_BEGIN);
    expect($reader->peek())->toEqual(TJson5Token::OBJECT_BEGIN);
    $reader->readObjectBegin();

    expect($reader->readObjectName())->toEqual('string');
    expect($reader->peek())->toEqual(TJson5Token::STRING);
    expect($reader->readString())->toEqual('hello');

    expect($reader->readObjectName())->toEqual('array');
    expect($reader->peek())->toEqual(TJson5Token::LIST_BEGIN);
    $reader->readListBegin();
    expect($reader->peek())->toEqual(TJson5Token::NUMBER);
    expect(TJson5Reader::parseInt($reader->readValue()))->toEqual(-1);
    expect($reader->readString())->toEqual('two');
    expect($reader->peek())->toEqual(TJson5Token::NUMBER);
    expect(TJson5Reader::parseBool($reader->readValue()))->toBeFalse();
    expect($reader->peek())->toEqual(TJson5Token::LIST_END);
    $reader->readListEnd();

    expect($reader->readObjectName())->toEqual('nested');
    expect($reader->peek())->toEqual(TJson5Token::OBJECT_BEGIN);
    $reader->readObjectBegin();
    expect($reader->readObjectName())->toEqual('inner');
    expect(TJson5Reader::parseInt($reader->readValue()))->toEqual(99);
    expect($reader->peek())->toEqual(TJson5Token::OBJECT_END);
    $reader->readObjectEnd();

    expect($reader->peek())->toEqual(TJson5Token::OBJECT_END);
    $reader->readObjectEnd();
    expect($reader->peek())->toEqual(TJson5Token::END);
    expect($reader->isAtEnd())->toBeTrue();
  }

  // Every word but `null` peeks as a number, but only `NaN` and `Infinity` are
  // numbers.
  public function testPeekWord(): void {
    $reader = new TJson5Reader('[NaN, -Infinity, Name]');
    $reader->readListBegin();
    expect($reader->peek())->toEqual(TJson5Token::NUMBER);
    self::expectFloat(TJson5Reader::parseDouble($reader->readValue()), NAN);
    expect($reader->peek())->toEqual(TJson5Token::NUMBER);
    expect(TJson5Reader::parseDouble($reader->readValue()))->toEqual(-INF);
    expect($reader->peek())->toEqual(TJson5Token::NUMBER);
    self::expectInvalidData(() ==> $reader->readValue());
  }

  // Identifiers other than `true`, `false` and `null` are not values, so
  // `{"enumValue": ONE}` is rejected.
  public function testReadValue(): void {
    $reader = new TJson5Reader('[-0x2A, true, 1e5, null, ONE]');
    $reader->readListBegin();
    expect($reader->readValue()->text())->toEqual('-0x2A');
    expect($reader->readValue()->text())->toEqual('true');
    expect($reader->readValue()->text())->toEqual('1e5');
    expect($reader->readValue()->text())->toEqual('null');
    self::expectInvalidData(() ==> $reader->readValue());
  }

  public static function providerErrorLocation(): dict<string, shape(
    'input' => string,
    'read' => (function(TJson5Reader): void),
    'location' => string,
  )> {
    return dict[
      'value on a later line' => shape(
        'input' => "{\n  a: 1,\r\n  b: ?\n}",
        'read' => $reader ==> {
          $reader->readObjectBegin();
          $reader->readObjectName();
          $reader->readValue();
          $reader->readObjectName();
          $reader->peek();
        },
        'location' => 'offset 16',
      ),
      'integer out of range' => shape(
        'input' => '[1, 99999999999999999999]',
        'read' => $reader ==> {
          $reader->readListBegin();
          $reader->readValue();
          $reader->readValue();
        },
        'location' => 'offset 4',
      ),
    ];
  }

  <<DataProvider('providerErrorLocation')>>
  public function testErrorLocation(
    string $input,
    (function(TJson5Reader): void) $read,
    string $location,
  ): void {
    $reader = new TJson5Reader($input);
    $e = expect(() ==> $read($reader))->toThrow(nameof TProtocolException);
    expect($e->getMessage())->toContainSubstring(' at '.$location);
  }

  // Like SimpleJSON, a top-level value does not consume a comma after it, so
  // the caller sees it and can reject trailing content.
  public static function providerCommaAfterTopLevelValue(): dict<string, shape(
    'input' => string,
    'read' => (function(TJson5Reader): void),
  )> {
    return dict[
      'list' => shape(
        'input' => '[1], 2',
        'read' => $reader ==> {
          $reader->readListBegin();
          $reader->readValue();
          $reader->readListEnd();
        },
      ),
      'primitive and comment' => shape(
        'input' => '42 /* comment */ , 43',
        'read' => $reader ==> {
          $reader->readValue();
        },
      ),
    ];
  }

  <<DataProvider('providerCommaAfterTopLevelValue')>>
  public function testCommaAfterTopLevelValue(
    string $input,
    (function(TJson5Reader): void) $read,
  ): void {
    $reader = new TJson5Reader($input);
    $read($reader);
    expect($reader->isAtEnd())->toBeFalse();
    self::expectInvalidData(() ==> $reader->peek());
  }

  public static function providerEndOfInput(
  ): dict<string, shape('input' => string, 'next' => TJson5Token)> {
    return dict[
      'end' => shape('input' => '42', 'next' => TJson5Token::END),
      'comment' =>
        shape('input' => "42 // comment\n", 'next' => TJson5Token::END),
      'closing bracket' =>
        shape('input' => '42 ]', 'next' => TJson5Token::LIST_END),
    ];
  }

  <<DataProvider('providerEndOfInput')>>
  public function testEndOfInput(string $input, TJson5Token $next): void {
    $reader = new TJson5Reader($input);
    $reader->readValue();
    expect($reader->peek())->toEqual($next);
    expect($reader->isAtEnd())->toEqual($next === TJson5Token::END);
  }

  // Each read method rejects a token it does not expect; brackets are not
  // matched against each other.
  public static function providerUnexpectedToken(): dict<string, shape(
    'input' => string,
    'setup' => (function(TJson5Reader): void),
    'read' => (function(TJson5Reader): void),
  )> {
    return dict[
      'object begin on integer' => shape(
        'input' => '123',
        'setup' => $_ ==> {},
        'read' => $reader ==> $reader->readObjectBegin(),
      ),
      'list begin on object' => shape(
        'input' => '{}',
        'setup' => $_ ==> {},
        'read' => $reader ==> $reader->readListBegin(),
      ),
      'object end at end of input' => shape(
        'input' => '{"a": 1',
        'setup' => $reader ==> {
          $reader->readObjectBegin();
          $reader->readObjectName();
          $reader->readValue();
        },
        'read' => $reader ==> $reader->readObjectEnd(),
      ),
      'list end at end of input' => shape(
        'input' => '[1, 2',
        'setup' => $reader ==> {
          $reader->readListBegin();
          $reader->readValue();
          $reader->readValue();
        },
        'read' => $reader ==> $reader->readListEnd(),
      ),
      'NUL byte after a value' => shape(
        'input' => "42\0",
        'setup' => $_ ==> {},
        'read' => $reader ==> {
          $reader->readValue();
        },
      ),
      'list end before list' => shape(
        'input' => '[[][]]',
        'setup' => $reader ==> {
          $reader->readListBegin();
          $reader->readListBegin();
        },
        'read' => $reader ==> $reader->readListEnd(),
      ),
    ];
  }

  <<DataProvider('providerUnexpectedToken')>>
  public function testUnexpectedToken(
    string $input,
    (function(TJson5Reader): void) $setup,
    (function(TJson5Reader): void) $read,
  ): void {
    $reader = new TJson5Reader($input);
    $setup($reader);
    self::expectInvalidData(() ==> $read($reader));
  }

  // Literals near values where rounding changes.
  public static function providerFloatingPointLiteral(): dict<
    string,
    shape('input' => string, 'single' => bool, 'expected' => float),
  > {
    $zeros = Str\repeat('0', 1000);
    // `1 + 2^-53` and `1 + 2^-24`, halfway between binary64 and binary32
    // values.
    $double_midpoint =
      '1.00000000000000011102230246251565404236316680908203125';
    $float_midpoint = '1.000000059604644775390625';
    return dict[
      // The binary32 value `0x15ae43fd`, which the shared cases cannot hold:
      // its generated Hack constant is rounded twice.
      'shortest digits of 0x15ae43fd' => shape(
        'input' => '7.038531e-26',
        'single' => true,
        'expected' => self::float32FromBits(0x15ae43fd),
      ),
      'just below a long binary32 midpoint' => shape(
        'input' => '7.03853100000000022281692450609677778769436e-26',
        'single' => true,
        'expected' => self::float32FromBits(0x15ae43fd),
      ),
      // More than `ThriftFloatText::MAX_DIGITS` significant digits.
      'binary64 midpoint and zeros' => shape(
        'input' => $double_midpoint.$zeros,
        'single' => false,
        'expected' => 1.0,
      ),
      'just above a binary64 midpoint' => shape(
        'input' => $double_midpoint.$zeros.'1',
        'single' => false,
        'expected' => 1.0000000000000002,
      ),
      'binary32 midpoint and zeros' => shape(
        'input' => '-'.$float_midpoint.$zeros,
        'single' => true,
        'expected' => -1.0,
      ),
      'just above a binary32 midpoint' => shape(
        'input' => '-'.$float_midpoint.$zeros.'1',
        'single' => true,
        'expected' => -1.00000011920928955078125,
      ),
      'negative zero' => shape(
        'input' => '-0.'.$zeros,
        'single' => false,
        'expected' => (float)'-0',
      ),
      'exponent beyond int64' => shape(
        'input' => '1.'.$zeros.'1e-99999999999999999999',
        'single' => false,
        'expected' => 0.0,
      ),
    ];
  }

  <<DataProvider('providerFloatingPointLiteral')>>
  public function testFloatingPointLiteral(
    string $input,
    bool $single,
    float $expected,
  ): void {
    self::expectFloat(
      $single
        ? TJson5Reader::parseFloat(new TJson5Value($input))
        : TJson5Reader::parseDouble(new TJson5Value($input)),
      $expected,
    );
  }

  // `parseDouble()` and `parseFloat()` take integer literals only if exact.
  public static function providerIntegerAsFloatingPoint(): dict<
    string,
    shape('input' => string, 'single' => bool, 'expected' => ?float),
  > {
    return dict[
      'negative zero' =>
        shape('input' => '-0', 'single' => false, 'expected' => (float)'-0'),
      'exact binary32' => shape(
        'input' => '16777216',
        'single' => true,
        'expected' => 16777216.0,
      ),
      'inexact binary32' =>
        shape('input' => '16777217', 'single' => true, 'expected' => null),
      'inexact binary64' => shape(
        'input' => '9007199254740993',
        'single' => false,
        'expected' => null,
      ),
      // As in C++, though `2^66` is exact.
      'beyond int64' => shape(
        'input' => '73786976294838206464',
        'single' => false,
        'expected' => null,
      ),
    ];
  }

  <<DataProvider('providerIntegerAsFloatingPoint')>>
  public function testIntegerAsFloatingPoint(
    string $input,
    bool $single,
    ?float $expected,
  ): void {
    $read = () ==> $single
      ? TJson5Reader::parseFloat(new TJson5Value($input))
      : TJson5Reader::parseDouble(new TJson5Value($input));
    if ($expected is null) {
      self::expectInvalidData($read);
    } else {
      self::expectFloat($read(), $expected);
    }
  }

  public function testParseIntRejectsFloatingPoint(): void {
    self::expectInvalidData(
      () ==> TJson5Reader::parseInt(new TJson5Value('1.0')),
    );
    self::expectInvalidData(
      () ==> TJson5Reader::parseInt(new TJson5Value('1e3')),
    );
    expect(TJson5Reader::parseInt(new TJson5Value('-0x10')))->toEqual(-16);
  }

  // Long whitespace and comments don't exhaust PCRE's stack.
  public function testLongWhitespaceAndComments(): void {
    $long = Str\repeat('a', 100000);
    $reader = new TJson5Reader(
      Str\repeat(' ', 100000).'// '.$long."\n/* ".$long." */\u{2028}42",
    );
    expect(TJson5Reader::parseInt($reader->readValue()))->toEqual(42);
  }

  // An escape cut short by the end of input, with no closing quote.
  public function testTruncatedEscape(): void {
    self::expectInvalidData(() ==> (new TJson5Reader('"\\u12'))->readString());
  }

  // Reads one value, which must be all of the input, and writes it back in the
  // form of the shared cases' `output`: `{a: 0x10, b: [.5, NaN,],}` gives
  // `{"a":16,"b":[0.5,NaN]}`.
  private static function transcode(string $input): string {
    $reader = new TJson5Reader($input);
    $writer = new TJson5Writer(allowNanInf=true);
    self::transcodeValue($reader, $writer);
    if (!$reader->isAtEnd()) {
      throw new TProtocolException(
        'unexpected trailing content after JSON value',
        TProtocolException::INVALID_DATA,
      );
    }
    return $writer->takeOutput();
  }

  private static function transcodeValue(
    TJson5Reader $reader,
    TJson5Writer $writer,
  ): void {
    switch ($reader->peek()) {
      case TJson5Token::LIST_BEGIN:
        $reader->readListBegin();
        $writer->writeListBegin();
        while ($reader->peek() !== TJson5Token::LIST_END) {
          self::transcodeValue($reader, $writer);
        }
        $reader->readListEnd();
        $writer->writeListEnd();
        return;
      case TJson5Token::OBJECT_BEGIN:
        $reader->readObjectBegin();
        $writer->writeObjectBegin();
        while ($reader->peek() !== TJson5Token::OBJECT_END) {
          $writer->writeObjectName($reader->readObjectName());
          self::transcodeValue($reader, $writer);
        }
        $reader->readObjectEnd();
        $writer->writeObjectEnd();
        return;
      case TJson5Token::STRING:
        $writer->writeString($reader->readString());
        return;
      case TJson5Token::NUMBER:
        $value = $reader->readValue();
        $literal = $value->literal();
        if ($literal is null) {
          $writer->writeBool(TJson5Reader::parseBool($value));
        } else if ($literal['integer']) {
          $writer->writeInt(TJson5Reader::parseInt($value));
        } else {
          $writer->writeDouble(TJson5Reader::parseDouble($value));
        }
        return;
      case TJson5Token::NULL:
        $reader->readNull();
        $writer->writeNull();
        return;
      case TJson5Token::LIST_END:
      case TJson5Token::OBJECT_END:
      case TJson5Token::END:
        throw new TProtocolException(
          'expected value',
          TProtocolException::INVALID_DATA,
        );
    }
  }

  // The writer also rejects invalid UTF-8, so if the reader let `"\xC3"`
  // through, `transcode()` would still throw and the case would pass.
  private static function expectInvalidData((function(): mixed) $read): void {
    $e = expect($read)->toThrow(nameof TProtocolException);
    expect($e->getCode())->toEqual(TProtocolException::INVALID_DATA);
    expect($e->getMessage())->toNotContainSubstring('TJson5Writer');
  }

  private static function float32FromBits(int $bits): float {
    return PHP\unpack('g', PHP\pack('V', $bits) as string)[1] as float;
  }

  // Bit patterns tell `-0.0` from `0.0` and compare NaNs and their signs.
  private static function expectFloat(float $actual, float $expected): void {
    expect(ThriftFloatText::bits($actual))
      ->toEqual(ThriftFloatText::bits($expected));
  }
}
