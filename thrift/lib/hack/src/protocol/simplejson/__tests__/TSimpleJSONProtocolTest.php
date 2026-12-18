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
final class TSimpleJSONProtocolTest extends WWWTest {

  use ClassLevelTest;

  public static function provideStringEncodings(): dict<string, shape(
    'val' => string,
    'json' => string,
    'simple_json' => string,
  )> {
    return dict[
      'plain string' => shape(
        'val' => 'asdf',
        'json' => 'asdf',
        'simple_json' => 'asdf',
      ),
      'infinity sign' => shape(
        'val' => "\u{221e}",
        'json' => '\u221e',
        'simple_json' => '\u00e2\u0088\u009e',
      ),
      'degree sign' => shape(
        'val' => "\u{00b0}",
        'json' => '\u00b0',
        'simple_json' => '\u00c2\u00b0',
      ),
      'decimoquinta letra' => shape(
        'val' => "\u{00f1}",
        'json' => '\u00f1',
        'simple_json' => '\u00c3\u00b1',
      ),
      'binary data' => shape(
        'val' => "\x80\x81",
        'json' => '??',
        'simple_json' => '\u0080\u0081',
      ),
    ];
  }

  <<DataProvider('provideStringEncodings')>>
  public async function testEncodingDifferences(
    string $val,
    string $json,
    string $simple_json,
  ): Awaitable<void> {
    $map = dict['s' => $val];
    expect(fb_json_encode($map))->toEqual(
      "{\"s\":\"$json\"}",
      'fb_json_encode(%s) !== %s',
      $val,
      $json,
    );

    $obj = TSimpleJSONProtocolTest_StringVal::withDefaultValues();
    $obj->s = $val;
    expect(JSONThriftSerializer::serialize($obj))->toEqual(
      "{\"s\":\"$simple_json\"}",
      'JSONThriftSerializer::serialize(%s) !== %s',
      $val,
      $simple_json,
    );
  }

  public static function provideStringDecodings(): dict<string, shape(
    'val' => string,
    'json' => string,
    'simple_json' => string,
  )> {
    return dict[
      'plain string' => shape(
        'val' => 'asdf',
        'json' => 'asdf',
        'simple_json' => 'asdf',
      ),
      'infinity sign' => shape(
        'val' => "\u{221e}",
        'json' => "\u{221e}",
        'simple_json' => "\u{221e}",
      ),
      'degree sign (JSON encoding)' => shape(
        'val' => '\u00b0',
        'json' => "\u{00b0}",
        'simple_json' => "\260",
      ),
      'degree sign (TSimpleJSON encoding)' => shape(
        'val' => '\u00c2\u00b0',
        'json' => "\303\202\302\260",
        'simple_json' => "\u{00b0}",
      ),
      'decimoquinta letra (JSON encoding)' => shape(
        'val' => '\u00f1',
        'json' => "\u{00f1}",
        'simple_json' => "\361",
      ),
      'decimoquinta letra (TSimpleJSON encoding)' => shape(
        'val' => '\u00c3\u00b1',
        'json' => "\303\203\302\261",
        'simple_json' => "\u{00f1}",
      ),
      'binary data (TSimpleJSON encoding)' => shape(
        'val' => '\u0080\u0081',
        'json' => "\302\200\302\201",
        'simple_json' => "\x80\x81",
      ),
    ];
  }

  <<DataProvider('provideStringDecodings')>>
  public async function testDecodingDifferences(
    string $val,
    string $json,
    string $simple_json,
  ): Awaitable<void> {
    $serialized_val = "{\"s\":\"$val\"}";

    $json_deserialized_val = fb_json_decode($serialized_val);
    expect($json_deserialized_val)->toEqual(
      dict['s' => $json],
      'fb_json_decode(%s) !== %s, is %s',
      $val,
      $json,
      self::octalEncodedString($json_deserialized_val['s']),
    );

    $obj = JSONThriftSerializer::deserialize(
      $serialized_val,
      TSimpleJSONProtocolTest_StringVal::withDefaultValues(),
    );
    expect($obj->s)->toEqual(
      $simple_json,
      'JSONThriftSerializer::deserialize(%s, ...) !== %s, is %s',
      $val,
      $simple_json,
      self::octalEncodedString($obj->s),
    );
  }

  public static function testEncodeDecodeNums(): void {
    $obj = TSimpleJSONProtocolTest_NumVals::withDefaultValues();
    $obj->i = -42;
    $obj->f = 100.000056;
    $obj->m = dict[1 => 0, 5 => -5];

    $serialized = JSONThriftSerializer::serialize($obj);

    expect($serialized)->toEqual('{"i":-42,"f":100.000056,"m":{"1":0,"5":-5}}');

    $deserialized = JSONThriftSerializer::deserialize(
      $serialized,
      TSimpleJSONProtocolTest_NumVals::withDefaultValues(),
    );
    expect($deserialized->i)->toEqual($obj->i);
    expect($deserialized->f)->toEqual($obj->f);
    expect($deserialized->m)->toEqual($obj->m);
  }

  public static function provideInvalidPeekedMapKeys(): dict<string, shape(
    'serialized' => string,
    'message' => string,
  )> {
    return dict[
      'literal with invalid suffix' => shape(
        'serialized' => '{truex:"value"}',
        'message' => 'Expected json value terminator',
      ),
      'number with multiple decimal points' => shape(
        'serialized' => '{1.2.3:"value"}',
        'message' => 'Expected json value terminator',
      ),
    ];
  }

  <<DataProvider('provideInvalidPeekedMapKeys')>>
  public function testReadMapBeginRejectsInvalidPeekedMapKeys(
    string $serialized,
    string $message,
  ): void {
    expect(() ==> {
      $protocol = new TSimpleJSONProtocol(new TMemoryBuffer($serialized));
      $key_type = null;
      $val_type = null;
      $size = null;
      $protocol->readMapBegin(inout $key_type, inout $val_type, inout $size);
    })->toThrow(nameof TProtocolException, $message);
  }

  public static function provideSpecialFloatingPointEncodings(): dict<
    string,
    shape(
      'write_val' => float,
      'read_val' => float,
      'simple_json' => string,
    ),
  > {
    return dict[
      'positive Infinity' => shape(
        'write_val' => INF,
        'read_val' => INF,
        'simple_json' => 'Infinity',
      ),
      'negative Infinity' => shape(
        'write_val' => -INF,
        'read_val' => -INF,
        'simple_json' => '-Infinity',
      ),
      'positive NaN' => shape(
        'write_val' => Math\NAN,
        'read_val' => Math\NAN,
        'simple_json' => 'NaN',
      ),

      // This is the odd one out: NaN is unsigned in PHP/Hack,
      // so the encoded value drops the sign.
      'negative NaN' => shape(
        'write_val' => -Math\NAN,
        'read_val' => Math\NAN,
        'simple_json' => 'NaN',
      ),
    ];
  }

  <<DataProvider('provideSpecialFloatingPointEncodings')>>
  public function testSpecialFloatingPointEncodings(
    float $write_val,
    float $read_val,
    string $simple_json,
  ): void {
    $obj = TSimpleJSONProtocolTest_NumVals::fromShape(shape(
      'f' => $write_val,
    ));
    $serialized_val = JSONThriftSerializer::serialize($obj);
    expect($serialized_val)->toEqual(
      "{\"i\":0,\"f\":\"$simple_json\",\"m\":{}}",
      'JSONThriftSerializer::serialize(%f) !== %s',
      $write_val,
      $simple_json,
    );

    $obj = JSONThriftSerializer::deserialize(
      $serialized_val,
      TSimpleJSONProtocolTest_NumVals::withDefaultValues(),
    );

    expect(
      // Need a custom comparison check here for NaN values
      (Math\is_nan($obj->f) && Math\is_nan($read_val)) ||
      /* @lint-ignore FLOATING_POINT_COMPARISON */
        ($obj->f === $read_val),
    )->toBeTrue(
      'JSONThriftSerializer::deserialize(%s, ...) !== %s',
      $simple_json,
      (string)$read_val,
    );
  }

  private static function octalEncodedString(string $str): string {
    return Str\chunk($str)
      |> Vec\map($$, (string $chr) ==> '\\'.PHP\decoct(PHP\ord($chr)))
      |> Str\join($$, '');
  }

  public static function provideBase64StringEncodings(): dict<string, shape(
    'val' => string,
    'simple_json' => string,
  )> {
    return dict[
      'plain string' => shape(
        'val' => 'abc',
        'simple_json' => 'YWJj',
      ),
      'infinity sign' => shape(
        'val' => "\u{221e}",
        'simple_json' => '4oie',
      ),
      'degree sign' => shape(
        'val' => "\u{00b0}",
        'simple_json' => 'wrA=',
      ),
      'decimoquinta letra' => shape(
        'val' => "\u{00f1}",
        'simple_json' => 'w7E=',
      ),
      'binary data' => shape(
        'val' => "\x80\x81",
        'simple_json' => 'gIE=',
      ),
    ];
  }

  <<DataProvider('provideBase64StringEncodings')>>
  public function testBinaryAsBase64(string $val, string $simple_json): void {
    $obj = TSimpleJSONProtocolTest_BinaryVal::withDefaultValues();
    $obj->s = $val;
    $serialized_val = JSONThriftSerializer::serializeBinaryAsBase64($obj);
    expect($serialized_val)->toEqual(
      "{\"s\":\"$simple_json\"}",
      'JSONThriftSerializer::serializeBinaryAsBase64(%s) !== %s',
      $val,
      $simple_json,
    );

    $obj = JSONThriftSerializer::deserializeBinaryAsBase64(
      $serialized_val,
      TSimpleJSONProtocolTest_BinaryVal::withDefaultValues(),
    );
    expect($obj->s)->toEqual(
      $val,
      'JSONThriftSerializer::deserializeBinaryAsBase64(%s, ...) !== %s, is %s',
      $simple_json,
      $val,
      self::octalEncodedString($obj->s),
    );
  }

  public static function provideRawUTF8StringEncodings(): dict<string, shape(
    'val' => string,
    'simple_json' => string,
  )> {
    return dict[
      'plain string' => shape(
        'val' => 'asdf',
        'simple_json' => 'asdf',
      ),
      'degree sign' => shape(
        'val' => "Temperature is 20 \u{00b0}C",
        'simple_json' => "Temperature is 20 \u{00b0}C",
      ),
      'smallest 2-byte sequence' => shape(
        'val' => "\u{0080}",
        'simple_json' => "\u{0080}",
      ),
      'largest 2-byte sequence' => shape(
        'val' => "\u{07ff}",
        'simple_json' => "\u{07ff}",
      ),
      'smallest 3-byte sequence' => shape(
        'val' => "\u{0800}",
        'simple_json' => "\u{0800}",
      ),
      'infinity sign' => shape(
        'val' => "\u{221e}",
        'simple_json' => "\u{221e}",
      ),
      'last code point before surrogates' => shape(
        'val' => "\u{d7ff}",
        'simple_json' => "\u{d7ff}",
      ),
      'first code point after surrogates' => shape(
        'val' => "\u{e000}",
        'simple_json' => "\u{e000}",
      ),
      'largest 3-byte sequence' => shape(
        'val' => "\u{ffff}",
        'simple_json' => "\u{ffff}",
      ),
      'smallest 4-byte sequence' => shape(
        'val' => "\u{10000}",
        'simple_json' => "\u{10000}",
      ),
      'emoji' => shape(
        'val' => "\u{1f60a}",
        'simple_json' => "\u{1f60a}",
      ),
      'largest code point' => shape(
        'val' => "\u{10ffff}",
        'simple_json' => "\u{10ffff}",
      ),
      'ascii escapes unchanged' => shape(
        'val' => "\"\\\x08\t\n\x0c\r\x01\x1f\x7f",
        'simple_json' => '\"\\\\\b\t\n\f\r\u0001\u001f\u007f',
      ),
      'lone continuation bytes' => shape(
        'val' => "\x80\x81",
        'simple_json' => '\u0080\u0081',
      ),
      'overlong 2-byte sequence' => shape(
        'val' => "\xc0\xaf",
        'simple_json' => '\u00c0\u00af',
      ),
      'overlong 2-byte sequence with C1 lead' => shape(
        'val' => "\xc1\xbf",
        'simple_json' => '\u00c1\u00bf',
      ),
      'overlong 3-byte sequence' => shape(
        'val' => "\xe0\x80\xaf",
        'simple_json' => '\u00e0\u0080\u00af',
      ),
      'overlong 4-byte sequence' => shape(
        'val' => "\xf0\x80\x80\xaf",
        'simple_json' => '\u00f0\u0080\u0080\u00af',
      ),
      'encoded surrogate' => shape(
        'val' => "\xed\xa0\x80",
        'simple_json' => '\u00ed\u00a0\u0080',
      ),
      'above U+10FFFF' => shape(
        'val' => "\xf4\x90\x80\x80",
        'simple_json' => '\u00f4\u0090\u0080\u0080',
      ),
      'F5 lead byte' => shape(
        'val' => "\xf5\x80\x80\x80",
        'simple_json' => '\u00f5\u0080\u0080\u0080',
      ),
      'FF byte' => shape(
        'val' => "\xff",
        'simple_json' => '\u00ff',
      ),
      'truncated at end of string' => shape(
        'val' => "\xe2\x88",
        'simple_json' => '\u00e2\u0088',
      ),
      'truncated before ascii' => shape(
        'val' => "\xe2\x88a",
        'simple_json' => '\u00e2\u0088a',
      ),
      'malformed byte between valid characters' => shape(
        'val' => "\u{00b0}\xff\u{221e}",
        'simple_json' => "\u{00b0}".'\u00ff'."\u{221e}",
      ),
    ];
  }

  <<DataProvider('provideRawUTF8StringEncodings')>>
  public function testRawUTF8Strings(string $val, string $simple_json): void {
    $obj = TSimpleJSONProtocolTest_StringVal::withDefaultValues();
    $obj->s = $val;
    $transport = new TMemoryBuffer();
    $obj->write((new TSimpleJSONProtocol($transport))->setRawUTF8Strings(true));
    $serialized = $transport->getBuffer();
    expect($serialized)->toEqual(
      "{\"s\":\"$simple_json\"}",
      'raw UTF-8 serialization of %s',
      self::octalEncodedString($val),
    );

    $read = JSONThriftSerializer::deserialize(
      $serialized,
      TSimpleJSONProtocolTest_StringVal::withDefaultValues(),
    );
    expect($read->s)->toEqual(
      $val,
      'round trip of %s, is %s',
      self::octalEncodedString($val),
      self::octalEncodedString($read->s),
    );
  }

  public function testSerializeWithRawUTF8Strings(): void {
    $obj = TSimpleJSONProtocolTest_StringVal::withDefaultValues();
    $obj->s = "Temperature is 20 \u{00b0}C";
    $serialized = JSONThriftSerializer::serializeWithRawUTF8Strings($obj);
    expect($serialized)->toEqual("{\"s\":\"Temperature is 20 \u{00b0}C\"}");
    expect(
      JSONThriftSerializer::deserialize(
        $serialized,
        TSimpleJSONProtocolTest_StringVal::withDefaultValues(),
      )->s,
    )->toEqual($obj->s);
  }

  /**
   * Output of the C++ SimpleJSON writer (`JSONProtocolWriterCommon`:
   * `writeJSONStringChar` with `kJSONCharTable`, and `writeJSONBase64`).
   */
  public static function provideCppStrings(): dict<string, shape(
    'val' => string,
    'simple_json' => string,
  )> {
    return dict[
      'empty' => shape('val' => '', 'simple_json' => '""'),
      'quote and backslash' => shape(
        'val' => 'a"b\\c',
        'simple_json' => '"a\\"b\\\\c"',
      ),
      'short escapes' => shape(
        'val' => "\x08\t\n\x0c\r",
        'simple_json' => '"\\b\\t\\n\\f\\r"',
      ),
      'other control bytes' => shape(
        'val' => "\x00\x0b\x1f",
        'simple_json' => '"\\u0000\\u000b\\u001f"',
      ),
      'slash and delete' => shape(
        'val' => "/\x7f",
        'simple_json' => "\"/\x7f\"",
      ),
      'well-formed UTF-8' => shape(
        'val' => "20 \u{00b0}C \u{221e}",
        'simple_json' => "\"20 \u{00b0}C \u{221e}\"",
      ),
      'bytes outside UTF-8' => shape(
        'val' => "\xff\xfe\xed\xa0\x80",
        'simple_json' => "\"\xff\xfe\xed\xa0\x80\"",
      ),
    ];
  }

  <<DataProvider('provideCppStrings')>>
  public function testRawStrings(string $val, string $simple_json): void {
    $transport = new TMemoryBuffer();
    (new TSimpleJSONProtocol($transport))->setRawStrings(true)
      ->writeString($val);
    expect($transport->getBuffer())->toEqual($simple_json);

    $transport = new TMemoryBuffer();
    (new TSimpleJSONProtocol($transport))
      ->setRawUTF8Strings(true)
      ->setRawStrings(true)
      ->writeString($val);
    expect($transport->getBuffer())->toEqual($simple_json);

    $read = '';
    (new TSimpleJSONProtocol(new TMemoryBuffer($simple_json)))
      ->readString(inout $read);
    expect($read)->toEqual($val);
  }

  public static function provideCppBinary(): dict<string, shape(
    'val' => string,
    'simple_json' => string,
  )> {
    return dict[
      'empty' => shape('val' => '', 'simple_json' => '""'),
      'one byte' => shape('val' => 'a', 'simple_json' => '"YQ"'),
      'two bytes' => shape('val' => "\xfb\xff", 'simple_json' => '"+/8"'),
      'three bytes' => shape('val' => 'abc', 'simple_json' => '"YWJj"'),
      'four bytes' => shape('val' => 'abcd', 'simple_json' => '"YWJjZA"'),
    ];
  }

  <<DataProvider('provideCppBinary')>>
  public function testUnpaddedBase64(string $val, string $simple_json): void {
    $transport = new TMemoryBuffer();
    (new TSimpleJSONProtocol($transport))
      ->setBinaryAsBase64(true)
      ->setBase64Padding(false)
      ->writeBinary($val);
    expect($transport->getBuffer())->toEqual($simple_json);

    $read = '';
    (new TSimpleJSONProtocol(new TMemoryBuffer($simple_json)))
      ->setBinaryAsBase64(true)
      ->readBinary(inout $read);
    expect($read)->toEqual($val);
  }

  /**
   * Values and output of the C++ conformance `path` cases (C++ built with fmt
   * 12.2.0), plus the notation boundaries.
   */
  public static function provideCppFloats(): dict<string, shape(
    'val' => float,
    'is_float' => bool,
    'simple_json' => string,
  )> {
    return dict[
      'double zero' =>
        shape('val' => 0.0, 'is_float' => false, 'simple_json' => '0'),
      'double negative zero' => shape(
        'val' => (float)'-0',
        'is_float' => false,
        'simple_json' => '-0',
      ),
      'double tenth' =>
        shape('val' => 0.1, 'is_float' => false, 'simple_json' => '0.1'),
      'double 1e-4 is fixed' =>
        shape('val' => 1e-4, 'is_float' => false, 'simple_json' => '0.0001'),
      'double 1e-5 is scientific' =>
        shape('val' => 1e-5, 'is_float' => false, 'simple_json' => '1e-05'),
      'double fraction' => shape(
        'val' => 123456789.125,
        'is_float' => false,
        'simple_json' => '123456789.125',
      ),
      'double 1e15 is fixed' => shape(
        'val' => 1e15,
        'is_float' => false,
        'simple_json' => '1000000000000000',
      ),
      'double 1e16 is scientific' =>
        shape('val' => 1e16, 'is_float' => false, 'simple_json' => '1e+16'),
      'double three-digit exponent' =>
        shape('val' => 1e100, 'is_float' => false, 'simple_json' => '1e+100'),
      'double max' => shape(
        'val' => 1.7976931348623157e308,
        'is_float' => false,
        'simple_json' => '1.7976931348623157e+308',
      ),
      'double smallest subnormal' =>
        shape('val' => 5e-324, 'is_float' => false, 'simple_json' => '5e-324'),
      'double negative' => shape(
        'val' => -2.5e-7,
        'is_float' => false,
        'simple_json' => '-2.5e-07',
      ),
      'float tenth' => shape(
        'val' => 0.10000000149011612,
        'is_float' => true,
        'simple_json' => '0.1',
      ),
      'float 1e-5' => shape(
        'val' => 9.999999747378752e-6,
        'is_float' => true,
        'simple_json' => '1e-05',
      ),
      'float 1e6 is fixed' =>
        shape('val' => 1e6, 'is_float' => true, 'simple_json' => '1000000'),
      'float 1e7 is scientific' =>
        shape('val' => 1e7, 'is_float' => true, 'simple_json' => '1e+07'),
      'float max' => shape(
        'val' => 3.4028234663852886e38,
        'is_float' => true,
        'simple_json' => '3.4028235e+38',
      ),
      // At these powers of two, the next value down is closer than the next
      // value up.
      'double power of two' => shape(
        'val' => 7.1202363472230444e-307,
        'is_float' => false,
        'simple_json' => '7.120236347223045e-307',
      ),
      'float power of two' => shape(
        'val' => 1.5474250491067253e26,
        'is_float' => true,
        'simple_json' => '1.5474251e+26',
      ),
      'float rounded to 32 bits first' =>
        shape('val' => 0.1, 'is_float' => true, 'simple_json' => '0.1'),
      // Finite as a double, infinite once rounded to 32 bits: rounding comes
      // before the non-finite check.
      'float too large for 32 bits' => shape(
        'val' => 1e300,
        'is_float' => true,
        'simple_json' => '"Infinity"',
      ),
    ];
  }

  <<DataProvider('provideCppFloats')>>
  public function testCppFloats(
    float $val,
    bool $is_float,
    string $simple_json,
  ): void {
    $transport = new TMemoryBuffer();
    $protocol = (new TSimpleJSONProtocol($transport))->setCppFloats(true);
    if ($is_float) {
      $protocol->writeFloat($val);
    } else {
      $protocol->writeDouble($val);
    }
    expect($transport->getBuffer())->toEqual($simple_json);

    $read = 0.0;
    $reader = new TSimpleJSONProtocol(new TMemoryBuffer($simple_json));
    if ($is_float) {
      $reader->readFloat(inout $read);
      // The reader keeps the decimal's double; a float holds 32 bits.
      $read = ThriftFloatText::toBinary32($read);
    } else {
      $reader->readDouble(inout $read);
    }
    expect($read)->toEqual(
      $is_float ? ThriftFloatText::toBinary32($val) : $val,
    );
  }

  /**
   * A map key keeps the same digits, quoted as SimpleJSON map keys are.
   */
  public function testCppFloatMapKeys(): void {
    $transport = new TMemoryBuffer();
    $protocol = (new TSimpleJSONProtocol($transport))->setCppFloats(true);
    $protocol->writeMapBegin(TType::DOUBLE, TType::I32, 2);
    $protocol->writeDouble(1e16);
    $protocol->writeI32(1);
    $protocol->writeDouble(0.1);
    $protocol->writeI32(2);
    $protocol->writeMapEnd();
    expect($transport->getBuffer())->toEqual('{"1e+16":1,"0.1":2}');
  }

  public function testCppFloatsKeepNonFiniteStrings(): void {
    $transport = new TMemoryBuffer();
    $protocol = (new TSimpleJSONProtocol($transport))->setCppFloats(true);
    $protocol->writeDouble(INF);
    $protocol->writeDouble(-INF);
    $protocol->writeDouble(NAN);
    $protocol->writeFloat(-INF);
    $protocol->writeFloat(NAN);
    expect($transport->getBuffer())
      ->toEqual('"Infinity""-Infinity""NaN""-Infinity""NaN"');
  }

  public function testDefaultOutputUnchanged(): void {
    $transport = new TMemoryBuffer();
    $protocol = (new TSimpleJSONProtocol($transport))->setBinaryAsBase64(true);
    $protocol->writeString("/\x7f\xff");
    $protocol->writeBinary('a');
    expect($transport->getBuffer())->toEqual('"/\\u007f\\u00ff""YQ=="');

    $transport = new TMemoryBuffer();
    (new TSimpleJSONProtocol($transport))->writeDouble(1e16);
    expect($transport->getBuffer())->toEqual('1.0E+16');
    $transport = new TMemoryBuffer();
    (new TSimpleJSONProtocol($transport))->writeFloat(0.10000000149011612);
    expect($transport->getBuffer())->toEqual('0.10000000149012');
  }

  public static function provideFullPrecisionDoubles(
  ): dict<string, shape('value' => float)> {
    return dict[
      'large integer double from CPEntity bug' =>
        shape('value' => 510496816387046.0),
      'large integer double 2' => shape('value' => 2382955428659291.0),
      'large integer double 3' => shape('value' => 2369881746625508.0),
      'smallest increment above 1.0' => shape('value' => 1.0000000000000002),
      'value needing 17 digits' => shape('value' => 0.12345678901234568),
      'simple value' => shape('value' => 1.5),
      'classic fp rounding' => shape('value' => 0.1 + 0.2),
      'very large double' => shape('value' => 1.7976931348623157e+308),
      'very small double' => shape('value' => 1.23e-5),
      'negative large double' => shape('value' => -1.23e+20),
    ];
  }

  <<DataProvider('provideFullPrecisionDoubles')>>
  public function testFullPrecisionDoubleRoundtrip(float $value): void {
    $this->assertFullPrecisionRoundtrip($value, false);
  }

  <<DataProvider('provideFullPrecisionDoubles')>>
  public function testFullPrecisionFloatRoundtrip(float $value): void {
    $this->assertFullPrecisionRoundtrip($value, true);
  }

  private function assertFullPrecisionRoundtrip(
    float $value,
    bool $use_float,
  ): void {
    $transport = new TMemoryBuffer();
    $protocol = (new TSimpleJSONProtocol($transport))
      ->setFullPrecisionFloats(true);
    if ($use_float) {
      $protocol->writeFloat($value);
    } else {
      $protocol->writeDouble($value);
    }

    $read_transport = new TMemoryBuffer($transport->getBuffer());
    $read_protocol = (new TSimpleJSONProtocol($read_transport))
      ->setSpecialHandlingForNumber(true);
    $read_value = 0.0;
    if ($use_float) {
      $read_protocol->readFloat(inout $read_value);
    } else {
      $read_protocol->readDouble(inout $read_value);
    }
    /* @lint-ignore FLOATING_POINT_COMPARISON */
    expect($read_value)->toEqual(
      $value,
      'Roundtrip failed: wrote %s, read %s',
      (string)$value,
      (string)$read_value,
    );
  }

  public function testFullPrecisionSerializerIntegration(): void {
    $obj = TSimpleJSONProtocolTest_NumVals::fromShape(shape(
      'f' => 100.000056,
    ));

    $serialized = JSONThriftSerializer::serializeWithFullPrecisionFloats($obj);

    $deserialized = JSONThriftSerializer::deserialize(
      $serialized,
      TSimpleJSONProtocolTest_NumVals::withDefaultValues(),
    );
    expect($deserialized->f)->toEqual($obj->f);
  }

  public function testFullPrecisionSpecialValuesUnchanged(): void {
    $transport = new TMemoryBuffer();
    $protocol = (new TSimpleJSONProtocol($transport))
      ->setFullPrecisionFloats(true);
    $protocol->writeStructBegin('test');
    $protocol->writeFieldBegin('inf', TType::DOUBLE, 1);
    $protocol->writeDouble(INF);
    $protocol->writeFieldEnd();
    $protocol->writeFieldBegin('nan', TType::DOUBLE, 2);
    $protocol->writeDouble(Math\NAN);
    $protocol->writeFieldEnd();
    $protocol->writeFieldStop();
    $protocol->writeStructEnd();
    expect($transport->getBuffer())->toEqual('{"inf":"Infinity","nan":"NaN"}');
  }

  public function testQuoteString(): void {
    // Test with a simple string
    $input = '{"s": "Hello, World!"}';
    $expected = '"{\"s\": \"Hello, World!\"}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
    // Test with a string containing special characters
    $input = '{"s": "Hello\n\r\t\b\f\\\"World!"}';
    $expected =
      '"{\"s\": \"Hello\\\\n\\\\r\\\\t\\\\b\\\\f\\\\\\\\\\"World!\"}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
    // Test with an empty string
    $input = '{"s": ""}';
    $expected = '"{\"s\": \"\"}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
    // Test with a null string
    $input = '{"s": null}';
    $expected = '"{\"s\": null}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
    // Test with a string containing Unicode characters
    $input = '{"s": "Hello, \u{00A9} World!"}';
    $expected = '"{\"s\": \"Hello, \\\\u{00A9} World!\"}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
    // Test with a string containing escaped characters
    $input = '{"s": "Hello, \\\\ World!"}';
    $expected = '"{\"s\": \"Hello, \\\\\\\\ World!\"}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
    // Test with a string containing a backslash
    $input = '{"s": "Hello, \ World!"}';
    $expected = '"{\"s\": \"Hello, \\\\ World!\"}"';
    $actual = BypassVisibility::invokeStaticMethod(
      nameof TSimpleJSONProtocol,
      "quoteString",
      $input,
    );
    expect($actual)->toEqual($expected);
  }

}
