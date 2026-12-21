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

use namespace FlibSL\{C, Math, Regex, Str}; // @oss-enable

/**
 * What `TJson5Reader::peek()` sees next, so the caller picks the read.
 */
// @oss-disable: <<Oncalls('thrift')>>
enum TJson5Token: int {
  LIST_BEGIN = 0;
  LIST_END = 1;
  OBJECT_BEGIN = 2;
  OBJECT_END = 3;
  STRING = 4;
  // Also `true`, `false` and any other bare word but `null`; reading it
  // decides what it is, and rejects a word like `ONE`.
  NUMBER = 5;
  NULL = 6;
  END = 7; // end of input
}

/**
 * The text of a value: an unquoted word, a quoted string or a member name,
 * and its conversions to a number. `literal()` and `toInt()` compute their
 * result only once, however many reads use it.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class TJson5Value {
  // A number literal before conversion: `NaN`, an infinity, a hex integer, or
  // `digits * 10^exponent`, where `digits` may have a decimal point, like
  // `1.5` in `1.5e3`. `integer` is true only for an integer like `0x2A` or `-42`.
  const type TNumberLiteral = shape(
    'negative' => bool,
    'word' => string,
    'hex' => string,
    'digits' => string,
    'exponent' => int,
    'integer' => bool,
  );

  public function __construct(private string $text)[] {}

  public function text()[]: string {
    return $this->text;
  }

  // The text as a JSON5 number literal, or null if it is not one.
  <<__Memoize>>
  public function literal()[]: ?self::TNumberLiteral {
    $plain = self::plainLiteral($this->text);
    if ($plain is nonnull) {
      return $plain;
    }
    // HSL gives a group that took no part in the match as `''`.
    $match = Regex\first_match(
      $this->text,
      re"/^
        (?<sign> [+-]? )
        (?:
          (?<word> Infinity | NaN )
        | 0[xX] (?<hex> [0-9a-fA-F]+ )
        | (?= \.?[0-9] )                  # a digit before or after the point
          (?<int> 0 | [1-9][0-9]* | )
          (?<fraction> (?: \. [0-9]* )? )
          (?<exponent> (?: [eE] (?<exponent_sign> [+-]? ) (?<exponent_digits> [0-9]+ ) )? )
        )
      \z/x",
    );
    if ($match is null) {
      return null;
    }
    // `(int)` saturates an exponent too long for an int, which
    // `ThriftFloatText::decimalToFloat()` clamps.
    $exponent = (int)$match['exponent_digits'];
    if ($match['exponent_sign'] === '-') {
      $exponent = -$exponent;
    }
    return shape(
      'negative' => $match['sign'] === '-',
      'word' => $match['word'],
      'hex' => $match['hex'],
      'digits' => $match['int'].$match['fraction'],
      'exponent' => $exponent,
      'integer' => $match['word'] === '' &&
        $match['fraction'] === '' &&
        $match['exponent'] === '',
    );
  }

  // The literal of a plain JSON number, like `-12.5e3`, without the regex,
  // which takes far longer; null for any other text.
  private static function plainLiteral(string $text)[]: ?self::TNumberLiteral {
    $negative = Str\starts_with($text, '-');
    $start = $negative ? 1 : 0;
    $int_end = $start + PHP\strspn($text, '0123456789', $start);
    if (
      $int_end === $start || ($int_end > $start + 1 && $text[$start] === '0')
    ) {
      return null;
    }
    $end = $int_end;
    if (Str\slice($text, $end, 1) === '.') {
      $fraction_length = PHP\strspn($text, '0123456789', $end + 1);
      if ($fraction_length === 0) {
        return null;
      }
      $end += 1 + $fraction_length;
    }
    $digits = Str\slice($text, $start, $end - $start);
    $exponent = 0;
    $has_exponent = $end < Str\length($text);
    if ($has_exponent) {
      if ($text[$end] !== 'e' && $text[$end] !== 'E') {
        return null;
      }
      $sign = Str\slice($text, $end + 1, 1);
      $exponent_start = $end + ($sign === '+' || $sign === '-' ? 2 : 1);
      $exponent_digits = Str\slice($text, $exponent_start);
      if (!PHP\ctype_digit($exponent_digits)) {
        return null;
      }
      // As in `literal()`, `(int)` saturates.
      $exponent =
        $sign === '-' ? -(int)$exponent_digits : (int)$exponent_digits;
    }
    return shape(
      'negative' => $negative,
      'word' => '',
      'hex' => '',
      'digits' => $digits,
      'exponent' => $exponent,
      'integer' => $end === $int_end && !$has_exponent,
    );
  }

  // The double that a plain JSON number with a fraction or an exponent, like
  // `-1.5e3`, reads as, where the cast gives it; null for any other text.
  public static function plainDecimalToDouble(string $text)[]: ?float {
    $literal = self::plainLiteral($text);
    if (
      $literal is null ||
      $literal['integer'] ||
      Str\length($text) > ThriftFloatText::MAX_DIGITS
    ) {
      return null;
    }
    // The cast reads the literal as written, sign included, and rounds it
    // correctly to a normal double or zero.
    $value = (float)$text;
    return
      Math\abs($value) >= ThriftFloatText::MIN_NORMAL_DOUBLE || $value === 0.0
        ? $value
        : null;
  }

  // Null unless the text is an integer literal in int64.
  <<__Memoize>>
  public function toInt()[]: ?int {
    // `Str\to_int()` takes exactly the decimal integers in int64 written
    // without a sign other than `-`, leading zeros or `-0`, which are most.
    $int = Str\to_int($this->text);
    if ($int is nonnull) {
      return $int;
    }
    $literal = $this->literal();
    if ($literal is null || !$literal['integer']) {
      return null;
    }
    if ($literal['hex'] !== '') {
      return self::hexInteger($literal['negative'], $literal['hex']);
    }
    // `Str\to_int('-0')` is null.
    if ($literal['digits'] === '0') {
      return 0;
    }
    // The digits have no leading zeros, so this is null only out of range.
    return Str\to_int(($literal['negative'] ? '-' : '').$literal['digits']);
  }

  // The nearest double, or with `$single` binary32 value; null if the text is
  // not a number, or is an integer literal outside int64 or not held exactly.
  public function toFloatingPoint(named bool $single)[]: ?float {
    $literal = $this->literal();
    if ($literal is null) {
      return null;
    }
    $negative = $literal['negative'];
    if ($literal['word'] === 'Infinity') {
      return $negative ? -INF : INF;
    }
    if ($literal['word'] === 'NaN') {
      return $negative ? ThriftFloatText::negativeNaN() : NAN;
    }
    if (!$literal['integer']) {
      return ThriftFloatText::decimalToFloat(
        $negative,
        $literal['digits'],
        $literal['exponent'],
        single=$single,
      );
    }
    $value = $this->toInt();
    if ($value is null) {
      return null;
    }
    if ($value === 0) {
      return $negative ? (float)'-0' : 0.0;
    }
    $result =
      $single ? ThriftFloatText::toBinary32((float)$value) : (float)$value;
    return (int)$result === $value ? $result : null;
  }

  // Null unless the magnitude fits int64, or is `2^63` when negative.
  private static function hexInteger(bool $negative, string $digits)[]: ?int {
    // Compared with 2^63, `8000000000000000`, by length and then by digit.
    $significant = Str\trim_left($digits, '0');
    $comparison = Str\length($significant) !== 16
      ? Str\length($significant) <=> 16
      : Str\compare($significant, '8000000000000000');
    if ($comparison >= 0) {
      return $negative && $comparison === 0 ? Math\INT64_MIN : null;
    }
    $magnitude = Math\from_base($digits, 16);
    return $negative ? -$magnitude : $magnitude;
  }
}

/**
 * Pull reader for JSON5 text, after C++ `Json5Reader`
 * (`thrift/lib/cpp2/protocol/detail/JsonReader.h` and `JsonReader.cpp`).
 * Methods ported from C++ name their counterpart.
 *
 * After construction and after every read, the cursor is past whitespace and
 * comments and, inside a list or object, past the comma that follows a value.
 * A comma after a top-level value is left for the caller. Every error throws
 * `TProtocolException` `INVALID_DATA`; a read error gives the byte offset where
 * reading stopped.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class TJson5Reader {
  const dict<string, TJson5Token> DELIMITERS = dict[
    '[' => TJson5Token::LIST_BEGIN,
    ']' => TJson5Token::LIST_END,
    '{' => TJson5Token::OBJECT_BEGIN,
    '}' => TJson5Token::OBJECT_END,
    '"' => TJson5Token::STRING,
    "'" => TJson5Token::STRING,
  ];
  const keyset<string> KEYWORDS = keyset['true', 'false', 'null'];
  // What `peekWord()` takes.
  const string WORD_CHARS =
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_$.+-';
  const keyset<string> LINE_TERMINATORS =
    keyset["\n", "\r", "\u{2028}", "\u{2029}"];
  const dict<string, string> SINGLE_CHAR_ESCAPES = dict[
    'b' => "\x08",
    'f' => "\x0C",
    'n' => "\n",
    'r' => "\r",
    't' => "\t",
    'v' => "\x0B",
  ];

  // Byte offset of the cursor, always at the start of a UTF-8 character.
  private int $pos = 0;
  // Open lists and objects, which decide whether a comma after a value is
  // consumed. Brackets are not matched.
  private int $depth = 0;

  // Invalid UTF-8 in a string must be rejected, since the writer cannot write
  // it back. Checking the whole input once is simpler than checking each
  // string.
  public function __construct(private string $input)[write_props] {
    $error = null;
    PHP\json_encode_pure($input, inout $error, JSON_UNESCAPED_UNICODE);
    if ($error is nonnull) {
      self::throwParseError('invalid UTF-8');
    }
    $this->skipWhitespaceAndComments();
  }

  /**
   * Bytes consumed so far, including whitespace and comments after the last
   * token.
   */
  public function position()[]: int {
    return $this->pos;
  }

  public function isAtEnd()[]: bool {
    return $this->pos >= Str\length($this->input);
  }

  public function peek()[]: TJson5Token {
    if ($this->isAtEnd()) {
      return TJson5Token::END;
    }
    $c = $this->peekChar();
    $token = self::DELIMITERS[$c] ?? null;
    if ($token is nonnull) {
      return $token;
    }
    // Then the word below is a number: neither empty nor `null`.
    if (PHP\ctype_digit($c) || $c === '-') {
      return TJson5Token::NUMBER;
    }
    $word = $this->peekWord();
    // Whitespace is skipped, so a non-ASCII character starts a member name.
    $c = $this->peekChar();
    if ($word === '' && $c !== '\\' && PHP\ord($c) < 0x80) {
      $this->fail('expected value');
    }
    return $word === 'null' ? TJson5Token::NULL : TJson5Token::NUMBER;
  }

  public function readListBegin()[write_props]: void {
    $this->consume('[');
    $this->depth++;
  }

  public function readListEnd()[write_props]: void {
    $this->consume(']');
    $this->depth--;
    $this->expectCommaOrEnd();
  }

  public function readObjectBegin()[write_props]: void {
    $this->consume('{');
    $this->depth++;
  }

  public function readObjectEnd()[write_props]: void {
    $this->consume('}');
    $this->depth--;
    $this->expectCommaOrEnd();
  }

  // Ported from C++ `Json5Reader::readObjectName()`.
  public function readObjectName()[write_props]: string {
    if ($this->isAtQuote()) {
      $name = $this->readQuoted();
    } else {
      $name = $this->readIdentifierName();
      if ($name === '') {
        $this->fail('expected object name');
      }
    }
    $this->skipWhitespaceAndComments();
    $this->consume(':');
    return $name;
  }

  public function readString()[write_props]: string {
    if (!$this->isAtQuote()) {
      $this->fail('expected string');
    }
    $value = $this->readQuoted();
    $this->expectCommaOrEnd();
    return $value;
  }

  public function readNull()[write_props]: void {
    if ($this->readValue()->text() !== 'null') {
      $this->fail('expected null');
    }
  }

  // An unquoted value, a number, `true`, `false` or `null`, for a caller that
  // also takes the value quoted: `-0x2A` and `"-0x2A"` both parse as -42.
  public function readValue()[write_props]: TJson5Value {
    $value = $this->peekValue();
    $this->pos += Str\length($value->text());
    $this->expectCommaOrEnd();
    return $value;
  }

  // A string, or an unquoted value.
  public function readScalar()[write_props]: TJson5Value {
    return $this->isAtQuote()
      ? new TJson5Value($this->readString())
      : $this->readValue();
  }

  public static function parseBool(TJson5Value $value)[]: bool {
    $text = $value->text();
    if ($text !== 'true' && $text !== 'false') {
      self::throwParseError("expected boolean, got '".$text."'");
    }
    return $text === 'true';
  }

  // All of the text as one JSON5 number: `"0x2A"` gives 42, and `" 42"` throws.
  public static function parseInt(TJson5Value $value)[]: int {
    $int = $value->toInt();
    if ($int is null) {
      self::throwParseError("invalid integer '".$value->text()."'");
    }
    return $int;
  }

  // `parseInt($this->readScalar())`, without a `TJson5Value` for a decimal
  // integer.
  public function readInteger()[write_props]: int {
    $word = $this->peekWord();
    $int = Str\to_int($word);
    if ($int is null) {
      return self::parseInt($this->readScalar());
    }
    $this->pos += Str\length($word);
    $this->expectCommaOrEnd();
    return $int;
  }

  // An integer literal is taken only if the double holds it exactly.
  public static function parseDouble(TJson5Value $value)[]: float {
    $double = $value->toFloatingPoint(single=false);
    if ($double is null) {
      self::throwParseError("invalid double '".$value->text()."'");
    }
    return $double;
  }

  // `parseDouble($this->readScalar())`, without a `TJson5Value` for a plain
  // decimal.
  public function readDouble()[write_props]: float {
    $word = $this->peekWord();
    $double = TJson5Value::plainDecimalToDouble($word);
    if ($double is null) {
      return self::parseDouble($this->readScalar());
    }
    $this->pos += Str\length($word);
    $this->expectCommaOrEnd();
    return $double;
  }

  // A literal is rounded straight to binary32: going through a double can round
  // twice and land on the neighbouring value.
  public static function parseFloat(TJson5Value $value)[]: float {
    $float = $value->toFloatingPoint(single=true);
    if ($float is null) {
      self::throwParseError("invalid float '".$value->text()."'");
    }
    return $float;
  }

  // -- errors -----------------------------------------------------------------

  private static function throwParseError(string $msg)[]: noreturn {
    throw new TProtocolException(
      'TJson5Reader: '.$msg,
      TProtocolException::INVALID_DATA,
    );
  }

  private function fail(string $msg)[]: noreturn {
    self::throwParseError($msg.' at offset '.$this->pos);
  }

  // -- cursor -----------------------------------------------------------------

  // The UTF-8 character at the cursor, or `''` at the end of input.
  private function peekChar()[]: string {
    if ($this->isAtEnd()) {
      return '';
    }
    // The input is valid UTF-8, so the lead byte gives the length. A `u` regex
    // would check the whole input again on every call.
    $c = $this->input[$this->pos];
    $lead = PHP\ord($c);
    if ($lead < 0x80) {
      return $c;
    }
    $length = $lead < 0xE0 ? 2 : ($lead < 0xF0 ? 3 : 4);
    return Str\slice($this->input, $this->pos, $length);
  }

  private function readChar()[write_props]: string {
    $c = $this->peekChar();
    if ($c === '') {
      $this->fail('unexpected end of input');
    }
    $this->pos += Str\length($c);
    return $c;
  }

  private function tryConsume(string $expected)[write_props]: bool {
    $length = Str\length($expected);
    if (Str\slice($this->input, $this->pos, $length) !== $expected) {
      return false;
    }
    $this->pos += $length;
    return true;
  }

  private function consume(string $expected)[write_props]: void {
    if (!$this->tryConsume($expected)) {
      $this->fail("expected '".$expected."'");
    }
    $this->skipWhitespaceAndComments();
  }

  private function isAtQuote()[]: bool {
    $c = $this->peekChar();
    return $c === '"' || $c === "'";
  }

  // The match of `$pattern`, which must start with `\G`, at the cursor, or
  // `''`.
  private function peekMatch<T as Regex\Match>(
    Regex\Pattern<T> $pattern,
  )[]: string {
    $match = Regex\first_match($this->input, $pattern, $this->pos);
    // Key 0 is the whole match.
    return $match is null ? '' : Shapes::at($match, 0) as string;
  }

  // -- whitespace, comments and commas ----------------------------------------

  // Every repeat is possessive, so a long run of spaces or a long comment
  // can't exhaust PCRE's limits. An unterminated `/*` stays at the cursor,
  // where the next read rejects it.
  private function skipWhitespaceAndComments()[write_props]: void {
    // The `u` regex below checks that the whole input is UTF-8 on every match,
    // so ASCII whitespace followed by an ASCII character skips it.
    $this->pos += PHP\strspn($this->input, " \t\n\x0B\x0C\r", $this->pos);
    if ($this->isAtEnd()) {
      return;
    }
    $next = $this->input[$this->pos];
    if ($next !== '/' && PHP\ord($next) < 0x80) {
      return;
    }
    $skipped = $this->peekMatch(
      re"~\G(?:
          [\t\n\x0B\x0C\r\p{Zs}\x{2028}\x{2029}\x{FEFF}]++  # whitespace
        | // [^\n\r\x{2028}\x{2029}]*+                      # `//` comment
        | /\* (?: [^*]++ | \*(?!/) )*+ \*/                  # `/* */` comment
      )*+~sux",
    );
    $this->pos += Str\length($skipped);
  }

  // Ported from C++ `Json5Reader::expectCommaOrEnd()`, without its check for a
  // second comma: in `[1,,2]` the next read rejects it.
  private function expectCommaOrEnd()[write_props]: void {
    // Most values are followed directly by a comma.
    if (($this->input[$this->pos] ?? '') === ',' && $this->depth > 0) {
      $this->pos++;
      $this->skipWhitespaceAndComments();
      return;
    }
    $this->skipWhitespaceAndComments();
    $c = $this->peekChar();
    if ($c === ',') {
      if ($this->depth === 0) {
        return;
      }
      $this->pos++;
      $this->skipWhitespaceAndComments();
    } else if ($c !== ']' && $c !== '}' && $c !== '') {
      $this->fail("expected ',' or closing delimiter");
    }
  }

  // -- strings ----------------------------------------------------------------

  // A quoted string, without the comma after it, which a member name doesn't
  // have. Ported from C++ `Json5Reader::parseString()`.
  private function readQuoted()[write_props]: string {
    $quote = $this->readChar();
    $result = '';
    while (true) {
      // Bytes up to the next quote, backslash or newline are copied as is.
      $run = PHP\strcspn($this->input, $quote."\\\n\r", $this->pos);
      $result .= Str\slice($this->input, $this->pos, $run);
      $this->pos += $run;
      $c = $this->readChar();
      if ($c === $quote) {
        return $result;
      }
      if ($c === "\n" || $c === "\r") {
        $this->fail('unescaped newline in string');
      }
      $result .= $this->readEscape();
    }
  }

  // The character a backslash escape stands for, with the backslash consumed;
  // `''` for a line continuation.
  private function readEscape()[write_props]: string {
    $c = $this->readChar();
    if (C\contains_key(self::LINE_TERMINATORS, $c)) {
      if ($c === "\r") {
        $this->tryConsume("\n");
      }
      return '';
    }
    $decoded = self::SINGLE_CHAR_ESCAPES[$c] ?? null;
    if ($decoded is nonnull) {
      return $decoded;
    }
    // `\0` is NUL only when no digit follows: `\01` would be an octal escape.
    if ($c === '0' && !PHP\ctype_digit($this->peekChar())) {
      return "\0";
    }
    if (PHP\ctype_digit($c)) {
      $this->fail("unknown escape '\\".$c."' in string");
    }
    if ($c === 'x') {
      // A code point, not a raw byte: `"\xE9"` is U+00E9.
      return self::codePointToUtf8($this->readHexDigits(2));
    }
    if ($c === 'u') {
      return $this->readUnicodeEscape();
    }
    // Any other character escapes itself, e.g. `\"` and `\q`.
    return $c;
  }

  private function readHexDigits(int $count)[write_props]: int {
    $digits = Str\slice($this->input, $this->pos, $count);
    if (Str\length($digits) !== $count || !PHP\ctype_xdigit($digits)) {
      $this->fail('expected '.$count.' hex digits');
    }
    $this->pos += $count;
    return Math\from_base($digits, 16);
  }

  // The `\u` has been consumed.
  // Ported from C++ `decodeUnicodeEscape()`.
  private function readUnicodeEscape()[write_props]: string {
    $first = $this->readHexDigits(4);
    if ($first < 0xD800 || $first > 0xDFFF) {
      return self::codePointToUtf8($first);
    }
    if ($first >= 0xDC00 || !$this->tryConsume('\\u')) {
      $this->fail('invalid surrogate pair');
    }
    $second = $this->readHexDigits(4);
    if ($second < 0xDC00 || $second > 0xDFFF) {
      $this->fail('invalid surrogate pair');
    }
    return self::codePointToUtf8(
      0x10000 + (($first & 0x3FF) << 10) + ($second & 0x3FF),
    );
  }

  // Ported from C++ `folly::unicode_code_point_to_utf8()` in
  // `folly/Unicode.cpp`.
  private static function codePointToUtf8(int $code_point)[]: string {
    if ($code_point < 0x80) {
      return PHP\chr($code_point);
    }
    if ($code_point < 0x800) {
      return
        PHP\chr(0xC0 | ($code_point >> 6)).PHP\chr(0x80 | ($code_point & 0x3F));
    }
    if ($code_point < 0x10000) {
      return PHP\chr(0xE0 | ($code_point >> 12)).
        PHP\chr(0x80 | (($code_point >> 6) & 0x3F)).
        PHP\chr(0x80 | ($code_point & 0x3F));
    }
    return PHP\chr(0xF0 | ($code_point >> 18)).
      PHP\chr(0x80 | (($code_point >> 12) & 0x3F)).
      PHP\chr(0x80 | (($code_point >> 6) & 0x3F)).
      PHP\chr(0x80 | ($code_point & 0x3F));
  }

  // -- numbers ----------------------------------------------------------------

  // The characters at the cursor that can be part of a number or an
  // identifier, as in C++ `isNumberPart()`, so `01` is one invalid number.
  private function peekWord()[]: string {
    return Str\slice(
      $this->input,
      $this->pos,
      PHP\strspn($this->input, self::WORD_CHARS, $this->pos),
    );
  }

  // An unquoted member name. Ported from C++ `Json5Reader::readObjectName()`
  // and `readNameRest()`.
  private function readIdentifierName()[write_props]: string {
    $name =
      PHP\ctype_digit($this->peekChar()) ? '' : $this->readIdentifierChars();
    while (true) {
      $c = $this->peekChar();
      if ($c === '\\') {
        $this->pos++;
        if ($this->readChar() !== 'u') {
          $this->fail("expected '\\u' escape in object name");
        }
        $name .= $this->readUnicodeEscape();
      } else if (
        PHP\ord($c) >= 0x80 &&
        !Regex\matches($c, re"/^[\p{Zs}\x{2028}\x{2029}\x{FEFF}]$/u")
      ) {
        $name .= $c;
        $this->pos += Str\length($c);
      } else {
        return $name;
      }
      $name .= $this->readIdentifierChars();
    }
  }

  private function readIdentifierChars()[write_props]: string {
    $chars = $this->peekMatch(re"/\G[A-Za-z0-9_\$]*+/");
    $this->pos += Str\length($chars);
    return $chars;
  }

  // The word at the cursor, which must be a value: a number, `true`, `false`
  // or `null`. `ONE` in `{"enumValue": ONE}` is a word but not a value, and,
  // as in C++, neither is an integer outside int64.
  private function peekValue()[]: TJson5Value {
    $value = new TJson5Value($this->peekWord());
    if (C\contains_key(self::KEYWORDS, $value->text())) {
      return $value;
    }
    if ($value->toInt() is nonnull) {
      return $value;
    }
    $literal = $value->literal();
    if ($literal is null || $literal['integer']) {
      $this->fail('expected value');
    }
    return $value;
  }
}
