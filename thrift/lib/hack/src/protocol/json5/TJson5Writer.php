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

use namespace FlibSL\{Math, Regex, Str}; // @oss-enable

/**
 * Writes JSON or JSON5 text byte for byte like the C++
 * `apache::thrift::json5::detail::JsonWriter`. Calls must be in sequence: each
 * object value follows its name.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class TJson5Writer {

  private string $out = '';
  // Open lists and objects, for indentation.
  private int $depth = 0;
  // Whether `writeObjectName()` was the last write, so the next value follows
  // the name instead of starting an element.
  private bool $afterName = false;
  // Whether the innermost open container has an element: then a comma goes
  // before its next element, and its closing bracket goes on its own line,
  // after a trailing comma in JSON5. An empty container closes as `{}`.
  private bool $commaPending = false;

  // - `json5`: writes a trailing comma after the last element, and object
  //   names that are identifiers unquoted.
  // - `allowNanInf`: writes `NaN` and `Infinity` bare; without it they are
  //   written as strings, as C++ `Json5ProtocolWriter` does.
  // - `indentWidth`: 0 writes no whitespace.
  public function __construct(
    private named bool $json5 = false,
    private named bool $allowNanInf = false,
    private named int $indentWidth = 0,
  )[] {}

  // The text written since the last call, so that each top-level value is
  // taken once.
  public function takeOutput()[write_props]: string {
    $out = $this->out;
    $this->out = '';
    return $out;
  }

  public function writeListBegin()[write_props]: void {
    $this->open('[');
  }

  public function writeListEnd()[write_props]: void {
    $this->close(']');
  }

  public function writeObjectBegin()[write_props]: void {
    $this->open('{');
  }

  public function writeObjectEnd()[write_props]: void {
    $this->close('}');
  }

  // Writes a JSON object name, the text before a member's colon; both thrift
  // struct field names and thrift map keys become JSON object names. The next
  // write is the member's value.
  public function writeObjectName(string $name)[write_props]: void {
    $this->beginElement();
    // An ASCII identifier, like `$_` but not `1` or `a-b`, needs no quotes.
    $unquoted =
      $this->json5 && Regex\matches($name, re"/^[A-Za-z_\$][A-Za-z0-9_\$]*\z/");
    $this->out .= $unquoted ? $name : self::quote($name);
    $this->out .= $this->indentWidth > 0 ? ': ' : ':';
    $this->afterName = true;
  }

  public function writeBool(bool $value)[write_props]: void {
    $this->writeValue($value ? 'true' : 'false');
  }

  public function writeInt(int $value)[write_props]: void {
    $this->writeValue((string)$value);
  }

  // Rounds to binary32 first, so e.g. `1e39` is written as `Infinity`.
  public function writeFloat(float $value)[write_props]: void {
    $this->writeFloatingPoint(ThriftFloatText::toBinary32($value), single=true);
  }

  public function writeDouble(float $value)[write_props]: void {
    $this->writeFloatingPoint($value, single=false);
  }

  public function writeString(string $value)[write_props]: void {
    $this->writeValue(self::quote($value));
  }

  // `writeNull()` isn't for production use: thrift values are never null. It
  // exists so that the test transcoder can write back what `readNull()` reads.
  <<__TestsBypassVisibility>>
  private function writeNull()[write_props]: void {
    $this->writeValue('null');
  }

  private function writeFloatingPoint(
    float $value,
    named bool $single,
  )[write_props]: void {
    if (PHP\is_finite($value)) {
      $this->writeValue(ThriftFloatText::renderFloat(
        $value,
        $single,
        /* read_as_double = */ false,
        /* scientific_from_exponent = */ $single ? 7 : 16,
      ));
      return;
    }
    $text = (ThriftFloatText::bits($value) < 0 ? '-' : '').
      (Math\is_nan($value) ? 'NaN' : 'Infinity');
    $this->writeValue($this->allowNanInf ? $text : '"'.$text.'"');
  }

  private function open(string $begin)[write_props]: void {
    $this->beginValue();
    $this->out .= $begin;
    $this->depth++;
    $this->commaPending = false;
  }

  private function close(string $end)[write_props]: void {
    $this->depth--;
    if ($this->commaPending) {
      $this->out .= ($this->json5 ? ',' : '').$this->newline();
    }
    $this->out .= $end;
    $this->commaPending = true;
  }

  private function writeValue(string $text)[write_props]: void {
    $this->beginValue();
    $this->out .= $text;
    $this->commaPending = true;
  }

  // A top-level value has no separator or line break, and a member's value
  // follows its name.
  private function beginValue()[write_props]: void {
    if ($this->depth > 0 && !$this->afterName) {
      $this->beginElement();
    }
    $this->afterName = false;
  }

  // Starts a list value or an object name on its own line.
  private function beginElement()[write_props]: void {
    if ($this->commaPending) {
      $this->out .= ',';
    }
    $this->out .= $this->newline();
  }

  // A line break indented for the open containers; nothing when `indentWidth`
  // is 0.
  private function newline()[]: string {
    return $this->indentWidth > 0
      ? "\n".Str\repeat(' ', $this->depth * $this->indentWidth)
      : '';
  }

  // Escapes only `"`, `\` and characters below U+0020, so `"/\x01é"` is written
  // as `"/\u0001é"`, matching the other languages byte for byte. Invalid UTF-8
  // throws.
  private static function quote(string $text)[]: string {
    $error = null;
    $quoted = PHP\json_encode_pure(
      $text,
      inout $error,
      JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE,
    );
    if (!($quoted is string)) {
      throw new TProtocolException(
        'TJson5Writer: invalid UTF-8 in string',
        TProtocolException::INVALID_DATA,
      );
    }
    return $quoted;
  }
}
