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

use namespace FlibSL\{C, Str}; // @oss-enable

module thrift.path;

/**
 * Reads a path string step by step, guided by the current type, since a
 * key's syntax depends on its type. Equivalent to C++ `PathParser`. Errors
 * quote the text not yet read.
 */
// @oss-disable: <<Oncalls('thrift')>>
final class ThriftPathParser {

  const string DIGITS = '0123456789';
  const string IDENTIFIER_CHARS =
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_';

  private TMemoryBuffer $buffer;
  private ?TSimpleJSONProtocol $json = null;

  internal function __construct(
    private string $path,
    private ?ThriftTypeSystem $typeSystem,
  )[] {
    $this->buffer = new TMemoryBuffer($path);
  }

  internal function isDone()[]: bool {
    return $this->buffer->peek(1) === '';
  }

  /**
   * Skips the optional type name a path starts with; it is not checked.
   */
  internal function skipTypeName()[write_props]: void {
    $next = $this->buffer->peek(1);
    if ($next === '' || C\contains_key(keyset['.', '[', '{'], $next)) {
      return;
    }
    $this->parseTypeName();
  }

  /**
   * The next step after a value of `$type`, and the type it leads to.
   */
  internal function parseNext(
    ThriftTypeRef $type,
  )[write_props]: (ThriftPathComponent, ThriftTypeRef) {
    while ($type is ThriftOpaqueAliasTypeRef) {
      $type = $type->targetType();
    }
    if ($type->kind() === ThriftTypeRefKind::ANY) {
      return $this->parseAnyType();
    }
    if ($type is ThriftListTypeRef) {
      if (!$this->tryConsume('[')) {
        throw $this->invalid('list traversal');
      }
      $length = $this->span(self::DIGITS);
      if ($length === 0) {
        throw $this->invalid('list traversal');
      }
      $index = self::parseIndex($this->buffer->readAll($length));
      if ($index is null) {
        throw $this->invalid(
          'list traversal',
          $length + $this->buffer->available(),
        );
      }
      if (!$this->tryConsume(']')) {
        throw $this->invalid('list traversal');
      }
      return tuple(new ThriftPathListElement($index), $type->elementType());
    }
    if ($type is ThriftSetTypeRef) {
      if (!$this->tryConsume('{')) {
        throw $this->invalid('set traversal');
      }
      $element_type = $type->elementType();
      $value = $this->parseValue($element_type);
      if (!$this->tryConsume('}')) {
        throw $this->invalid('set traversal');
      }
      return tuple(new ThriftPathSetElement($value), $element_type);
    }
    if ($type is ThriftMapTypeRef) {
      $is_key = $this->tryConsume('{');
      if (!$is_key && !$this->tryConsume('[')) {
        throw $this->invalid('map traversal');
      }
      $key_type = $type->keyType();
      $key = $this->parseValue($key_type);
      if (!$this->tryConsume($is_key ? '}' : ']')) {
        throw
          $this->invalid($is_key ? 'map key traversal' : 'map value traversal');
      }
      return $is_key
        ? tuple(new ThriftPathMapKey($key), $key_type)
        : tuple(new ThriftPathMapValue($key), $type->valueType());
    }
    if (!$type is ThriftStructuredTypeRef) {
      throw $this->invalid('traversal target');
    }
    if (!$this->tryConsume('.')) {
      throw $this->invalid('structured traversal');
    }
    $name = $this->parseIdentifier();
    $field = $type->tryAtName($name);
    if ($field is null) {
      throw $this->invalid(
        'field name `'.
        $name.
        '` in traversal of structured type `'.
        $type->uri().
        '`',
      );
    }
    return tuple(new ThriftPathFieldAccess($type, $field), $field->type());
  }

  private function parseAnyType(
  )[write_props]: (ThriftPathComponent, ThriftTypeRef) {
    if (!$this->tryConsume('[')) {
      throw $this->invalid('any traversal');
    }
    // Type names have no `]`: containers use angle brackets.
    $end = $this->find(']', 0);
    if ($end is null) {
      throw $this->invalid('any traversal');
    }
    $id = self::parseWholeTypeName(
      $this->buffer->readAll($end),
      'any traversal type',
    );
    $this->buffer->readAll(1);
    $type = ($this->typeSystem as nonnull)->resolveTypeId($id);
    return tuple(new ThriftPathAnyType($type), $type);
  }

  private function parseTypeName(
  )[write_props]: facebook\thrift\type_system\TypeId {
    $primitives = dict[
      'bool' => ThriftTypeIds::bool<>,
      'byte' => ThriftTypeIds::byte<>,
      'i16' => ThriftTypeIds::i16<>,
      'i32' => ThriftTypeIds::i32<>,
      'i64' => ThriftTypeIds::i64<>,
      'float' => ThriftTypeIds::float<>,
      'double' => ThriftTypeIds::double<>,
      'string' => ThriftTypeIds::string<>,
      'binary' => ThriftTypeIds::binary<>,
      'any' => ThriftTypeIds::any<>,
    ];
    foreach ($primitives as $name => $make) {
      if ($this->tryConsumePrimitive($name)) {
        return $make();
      }
    }
    if ($this->tryConsume('list<')) {
      return ThriftTypeIds::list(self::parseWholeTypeName(
        $this->consumeTo('>', 'container name'),
        'container element type',
      ));
    }
    if ($this->tryConsume('set<')) {
      return ThriftTypeIds::set(self::parseWholeTypeName(
        $this->consumeTo('>', 'container name'),
        'container element type',
      ));
    }
    if ($this->tryConsume('map<')) {
      $key = self::parseWholeTypeName(
        $this->consumeTo(',', 'map name'),
        'map key type',
      );
      $value = self::parseWholeTypeName(
        $this->consumeTo('>', 'map name'),
        'map value type',
      );
      return ThriftTypeIds::map($key, $value);
    }
    // A URI, or a bare name as paths print user types: it ends at the next
    // step, or at the `]` closing an `any` step.
    $slash = $this->find('/', 0);
    $selector = $this->find('[{', 0);
    if ($slash is null || ($selector is nonnull && $selector < $slash)) {
      $slash = 0;
    }
    $length = $this->find('.[]{', $slash) ?? $this->buffer->available();
    if ($length === 0) {
      throw $this->invalid('type name');
    }
    return ThriftTypeIds::uri($this->buffer->readAll($length));
  }

  private static function parseWholeTypeName(
    string $type_name,
    string $error,
  )[write_props]: facebook\thrift\type_system\TypeId {
    $parser = new self($type_name, null);
    $id = $parser->parseTypeName();
    if (!$parser->isDone()) {
      throw $parser->invalid($error);
    }
    return $id;
  }

  /**
   * The text up to `$terminator` at the current `<>` depth, consumed with
   * the terminator and, after a `,`, one space.
   */
  private function consumeTo(
    string $terminator,
    string $error,
  )[write_props]: string {
    $depth = 1;
    for ($pos = 0; ; $pos++) {
      $char = $this->buffer->peek(1, $pos);
      if ($char === '') {
        throw $this->invalid($error);
      }
      if ($char === '<') {
        $depth++;
      } else if ($char === '>') {
        $depth--;
        if ($depth === 0) {
          if ($terminator !== '>') {
            throw $this->invalid($error);
          }
          $consumed = $this->buffer->readAll($pos);
          $this->buffer->readAll(1);
          return $consumed;
        }
      } else if ($char === ',' && $terminator === ',' && $depth === 1) {
        $consumed = $this->buffer->readAll($pos);
        $this->buffer->readAll(1);
        $this->tryConsume(' ');
        return $consumed;
      }
    }
  }

  private function parseIdentifier()[write_props]: string {
    $length = $this->span(self::IDENTIFIER_CHARS);
    if ($length === 0) {
      throw $this->invalid('identifier');
    }
    return $this->buffer->readAll($length);
  }

  /**
   * A SimpleJSON value of `$type` from the start of the text.
   */
  private function parseValue(
    ThriftTypeRef $type,
  )[write_props]: IThriftDynamicValue {
    $json = $this->json ?? TSimpleJSONProtocol::cppCompatible($this->buffer);
    $this->json = $json;
    $unread = $this->buffer->available();
    try {
      // `readFrom` reads only the literal, so the closing delimiter is left
      // for the caller.
      return ThriftDynamicValue::readFrom($type, $json);
    } catch (ThriftInvalidTypeException $e) {
      throw $e;
    } catch (TException $e) {
      $invalid = $this->invalid(
        'serialized value literal ('.$e->getMessage().')',
        $unread,
      );
      $invalid->setPrevious($e);
      throw $invalid;
    }
  }

  private function tryConsume(string $prefix)[write_props]: bool {
    $length = Str\length($prefix);
    if ($this->buffer->peek($length) !== $prefix) {
      return false;
    }
    $this->buffer->readAll($length);
    return true;
  }

  /**
   * A primitive type name, unless it begins a longer name such as the URI
   * `bool.example/Record`.
   */
  private function tryConsumePrimitive(string $name)[write_props]: bool {
    $length = Str\length($name);
    if ($this->buffer->peek($length) !== $name) {
      return false;
    }
    $next = $this->buffer->peek(1, $length);
    if (
      $next !== '' &&
      !C\contains_key(keyset[',', '[', '{', '}', ']', '>'], $next)
    ) {
      return false;
    }
    $this->buffer->readAll($length);
    return true;
  }

  /**
   * A list index, or null if it doesn't fit in a Hack int (2^63 - 1). C++
   * reads indexes up to 2^64 - 1, so larger ones parse there and not here.
   */
  private static function parseIndex(string $digits)[]: ?int {
    $digits = Str\trim_left($digits, '0');
    if ($digits === '') {
      return 0;
    }
    return Str\to_int($digits);
  }

  /**
   * The number of unread characters from the start that are in `$chars`.
   */
  private function span(string $chars)[]: int {
    for ($length = 0; ; $length++) {
      $char = $this->buffer->peek(1, $length);
      if ($char === '' || !Str\contains($chars, $char)) {
        return $length;
      }
    }
  }

  /**
   * The first unread position at or after `$from` holding one of `$chars`.
   */
  private function find(string $chars, int $from)[]: ?int {
    for ($pos = $from; ; $pos++) {
      $char = $this->buffer->peek(1, $pos);
      if ($char === '') {
        return null;
      }
      if (Str\contains($chars, $char)) {
        return $pos;
      }
    }
  }

  /**
   * Quotes the last `$unread` characters, the text not yet read by default.
   */
  private function invalid(
    string $what,
    ?int $unread = null,
  )[write_props]: ThriftInvalidPathAccessException {
    $unread ??= $this->buffer->available();
    return new ThriftInvalidPathAccessException(
      'Invalid '.
      $what.
      ': '.
      Str\slice($this->path, Str\length($this->path) - $unread),
    );
  }
}
