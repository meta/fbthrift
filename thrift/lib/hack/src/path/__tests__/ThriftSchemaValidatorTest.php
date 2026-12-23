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
final class ThriftSchemaValidatorTest extends WWWTest {
  use ClassLevelTest;

  const string ADDRESS = 'meta.com/thrift/test/Address';
  const string PERSON = 'meta.com/thrift/test/Person';
  const string RESULT = 'meta.com/thrift/test/Result';
  const string COLOR = 'meta.com/thrift/test/Color';
  const string TIMESTAMP = 'meta.com/thrift/test/Timestamp';
  const string KEY = 'meta.com/thrift/test/Key';
  const string ITEM = 'meta.com/thrift/test/Item';
  const string HOLDER = 'meta.com/thrift/test/Holder';
  const string CONTAINER = 'meta.com/thrift/test/Container';

  public static function providePerson(
  ): dict<string, (ThriftDynamicProtocol)> {
    return dict[
      'compact' => tuple(ThriftDynamicProtocol::COMPACT),
      'binary' => tuple(ThriftDynamicProtocol::BINARY),
    ];
  }

  <<DataProvider('providePerson')>>
  public function testConformingStruct(ThriftDynamicProtocol $protocol): void {
    $bytes = self::bytes($protocol, $p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Alice');
      self::i32Field($p, 2, 30);
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $bytes,
      ThriftSchemaValidationResult::MAYBE,
      $protocol,
    );
  }

  <<DataProvider('providePerson')>>
  public function testUnknownField(ThriftDynamicProtocol $protocol): void {
    $bytes = self::bytes($protocol, $p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Alice');
      self::i32Field($p, 9, 30);
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $bytes,
      ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS,
      $protocol,
    );
  }

  /**
   * Field id 0 is always unknown, as in C++.
   */
  public function testFieldIdZeroIsUnknown(): void {
    $bytes = self::compact($p ==> {
      $p->writeStructBegin('');
      self::i32Field($p, 0, 1);
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $bytes,
      ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS,
    );
  }

  <<DataProvider('providePerson')>>
  public function testTypeMismatch(ThriftDynamicProtocol $protocol): void {
    $bytes = self::bytes($protocol, $p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 2, 'thirty');
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $bytes,
      ThriftSchemaValidationResult::NO,
      $protocol,
    );
  }

  public function testNestedStruct(): void {
    $conforming = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::STRUCT, 3);
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Seattle');
      self::stop($p);
      $p->writeFieldEnd();
      self::stop($p);
    });
    $unknown = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::STRUCT, 3);
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Seattle');
      self::i32Field($p, 2, 98101);
      self::stop($p);
      $p->writeFieldEnd();
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $conforming,
      ThriftSchemaValidationResult::MAYBE,
    );
    self::expectResult(
      self::PERSON,
      $unknown,
      ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS,
    );
  }

  public function testList(): void {
    $conforming = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::LST, 4);
      $p->writeListBegin(TType::STRING, 2);
      $p->writeString('a');
      $p->writeString('b');
      $p->writeListEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    $wrong_elements = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::LST, 4);
      $p->writeListBegin(TType::I32, 2);
      $p->writeI32(1);
      $p->writeI32(2);
      $p->writeListEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $conforming,
      ThriftSchemaValidationResult::MAYBE,
    );
    self::expectResult(
      self::PERSON,
      $wrong_elements,
      ThriftSchemaValidationResult::NO,
    );
  }

  /**
   * The wire's container kind isn't checked against the type's, as in C++.
   */
  public function testSetOnTheWireFitsAList(): void {
    $bytes = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::SET, 4);
      $p->writeSetBegin(TType::STRING, 1);
      $p->writeString('a');
      $p->writeSetEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    self::expectResult(
      self::PERSON,
      $bytes,
      ThriftSchemaValidationResult::MAYBE,
    );
  }

  /**
   * A container-typed field whose wire type isn't a container throws, as
   * C++'s container reader does.
   */
  public function testScalarForAContainerThrows(): void {
    $bytes = self::compact($p ==> {
      $p->writeStructBegin('');
      self::i32Field($p, 4, 1);
      self::stop($p);
    });
    expect(
      () ==> ThriftSchemaValidator::validate(
        self::type(self::PERSON),
        $bytes,
        ThriftDynamicProtocol::COMPACT,
      ),
    )->toThrow(TProtocolException::class, 'Unexpected container type');
  }

  public function testPrimitives(): void {
    expect(ThriftSchemaValidator::validate(
      ThriftTypeSystem::i32(),
      self::compact($p ==> $p->writeI32(42)),
      ThriftDynamicProtocol::COMPACT,
    ))->toEqual(ThriftSchemaValidationResult::MAYBE);
    expect(ThriftSchemaValidator::validate(
      ThriftTypeSystem::string(),
      self::compact($p ==> $p->writeString('hello world')),
      ThriftDynamicProtocol::COMPACT,
    ))->toEqual(ThriftSchemaValidationResult::MAYBE);
  }

  public function testUnion(): void {
    $bytes = self::compact($p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 1, 'ok');
      self::stop($p);
    });
    self::expectResult(
      self::RESULT,
      $bytes,
      ThriftSchemaValidationResult::MAYBE,
    );
  }

  public function testSetAndMap(): void {
    $bytes = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::MAP, 1);
      $p->writeMapBegin(TType::STRING, TType::STRUCT, 1);
      $p->writeString('a');
      $p->writeStructBegin('');
      self::i32Field($p, 1, 2);
      self::stop($p);
      $p->writeMapEnd();
      $p->writeFieldEnd();
      $p->writeFieldBegin('', TType::SET, 3);
      $p->writeSetBegin(TType::STRUCT, 1);
      $p->writeStructBegin('');
      self::i32Field($p, 1, 3);
      self::stop($p);
      $p->writeSetEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    self::expectResult(
      self::CONTAINER,
      $bytes,
      ThriftSchemaValidationResult::MAYBE,
    );
  }

  /**
   * Enums are i32 on the wire; an `any` must be a struct, whose contents
   * aren't checked; an opaque alias is checked as its target.
   */
  public function testEnumAnyAndOpaqueAlias(): void {
    $conforming = self::compact($p ==> {
      $p->writeStructBegin('');
      self::i32Field($p, 1, 2);
      $p->writeFieldBegin('', TType::STRUCT, 2);
      $p->writeStructBegin('');
      self::stringField($p, 1, 'arbitrary data');
      self::stop($p);
      $p->writeFieldEnd();
      $p->writeFieldBegin('', TType::I64, 3);
      $p->writeI64(1234567890123);
      $p->writeFieldEnd();
      self::stop($p);
    });
    $alias_mismatch = self::compact($p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 3, 'not a timestamp');
      self::stop($p);
    });
    $any_mismatch = self::compact($p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 2, 'not a struct');
      self::stop($p);
    });
    self::expectResult(
      self::HOLDER,
      $conforming,
      ThriftSchemaValidationResult::MAYBE,
    );
    self::expectResult(
      self::HOLDER,
      $alias_mismatch,
      ThriftSchemaValidationResult::NO,
    );
    self::expectResult(
      self::HOLDER,
      $any_mismatch,
      ThriftSchemaValidationResult::NO,
    );
  }

  /**
   * Bytes after the value make it not fit. In compact, an i64 read as an i32
   * fits: Hack's compact reader reads a varint of any length, where C++
   * stops after five bytes and throws.
   */
  public function testTrailingBytes(): void {
    expect(ThriftSchemaValidator::validate(
      ThriftTypeSystem::i32(),
      self::bytes(
        ThriftDynamicProtocol::BINARY,
        $p ==> $p->writeI64(0x123456789ABCDEF0),
      ),
      ThriftDynamicProtocol::BINARY,
    ))->toEqual(ThriftSchemaValidationResult::NO);
    expect(ThriftSchemaValidator::validate(
      ThriftTypeSystem::i32(),
      self::compact($p ==> $p->writeI64(0x123456789ABCDEF0)),
      ThriftDynamicProtocol::COMPACT,
    ))->toEqual(ThriftSchemaValidationResult::MAYBE);
    expect(ThriftSchemaValidator::validate(
      ThriftTypeSystem::i32(),
      self::compact($p ==> {
        $p->writeI32(42);
        $p->writeI32(999);
      }),
      ThriftDynamicProtocol::COMPACT,
    ))->toEqual(ThriftSchemaValidationResult::NO);
    $after_struct = self::compact($p ==> {
      $p->writeStructBegin('');
      self::i32Field($p, 2, 42);
      self::stop($p);
      $p->writeI32(999);
    });
    self::expectResult(
      self::PERSON,
      $after_struct,
      ThriftSchemaValidationResult::NO,
    );
    expect(ThriftSchemaValidator::validate(
      ThriftTypeSystem::listOf(ThriftTypeSystem::i32()),
      self::compact($p ==> {
        $p->writeListBegin(TType::I32, 1);
        $p->writeI32(1);
        $p->writeListEnd();
        $p->writeI32(999);
      }),
      ThriftDynamicProtocol::COMPACT,
    ))->toEqual(ThriftSchemaValidationResult::NO);
  }

  public function testListOfStructs(): void {
    $mismatch = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::LST, 4);
      $p->writeListBegin(TType::STRUCT, 2);
      $p->writeStructBegin('');
      self::i32Field($p, 1, 1);
      self::stop($p);
      $p->writeStructBegin('');
      self::stringField($p, 1, 'two');
      self::stop($p);
      $p->writeListEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    $unknown = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::LST, 4);
      $p->writeListBegin(TType::STRUCT, 1);
      $p->writeStructBegin('');
      self::i32Field($p, 1, 1);
      self::i32Field($p, 2, 2);
      self::stop($p);
      $p->writeListEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });

    $result = ThriftSchemaValidator::validateWithPaths(
      self::type(self::CONTAINER),
      $mismatch,
      ThriftDynamicProtocol::COMPACT,
    );
    expect($result->result())->toEqual(ThriftSchemaValidationResult::NO);
    expect(self::mismatches($result))->toEqual(vec[
      tuple('Container.list[1].quantity', 'i32', 'STRING'),
    ]);

    $result = ThriftSchemaValidator::validateWithPaths(
      self::type(self::CONTAINER),
      $unknown,
      ThriftDynamicProtocol::COMPACT,
    );
    expect($result->result())->toEqual(
      ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS,
    );
    expect(self::unknowns($result))->toEqual(vec[
      tuple('Container.list[0]', '2'),
    ]);
  }

  public function testPathsOfUnknownAndMismatchedFields(): void {
    $unknown = self::compact($p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Alice');
      self::i32Field($p, 9, 30);
      $p->writeFieldBegin('', TType::STRUCT, 3);
      $p->writeStructBegin('');
      self::i32Field($p, 2, 98101);
      self::stop($p);
      $p->writeFieldEnd();
      self::stop($p);
    });
    $mismatch = self::compact($p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Alice');
      $p->writeFieldBegin('', TType::BOOL, 2);
      $p->writeBool(true);
      $p->writeFieldEnd();
      self::stop($p);
    });

    $result = ThriftSchemaValidator::validateWithPaths(
      self::type(self::PERSON),
      $unknown,
      ThriftDynamicProtocol::COMPACT,
    );
    expect($result->result())->toEqual(
      ThriftSchemaValidationResult::MAYBE_WITH_UNKNOWN_FIELDS,
    );
    expect(self::unknowns($result))->toEqual(vec[
      tuple('Person', '9'),
      tuple('Person.address', '2'),
    ]);
    expect($result->mismatchedFields())->toBeEmpty();

    $result = ThriftSchemaValidator::validateWithPaths(
      self::type(self::PERSON),
      $mismatch,
      ThriftDynamicProtocol::COMPACT,
    );
    expect($result->result())->toEqual(ThriftSchemaValidationResult::NO);
    expect($result->unknownFields())->toBeEmpty();
    expect(self::mismatches($result))->toEqual(vec[
      tuple('Person.age', 'i32', 'BOOL'),
    ]);
  }

  public function testConformingBytesHaveNoPaths(): void {
    $bytes = self::compact($p ==> {
      $p->writeStructBegin('');
      self::stringField($p, 1, 'Alice');
      self::i32Field($p, 2, 30);
      self::stop($p);
    });
    $result = ThriftSchemaValidator::validateWithPaths(
      self::type(self::PERSON),
      $bytes,
      ThriftDynamicProtocol::COMPACT,
    );
    expect($result->result())->toEqual(ThriftSchemaValidationResult::MAYBE);
    expect($result->unknownFields())->toBeEmpty();
    expect($result->mismatchedFields())->toBeEmpty();
  }

  /**
   * Paths into a map value name its key, opaque-alias keys included, and
   * paths into a set element name the element.
   */
  public function testPathsNameKeysAndElements(): void {
    $map_value = (int $field) ==> self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::MAP, $field);
      $p->writeMapBegin(TType::STRING, TType::STRUCT, 1);
      $p->writeString('target');
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::BOOL, 1);
      $p->writeBool(true);
      $p->writeFieldEnd();
      self::stop($p);
      $p->writeMapEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    $set_element = self::compact($p ==> {
      $p->writeStructBegin('');
      $p->writeFieldBegin('', TType::SET, 3);
      $p->writeSetBegin(TType::STRUCT, 1);
      $p->writeStructBegin('');
      self::i32Field($p, 1, 7);
      self::i32Field($p, 2, 42);
      self::stop($p);
      $p->writeSetEnd();
      $p->writeFieldEnd();
      self::stop($p);
    });
    $container = self::type(self::CONTAINER);

    expect(self::mismatches(ThriftSchemaValidator::validateWithPaths(
      $container,
      $map_value(1),
      ThriftDynamicProtocol::COMPACT,
    )))->toEqual(vec[
      tuple('Container.items["target"].quantity', 'i32', 'BOOL'),
    ]);
    expect(self::mismatches(ThriftSchemaValidator::validateWithPaths(
      $container,
      $map_value(2),
      ThriftDynamicProtocol::COMPACT,
    )))->toEqual(vec[
      tuple('Container.keyed["target"].quantity', 'i32', 'BOOL'),
    ]);
    expect(self::unknowns(ThriftSchemaValidator::validateWithPaths(
      $container,
      $set_element,
      ThriftDynamicProtocol::COMPACT,
    )))->toEqual(vec[
      tuple('Container.members{{"quantity":7}}', '2'),
    ]);
  }

  public function testJsonProtocolsAreRejected(): void {
    expect(
      () ==> ThriftSchemaValidator::validate(
        ThriftTypeSystem::i32(),
        '1',
        ThriftDynamicProtocol::SIMPLE_JSON,
      ),
    )->toThrow(InvalidArgumentException::class);
  }

  private static function expectResult(
    string $uri,
    string $bytes,
    ThriftSchemaValidationResult $expected,
    ThriftDynamicProtocol $protocol = ThriftDynamicProtocol::COMPACT,
  ): void {
    expect(ThriftSchemaValidator::validate(self::type($uri), $bytes, $protocol))
      ->toEqual($expected);
  }

  private static function unknowns(
    ThriftSchemaValidationResultWithPaths $result,
  ): vec<(string, string)> {
    return Vec\map(
      $result->unknownFields(),
      $u ==> tuple($u->parentPath()->toString(), $u->fieldIdentifier()),
    );
  }

  private static function mismatches(
    ThriftSchemaValidationResultWithPaths $result,
  ): vec<(string, string, string)> {
    return Vec\map(
      $result->mismatchedFields(),
      $m ==>
        tuple($m->path()->toString(), $m->expectedType(), $m->actualType()),
    );
  }

  private static function compact((function(TProtocol): mixed) $write): string {
    return self::bytes(ThriftDynamicProtocol::COMPACT, $write);
  }

  private static function bytes(
    ThriftDynamicProtocol $protocol,
    (function(TProtocol): mixed) $write,
  ): string {
    $buffer = new TMemoryBuffer();
    $write(
      $protocol === ThriftDynamicProtocol::BINARY
        ? new TBinaryProtocol($buffer)
        : new TCompactProtocol($buffer),
    );
    return $buffer->getBuffer();
  }

  private static function stringField(
    TProtocol $p,
    int $id,
    string $value,
  ): void {
    $p->writeFieldBegin('', TType::STRING, $id);
    $p->writeString($value);
    $p->writeFieldEnd();
  }

  private static function i32Field(TProtocol $p, int $id, int $value): void {
    $p->writeFieldBegin('', TType::I32, $id);
    $p->writeI32($value);
    $p->writeFieldEnd();
  }

  private static function stop(TProtocol $p): void {
    $p->writeFieldStop();
    $p->writeStructEnd();
  }

  private static function type(string $uri): ThriftUserDefinedTypeRef {
    $field = (
      int $id,
      string $name,
      facebook\thrift\type_system\TypeId $type,
    ) ==> ThriftTypeDefinitionHelper::field(
      id=$id,
      name=$name,
      presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
      type_id=$type,
    );
    return (new ThriftTypeSystemBuilder())
      ->addType(
        self::ADDRESS,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'city', ThriftTypeIds::string()),
        ]),
      )
      ->addType(
        self::PERSON,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'name', ThriftTypeIds::string()),
          $field(2, 'age', ThriftTypeIds::i32()),
          $field(3, 'address', ThriftTypeIds::uri(self::ADDRESS)),
          $field(4, 'tags', ThriftTypeIds::list(ThriftTypeIds::string())),
        ]),
      )
      ->addType(
        self::RESULT,
        ThriftTypeDefinitionHelper::union(vec[
          $field(1, 'success', ThriftTypeIds::string()),
          $field(2, 'errorCode', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        self::COLOR,
        ThriftTypeDefinitionHelper::enum(vec[
          ThriftTypeDefinitionHelper::enumValue('RED', 1),
          ThriftTypeDefinitionHelper::enumValue('GREEN', 2),
        ]),
      )
      ->addType(
        self::TIMESTAMP,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::i64()),
      )
      ->addType(
        self::KEY,
        ThriftTypeDefinitionHelper::opaqueAlias(ThriftTypeIds::string()),
      )
      ->addType(
        self::ITEM,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'quantity', ThriftTypeIds::i32()),
        ]),
      )
      ->addType(
        self::HOLDER,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(1, 'color', ThriftTypeIds::uri(self::COLOR)),
          $field(2, 'payload', ThriftTypeIds::any()),
          $field(3, 'timestamp', ThriftTypeIds::uri(self::TIMESTAMP)),
        ]),
      )
      ->addType(
        self::CONTAINER,
        ThriftTypeDefinitionHelper::struct(vec[
          $field(
            1,
            'items',
            ThriftTypeIds::map(
              ThriftTypeIds::string(),
              ThriftTypeIds::uri(self::ITEM),
            ),
          ),
          $field(
            2,
            'keyed',
            ThriftTypeIds::map(
              ThriftTypeIds::uri(self::KEY),
              ThriftTypeIds::uri(self::ITEM),
            ),
          ),
          $field(
            3,
            'members',
            ThriftTypeIds::set(ThriftTypeIds::uri(self::ITEM)),
          ),
          $field(
            4,
            'list',
            ThriftTypeIds::list(ThriftTypeIds::uri(self::ITEM)),
          ),
        ]),
      )
      ->build()
      ->userDefined($uri);
  }
}
