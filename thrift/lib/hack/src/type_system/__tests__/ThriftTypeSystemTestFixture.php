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

module thrift.type_system;

/**
 * A small `SerializableTypeSystem` shared by the type system tests:
 *
 *   struct Point { 1: i32 x; 2: optional string label; 3: terse list<string>
 *                  tags; 4: optional Point next; 5: Color color; }
 *   union Shape { 1: Point point; 2: double radius; }
 *   enum Color {}
 *   UserId: opaque alias of i32
 */
<<Oncalls('thrift')>>
final class ThriftTypeSystemTestFixture {
  const string POINT = 'meta.com/thrift/test/Point';
  const string SHAPE = 'meta.com/thrift/test/Shape';
  const string COLOR = 'meta.com/thrift/test/Color';
  const string USER_ID = 'meta.com/thrift/test/UserId';

  public static function typeSystem(): ThriftSerializedTypeSystem {
    return ThriftSerializedTypeSystem::fromStruct(self::serialized());
  }

  public static function serialized(
  ): facebook\thrift\type_system\SerializableTypeSystem {
    return facebook\thrift\type_system\SerializableTypeSystem::fromShape(shape(
      'types' => dict[
        self::POINT => self::entry(
          facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
            shape(
              'structDef' =>
                facebook\thrift\type_system\SerializableStructDefinition::fromShape(
                  shape(
                    'fields' => vec[
                      self::field(
                        1,
                        'x',
                        facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
                        self::i32Id(),
                      ),
                      self::field(
                        2,
                        'label',
                        facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
                        self::stringId(),
                      ),
                      self::field(
                        3,
                        'tags',
                        facebook\thrift\type_system\PresenceQualifier::TERSE,
                        facebook\thrift\type_system\TypeId::fromShape(shape(
                          'listType' =>
                            facebook\thrift\type_system\ListTypeId::fromShape(
                              shape('elementType' => self::stringId()),
                            ),
                        )),
                      ),
                      self::field(
                        4,
                        'next',
                        facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
                        self::userId(self::POINT),
                      ),
                      self::field(
                        5,
                        'color',
                        facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
                        self::userId(self::COLOR),
                      ),
                    ],
                  ),
                ),
            ),
          ),
        ),
        self::SHAPE => self::entry(
          facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
            shape(
              'unionDef' =>
                facebook\thrift\type_system\SerializableUnionDefinition::fromShape(
                  shape(
                    'fields' => vec[
                      self::field(
                        1,
                        'point',
                        facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
                        self::userId(self::POINT),
                      ),
                      self::field(
                        2,
                        'radius',
                        facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
                        facebook\thrift\type_system\TypeId::fromShape(shape(
                          'doubleType' =>
                            facebook\thrift\type_system\DoubleTypeId::withDefaultValues(),
                        )),
                      ),
                    ],
                  ),
                ),
            ),
          ),
        ),
        self::COLOR => self::entry(
          facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
            shape(
              'enumDef' =>
                facebook\thrift\type_system\SerializableEnumDefinition::withDefaultValues(),
            ),
          ),
        ),
        self::USER_ID => self::entry(
          facebook\thrift\type_system\SerializableTypeDefinition::fromShape(
            shape(
              'opaqueAliasDef' =>
                facebook\thrift\type_system\SerializableOpaqueAliasDefinition::fromShape(
                  shape('targetType' => self::i32Id()),
                ),
            ),
          ),
        ),
      ],
    ));
  }

  public static function i32Id(): facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'i32Type' => facebook\thrift\type_system\I32TypeId::withDefaultValues(),
    ));
  }

  public static function stringId(): facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(shape(
      'stringType' =>
        facebook\thrift\type_system\StringTypeId::withDefaultValues(),
    ));
  }

  public static function userId(
    string $uri,
  ): facebook\thrift\type_system\TypeId {
    return facebook\thrift\type_system\TypeId::fromShape(
      shape('userDefinedType' => $uri),
    );
  }

  private static function field(
    int $id,
    string $name,
    facebook\thrift\type_system\PresenceQualifier $presence,
    facebook\thrift\type_system\TypeId $type,
  ): facebook\thrift\type_system\SerializableFieldDefinition {
    return facebook\thrift\type_system\SerializableFieldDefinition::fromShape(
      shape(
        'identity' => facebook\thrift\type_system\FieldIdentity::fromShape(
          shape('id' => $id, 'name' => $name),
        ),
        'presence' => $presence,
        'type' => $type,
      ),
    );
  }

  private static function entry(
    facebook\thrift\type_system\SerializableTypeDefinition $definition,
  ): facebook\thrift\type_system\SerializableTypeDefinitionEntry {
    return
      facebook\thrift\type_system\SerializableTypeDefinitionEntry::fromShape(
        shape('definition' => $definition),
      );
  }
}
