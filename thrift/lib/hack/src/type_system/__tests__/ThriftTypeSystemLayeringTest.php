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

<<Oncalls('thrift')>>
final class ThriftTypeSystemLayeringTest extends WWWTest {
  use ClassLevelTest;

  const string LINE = 'meta.com/thrift/test/Line';
  const string FILE = 'file://test.thrift';

  public function testLayeredOnBase(): void {
    $base = ThriftTypeSystemTestFixture::typeSystem();
    $layered = self::line()->buildLayeredOn($base);

    $start = ($layered->userDefined(self::LINE) as ThriftStructTypeRef)
      ->atName('start')
      ->type();
    expect($start)->toEqual(
      $base->userDefined(ThriftTypeSystemTestFixture::POINT),
    );
    expect($layered->getKnownUris())->toEqual(keyset[
      self::LINE,
      ThriftTypeSystemTestFixture::POINT,
      ThriftTypeSystemTestFixture::SHAPE,
      ThriftTypeSystemTestFixture::COLOR,
      ThriftTypeSystemTestFixture::USER_ID,
    ]);
    expect($base->getUserDefinedType(self::LINE))->toBeNull();
  }

  public function testLayeringOnlyAdds(): void {
    $base =
      self::line()->buildLayeredOn(ThriftTypeSystemTestFixture::typeSystem());
    expect(
      () ==> (new ThriftTypeSystemBuilder())
        ->addType(self::LINE, ThriftTypeDefinitionHelper::enum(vec[]))
        ->buildLayeredOn($base),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Type 'meta.com/thrift/test/Line' conflicts with existing definition in base TypeSystem",
    );
    expect(
      () ==> (new ThriftTypeSystemBuilder())
        ->addType(
          ThriftTypeSystemTestFixture::POINT,
          ThriftTypeDefinitionHelper::enum(vec[]),
        )
        ->buildLayeredOn($base),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Type 'meta.com/thrift/test/Point' conflicts with existing definition in base TypeSystem",
    );
    expect(
      () ==> (new ThriftTypeSystemBuilder())
        ->addType(
          'meta.com/thrift/test/Other',
          ThriftTypeDefinitionHelper::enum(vec[]),
          ThriftTypeDefinitionHelper::sourceInfo(self::FILE, 'Line'),
        )
        ->buildLayeredOn($base),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Source identifier 'Line' at location 'file://test.thrift' conflicts with existing definition in base TypeSystem",
    );
  }

  public function testSourceLookups(): void {
    $base =
      self::line()->buildLayeredOn(ThriftTypeSystemTestFixture::typeSystem());
    $layered = (new ThriftTypeSystemBuilder())
      ->addType(
        'meta.com/thrift/test/Mode',
        ThriftTypeDefinitionHelper::enum(vec[]),
        ThriftTypeDefinitionHelper::sourceInfo(self::FILE, 'Mode'),
      )
      ->buildLayeredOn($base);

    $line = expect(
      $layered->getUserDefinedTypeBySourceIdentifier(
        shape('location' => self::FILE, 'name' => 'Line'),
      ),
    )->toNotBeNull();
    expect($line->uri())->toEqual(self::LINE);
    expect(
      $layered->getSourceIdentifierForUserDefinedType(
        $layered->userDefined('meta.com/thrift/test/Mode'),
      ),
    )->toEqual(shape('location' => self::FILE, 'name' => 'Mode'));
    expect(
      Dict\map(
        $layered->getUserDefinedTypesAtLocation(self::FILE),
        $type ==> $type->uri(),
      ),
    )->toEqual(dict[
      'Line' => self::LINE,
      'Mode' => 'meta.com/thrift/test/Mode',
    ]);
    expect(
      $layered->getUserDefinedTypeBySourceIdentifier(
        shape('location' => self::FILE, 'name' => 'Missing'),
      ),
    )->toBeNull();
  }

  public function testPrunedKeepsDependencies(): void {
    $source =
      self::line()->buildLayeredOn(ThriftTypeSystemTestFixture::typeSystem());
    $pruned =
      ThriftTypeSystemBuilder::buildPrunedFrom($source, vec[self::LINE]);
    expect($pruned->getKnownUris())->toEqual(keyset[
      self::LINE,
      ThriftTypeSystemTestFixture::POINT,
      ThriftTypeSystemTestFixture::COLOR,
    ]);
    expect(
      $pruned->getSourceIdentifierForUserDefinedType(
        $pruned->userDefined(self::LINE),
      ),
    )->toEqual(shape('location' => self::FILE, 'name' => 'Line'));

    $without_sources = ThriftTypeSystemBuilder::buildPrunedFrom(
      $source,
      vec[self::LINE],
      include_source_info=false,
    );
    expect(
      $without_sources->getSourceIdentifierForUserDefinedType(
        $without_sources->userDefined(self::LINE),
      ),
    )->toBeNull();
    expect(
      () ==> ThriftTypeSystemBuilder::buildPrunedFrom(
        $source,
        vec['meta.com/thrift/test/Missing'],
      ),
    )->toThrow(
      nameof ThriftInvalidTypeException,
      "Type with URI 'meta.com/thrift/test/Missing' is not defined in this TypeSystem.",
    );
  }

  public function testPrunedFollowsCycles(): void {
    $node = 'meta.com/thrift/test/Node';
    $edge = 'meta.com/thrift/test/Edge';
    $source = (new ThriftTypeSystemBuilder())
      ->addType(
        $node,
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='edges',
            presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
            type_id=ThriftTypeIds::list(ThriftTypeIds::uri($edge)),
          ),
        ]),
      )
      ->addType(
        $edge,
        ThriftTypeDefinitionHelper::struct(vec[
          ThriftTypeDefinitionHelper::field(
            id=1,
            name='to',
            presence=facebook\thrift\type_system\PresenceQualifier::OPTIONAL,
            type_id=ThriftTypeIds::uri($node),
          ),
        ]),
      )
      ->build();
    expect(
      ThriftTypeSystemBuilder::buildPrunedFrom($source, vec[$node])
        ->getKnownUris(),
    )->toEqual(keyset[$node, $edge]);
  }

  public function testPrunedFollowsAnnotations(): void {
    $source = (new ThriftTypeSystemBuilder())
      ->addTypes(ThriftTypeSystemTestFixture::serialized())
      ->addType(
        self::LINE,
        ThriftTypeDefinitionHelper::enum(
          vec[],
          annotations=dict[
            ThriftTypeSystemTestFixture::POINT =>
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('fieldSetDatum' => dict[]),
              ),
          ],
        ),
      )
      ->build();
    expect(
      ThriftTypeSystemBuilder::buildPrunedFrom($source, vec[self::LINE])
        ->getKnownUris(),
    )->toEqual(keyset[
      self::LINE,
      ThriftTypeSystemTestFixture::POINT,
      ThriftTypeSystemTestFixture::COLOR,
    ]);
  }

  public function testPrunedKeepsDefinedStandardAnnotations(): void {
    $annotation = 'facebook.com/thrift/annotation/Experimental';
    $source = (new ThriftTypeSystemBuilder())
      ->addType($annotation, ThriftTypeDefinitionHelper::struct(vec[]))
      ->addType(
        self::LINE,
        ThriftTypeDefinitionHelper::enum(
          vec[],
          annotations=dict[
            $annotation =>
              facebook\thrift\type_system\SerializableRecord::fromShape(
                shape('fieldSetDatum' => dict[]),
              ),
          ],
        ),
      )
      ->build();
    expect(
      ThriftTypeSystemBuilder::buildPrunedFrom($source, vec[self::LINE])
        ->getKnownUris(),
    )->toEqual(keyset[self::LINE, $annotation]);
  }

  /**
   * struct Line { 1: Point start; } at file://test.thrift
   */
  private static function line(): ThriftTypeSystemBuilder {
    return (new ThriftTypeSystemBuilder())->addType(
      self::LINE,
      ThriftTypeDefinitionHelper::struct(vec[
        ThriftTypeDefinitionHelper::field(
          id=1,
          name='start',
          presence=facebook\thrift\type_system\PresenceQualifier::UNQUALIFIED,
          type_id=ThriftTypeIds::uri(ThriftTypeSystemTestFixture::POINT),
        ),
      ]),
      ThriftTypeDefinitionHelper::sourceInfo(self::FILE, 'Line'),
    );
  }
}
