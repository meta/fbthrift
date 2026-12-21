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
final class ThriftSerializationTraitTestProtocol
  extends TCompactProtocolAccelerated
  implements IThriftStructValueProtocol {

  const int TAKEN_SIZE = 5;

  public vec<IThriftStruct> $taken = vec[];

  public function __construct(
    TMemoryBuffer $transport,
    private bool $takesSimpleStructs,
  )[] {
    parent::__construct($transport);
  }

  public function writeStructValue(IThriftStruct $struct)[write_props]: ?int {
    if (!$this->takesSimpleStructs || !$struct is SimpleStruct) {
      return null;
    }
    $this->taken[] = $struct;
    return self::TAKEN_SIZE;
  }

  public function readStructValue(IThriftStruct $struct)[write_props]: ?int {
    if (!$this->takesSimpleStructs || !$struct is SimpleStruct) {
      return null;
    }
    $struct->a_string = 'taken';
    $this->taken[] = $struct;
    return self::TAKEN_SIZE;
  }
}

<<Oncalls('thrift')>>
final class ThriftSerializationTraitTest extends WWWTest {
  use ClassLevelTest;

  private static function complexStruct(): ComplexStruct {
    $simple = SimpleStruct::withDefaultValues();
    $simple->a_i32 = 1000;
    $simple->a_string = 'foo';
    $complex = ComplexStruct::withDefaultValues();
    $complex->a_simple_struct = $simple;
    $complex->simple_struct_list = Vector {$simple, $simple};
    $complex->a_container_struct = ContainerStruct::withDefaultValues();
    $complex->a_container_struct->i32_list = Vector {5, 6};
    return $complex;
  }

  private static function compact(IThriftStruct $struct): string {
    $transport = new TMemoryBuffer();
    $struct->write(new TCompactProtocolAccelerated($transport));
    return $transport->getBuffer();
  }

  public function testWriteTakesNestedStructsWhole(): void {
    $complex = self::complexStruct();
    $transport = new TMemoryBuffer();
    $protocol = new ThriftSerializationTraitTestProtocol($transport, true);

    $written = $complex->write($protocol);

    $simple = $complex->a_simple_struct as nonnull;
    expect($protocol->taken)->toEqual(vec[$simple, $simple, $simple]);
    $simple_size = Str\length(self::compact($simple));
    $size = Str\length(self::compact($complex)) - 3 * $simple_size;
    expect(Str\length($transport->getBuffer()))->toEqual($size);
    expect($written)->toEqual(
      $size + 3 * ThriftSerializationTraitTestProtocol::TAKEN_SIZE,
    );
  }

  public function testWriteFallsBackWhenDeclined(): void {
    $complex = self::complexStruct();
    $transport = new TMemoryBuffer();
    $protocol = new ThriftSerializationTraitTestProtocol($transport, false);

    $written = $complex->write($protocol);

    expect($transport->getBuffer())->toEqual(self::compact($complex));
    expect($written)->toEqual(Str\length($transport->getBuffer()));
  }

  public function testReadTakesNestedStructsWhole(): void {
    $transport = new TMemoryBuffer();
    $written = self::complexStruct()
      ->write(new ThriftSerializationTraitTestProtocol($transport, true));
    $protocol = new ThriftSerializationTraitTestProtocol($transport, true);
    $complex = ComplexStruct::withDefaultValues();

    $read = $complex->read($protocol);

    expect($read)->toEqual($written);
    expect($transport->available())->toEqual(0);
    $simples = Vec\concat(
      vec[$complex->a_simple_struct as nonnull],
      $complex->simple_struct_list,
    );
    expect($protocol->taken)->toEqual($simples);
    expect(Vec\map($simples, $simple ==> $simple->a_string))->toEqual(
      vec['taken', 'taken', 'taken'],
    );
    expect($complex->a_container_struct?->i32_list)->toBePHPEqual(
      Vector {5, 6},
    );
  }
}
