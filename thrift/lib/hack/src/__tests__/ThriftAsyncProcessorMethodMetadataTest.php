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
 */

/**
 * Tests for ThriftAsyncProcessor::getMethodMetadata() with service inheritance,
 * and for the `getThriftServiceMetadata` reply over the accelerated protocols.
 *
 * Inheritance: ExampleChildService -> ExampleMiddleService -> ExampleService
 * Methods: sendChildRequest, sendMiddleRequest, sendRequest (respectively)
 *
 * Uses JKBoolDataProvider to run all tests with both old (process_) and new
 * (getMethodMetadata) code paths.
 */

<<
  Oncalls('thrift'),
  JKBoolDataProvider('thrift/hack:thrift_use_method_metadata_processor'),
>>
final class ThriftAsyncProcessorMethodMetadataTest extends WWWTest {

  public async function testExampleServiceOwnMethod(): Awaitable<void> {

    $handler = mock(nameof ExampleRootServiceAsyncIf);
    $processor = new TestableExampleServiceAsyncProcessor($handler);

    $metadata = $processor->testGetMethodMetadata('sendRequest');

    $metadata = expect($metadata)->toNotBeNull();
    expect($metadata)->toBeInstanceOf(
      nameof ThriftServiceRequestResponseMethod,
    );
    $typed = $metadata as ThriftServiceRequestResponseMethod<_, _, _, _>;
    expect($typed->getArgsClass())->toEqual(
      ExampleRootService_sendRequest_args::class,
    );
  }

  public async function testExampleMiddleServiceOwnMethod(): Awaitable<void> {
    $handler = mock(nameof ExampleMiddleServiceAsyncIf);
    $processor = new TestableExampleMiddleServiceAsyncProcessor($handler);

    $metadata = $processor->testGetMethodMetadata('sendMiddleRequest');

    $metadata = expect($metadata)->toNotBeNull();
    expect($metadata)->toBeInstanceOf(
      nameof ThriftServiceRequestResponseMethod,
    );
    $typed = $metadata as ThriftServiceRequestResponseMethod<_, _, _, _>;
    expect($typed->getArgsClass())->toEqual(
      ExampleMiddleService_sendMiddleRequest_args::class,
    );
  }

  public async function testExampleMiddleServiceInheritedMethod(
  ): Awaitable<void> {
    $handler = mock(nameof ExampleMiddleServiceAsyncIf);
    $processor = new TestableExampleMiddleServiceAsyncProcessor($handler);

    // sendRequest is inherited from ExampleService via parent::getMethodMetadata()
    $metadata = $processor->testGetMethodMetadata('sendRequest');

    $metadata = expect($metadata)->toNotBeNull();
    expect($metadata)->toBeInstanceOf(
      nameof ThriftServiceRequestResponseMethod,
    );
    $typed = $metadata as ThriftServiceRequestResponseMethod<_, _, _, _>;
    expect($typed->getArgsClass())->toEqual(
      ExampleRootService_sendRequest_args::class,
    );
  }

  public async function testExampleChildServiceOwnMethod(): Awaitable<void> {
    $handler = mock(nameof ExampleChildServiceAsyncIf);
    $processor = new TestableExampleChildServiceAsyncProcessor($handler);

    $metadata = $processor->testGetMethodMetadata('sendChildRequest');

    $metadata = expect($metadata)->toNotBeNull();
    expect($metadata)->toBeInstanceOf(
      nameof ThriftServiceRequestResponseMethod,
    );
    $typed = $metadata as ThriftServiceRequestResponseMethod<_, _, _, _>;
    expect($typed->getArgsClass())->toEqual(
      ExampleChildService_sendChildRequest_args::class,
    );
  }

  public async function testExampleChildServiceParentMethod(): Awaitable<void> {
    $handler = mock(nameof ExampleChildServiceAsyncIf);
    $processor = new TestableExampleChildServiceAsyncProcessor($handler);

    // sendMiddleRequest is inherited from ExampleMiddleService
    $metadata = $processor->testGetMethodMetadata('sendMiddleRequest');

    $metadata = expect($metadata)->toNotBeNull();
    expect($metadata)->toBeInstanceOf(
      nameof ThriftServiceRequestResponseMethod,
    );
    $typed = $metadata as ThriftServiceRequestResponseMethod<_, _, _, _>;
    expect($typed->getArgsClass())->toEqual(
      ExampleMiddleService_sendMiddleRequest_args::class,
    );
  }

  /**
   * KEY TEST: Verifies t_hack_generator.cc:5836-5849 delegation chain.
   *
   * ExampleChildService::getMethodMetadata('sendRequest')
   *   -> parent::getMethodMetadata (ExampleMiddleService)
   *     -> parent::getMethodMetadata (ExampleService)
   *       -> returns metadata
   */
  public async function testExampleChildServiceGrandparentMethod(
  ): Awaitable<void> {
    $handler = mock(nameof ExampleChildServiceAsyncIf);
    $processor = new TestableExampleChildServiceAsyncProcessor($handler);

    // sendRequest is inherited from ExampleService (grandparent)
    $metadata = $processor->testGetMethodMetadata('sendRequest');

    $metadata = expect($metadata)->toNotBeNull();
    expect($metadata)->toBeInstanceOf(
      nameof ThriftServiceRequestResponseMethod,
    );
    $typed = $metadata as ThriftServiceRequestResponseMethod<_, _, _, _>;
    expect($typed->getArgsClass())->toEqual(
      ExampleRootService_sendRequest_args::class,
    );
  }

  public async function testUnknownMethodReturnsNull(): Awaitable<void> {
    $handler = mock(nameof ExampleChildServiceAsyncIf);
    $processor = new TestableExampleChildServiceAsyncProcessor($handler);

    $metadata = $processor->testGetMethodMetadata('unknownMethod');

    expect($metadata)->toBeNull();
  }

  public async function testIsSupportedMethodNamesTheServedMethods(
  ): Awaitable<void> {
    $processor = new ExampleChildServiceAsyncProcessor(
      mock(nameof ExampleChildServiceAsyncIf),
    );

    expect($processor->isSupportedMethod('sendChildRequest'))->toBeTrue();
    expect($processor->isSupportedMethod('sendMiddleRequest'))->toBeTrue();
    expect($processor->isSupportedMethod('sendRequest'))->toBeTrue();
    // Served by `processAsync()` itself, not by `getMethodMetadata()`.
    expect($processor->isSupportedMethod('getThriftServiceMetadata'))
      ->toBeTrue();
    expect($processor->isSupportedMethod('unknownMethod'))->toBeFalse();
    expect($processor->isSupportedMethod('process_sendRequest'))->toBeFalse();
  }

  public async function testIsSupportedMethodBuildsNoMetadata(
  ): Awaitable<void> {
    $processor = new MetadataCountingExampleChildServiceAsyncProcessor(
      mock(nameof ExampleChildServiceAsyncIf),
    );
    MetadataCountingExampleChildServiceAsyncProcessor::$lookups = 0;

    foreach (
      vec[
        'sendChildRequest',
        'sendRequest',
        'getThriftServiceMetadata',
        'unknownMethod',
      ] as $fname
    ) {
      $processor->isSupportedMethod($fname);
    }
    expect(MetadataCountingExampleChildServiceAsyncProcessor::$lookups)
      ->toEqual(0);

    $processor->testGetMethodMetadata('sendRequest');
    expect(MetadataCountingExampleChildServiceAsyncProcessor::$lookups)
      ->toEqual(1);
  }

  public async function testGetThriftServiceMetadataOverBinaryAccelerated(
  ): Awaitable<void> {
    await $this->genExpectServiceMetadataReply(
      new TBinaryProtocolAccelerated(new TMemoryBuffer()),
      new TBinaryProtocolAccelerated(new TMemoryBuffer()),
    );
  }

  public async function testGetThriftServiceMetadataOverCompactAccelerated(
  ): Awaitable<void> {
    await $this->genExpectServiceMetadataReply(
      new TCompactProtocolAccelerated(new TMemoryBuffer()),
      new TCompactProtocolAccelerated(new TMemoryBuffer()),
    );
  }

  private async function genExpectServiceMetadataReply(
    TProtocol $input,
    TProtocol $output,
  ): Awaitable<void> {
    $processor = new ExampleChildServiceAsyncProcessor(
      mock(nameof ExampleChildServiceAsyncIf),
    );
    $input->writeRPCMessage(
      'getThriftServiceMetadata',
      TMessageType::CALL,
      ThriftMetadataService_getThriftServiceMetadata_args::withDefaultValues(),
      7,
    );

    await $processor->processAsync($input, $output);

    $name = '';
    $type = 0;
    $seqid = 0;
    $output->readMessageBegin(inout $name, inout $type, inout $seqid);
    expect($name)->toEqual('getThriftServiceMetadata');
    expect($type)->toEqual(TMessageType::REPLY);
    expect($seqid)->toEqual(7);
    $result = $output->readRPCStruct(
      ThriftMetadataService_getThriftServiceMetadata_result::class,
    );
    expect($result->success?->context?->service_info?->name)->toEqual(
      'ExampleThriftService.ExampleChildService',
    );
  }
}

final class TestableExampleServiceAsyncProcessor
  extends ExampleRootServiceAsyncProcessor {

  public function __construct(ExampleRootServiceAsyncIf $handler) {
    parent::__construct($handler);
  }

  public function testGetMethodMetadata(
    string $fname,
  ): ?IThriftServiceMethodMetadata<ExampleRootServiceAsyncIf> {
    return static::getMethodMetadata($fname);
  }
}

final class TestableExampleMiddleServiceAsyncProcessor
  extends ExampleMiddleServiceAsyncProcessor {

  public function __construct(ExampleMiddleServiceAsyncIf $handler) {
    parent::__construct($handler);
  }

  public function testGetMethodMetadata(
    string $fname,
  ): ?IThriftServiceMethodMetadata<ExampleMiddleServiceAsyncIf> {
    return static::getMethodMetadata($fname);
  }
}

final class TestableExampleChildServiceAsyncProcessor
  extends ExampleChildServiceAsyncProcessor {

  public function __construct(ExampleChildServiceAsyncIf $handler) {
    parent::__construct($handler);
  }

  public function testGetMethodMetadata(
    string $fname,
  ): ?IThriftServiceMethodMetadata<ExampleChildServiceAsyncIf> {
    return static::getMethodMetadata($fname);
  }
}

final class MetadataCountingExampleChildServiceAsyncProcessor
  extends ExampleChildServiceAsyncProcessor {

  public static int $lookups = 0;

  public function __construct(ExampleChildServiceAsyncIf $handler) {
    parent::__construct($handler);
  }

  <<__Override>>
  protected static function getMethodMetadata(
    string $fname,
  ): ?IThriftServiceMethodMetadata<ExampleChildServiceAsyncIf> {
    self::$lookups++;
    return parent::getMethodMetadata($fname);
  }

  public function testGetMethodMetadata(
    string $fname,
  ): ?IThriftServiceMethodMetadata<ExampleChildServiceAsyncIf> {
    return static::getMethodMetadata($fname);
  }
}
