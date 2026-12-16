<?hh
// (c) Meta Platforms, Inc. and affiliates. Confidential and proprietary.

/**
 * `isSupportedMethod()` while a processor's own package and its parent's are
 * generated differently under `SKIP_PROCESS_METHODS`: one with a `process_`
 * method per function, the other with a `getSupportedMethods()` keyset that,
 * below the root, adds its parent's. Hand-written stand-ins keep each shape
 * fixed whatever the rollout has reached. Delete this with the flag.
 */
<<Oncalls('thrift_hack')>>
final class ThriftAsyncProcessorMixedRolloutTest extends WWWTest {

  public function testAFlaggedChildOfAnUnflaggedParent(): void {
    $processor = new MixedRolloutTestFlaggedChildProcessor(
      mock(nameof ExampleRootServiceAsyncIf),
    );

    expect($processor->isSupportedMethod('childMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('rootMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('getThriftServiceMetadata'))
      ->toBeTrue();
    expect($processor->isSupportedMethod('unknownMethod'))->toBeFalse();
  }

  public function testAnUnflaggedChildOfAFlaggedParent(): void {
    $processor = new MixedRolloutTestUnflaggedChildProcessor(
      mock(nameof ExampleRootServiceAsyncIf),
    );

    expect($processor->isSupportedMethod('childMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('rootMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('getThriftServiceMetadata'))
      ->toBeTrue();
    expect($processor->isSupportedMethod('unknownMethod'))->toBeFalse();
  }

  /** The flagged child's `parent::` passes the unflagged middle to the root's. */
  public function testAFlaggedChildOfAnUnflaggedParentOfAFlaggedRoot(): void {
    $processor = new MixedRolloutTestFlaggedGrandchildProcessor(
      mock(nameof ExampleRootServiceAsyncIf),
    );

    expect($processor->isSupportedMethod('grandchildMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('childMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('rootMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('getThriftServiceMetadata'))
      ->toBeTrue();
    expect($processor->isSupportedMethod('unknownMethod'))->toBeFalse();
  }

  public function testAnUnflaggedChildOfAFlaggedParentOfAnUnflaggedRoot(
  ): void {
    $processor = new MixedRolloutTestUnflaggedGrandchildProcessor(
      mock(nameof ExampleRootServiceAsyncIf),
    );

    expect($processor->isSupportedMethod('grandchildMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('childMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('rootMethod'))->toBeTrue();
    expect($processor->isSupportedMethod('getThriftServiceMetadata'))
      ->toBeTrue();
    expect($processor->isSupportedMethod('unknownMethod'))->toBeFalse();
  }
}

abstract class MixedRolloutTestUnflaggedRootProcessor
  extends ThriftAsyncProcessor {
  const type TThriftIf = ExampleRootServiceAsyncIf;
  const class<IThriftServiceStaticMetadata> SERVICE_METADATA_CLASS =
    ExampleRootServiceStaticMetadata::class;
  const string THRIFT_SVC_NAME = 'MixedRolloutTestUnflaggedRoot';

  protected async function process_rootMethod(
    int $_seqid,
    TProtocol $_input,
    TProtocol $_output,
  ): Awaitable<void> {}
}

abstract class MixedRolloutTestFlaggedChildProcessorBase
  extends MixedRolloutTestUnflaggedRootProcessor {
  <<__Override, __Memoize>>
  protected static function getSupportedMethods()[]: keyset<string> {
    return Keyset\union(keyset['childMethod'], parent::getSupportedMethods());
  }
}

final class MixedRolloutTestFlaggedChildProcessor
  extends MixedRolloutTestFlaggedChildProcessorBase {}

final class MixedRolloutTestUnflaggedGrandchildProcessor
  extends MixedRolloutTestFlaggedChildProcessorBase {
  protected async function process_grandchildMethod(
    int $_seqid,
    TProtocol $_input,
    TProtocol $_output,
  ): Awaitable<void> {}
}

abstract class MixedRolloutTestFlaggedRootProcessor
  extends ThriftAsyncProcessor {
  const type TThriftIf = ExampleRootServiceAsyncIf;
  const class<IThriftServiceStaticMetadata> SERVICE_METADATA_CLASS =
    ExampleRootServiceStaticMetadata::class;
  const string THRIFT_SVC_NAME = 'MixedRolloutTestFlaggedRoot';

  <<__Override, __Memoize>>
  protected static function getSupportedMethods()[]: keyset<string> {
    return keyset['rootMethod'];
  }
}

abstract class MixedRolloutTestUnflaggedChildProcessorBase
  extends MixedRolloutTestFlaggedRootProcessor {
  protected async function process_childMethod(
    int $_seqid,
    TProtocol $_input,
    TProtocol $_output,
  ): Awaitable<void> {}
}

final class MixedRolloutTestUnflaggedChildProcessor
  extends MixedRolloutTestUnflaggedChildProcessorBase {}

final class MixedRolloutTestFlaggedGrandchildProcessor
  extends MixedRolloutTestUnflaggedChildProcessorBase {
  <<__Override, __Memoize>>
  protected static function getSupportedMethods()[]: keyset<string> {
    return
      Keyset\union(keyset['grandchildMethod'], parent::getSupportedMethods());
  }
}
