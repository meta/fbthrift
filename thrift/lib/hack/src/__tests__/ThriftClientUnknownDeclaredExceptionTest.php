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
 */

// A server whose IDL declares an exception this client's IDL does not know
// sends the exception as a result field the client skips, plus its name and
// message in the `uex`/`uexw` reply headers.
<<Oncalls('thrift_hack')>>
final class ThriftClientUnknownDeclaredExceptionTest extends WWWTest {

  const string KNOB = 'www/thrift:client_error_on_unknown_declared_exception';
  const string REMOTE_NAME = 'example_AddedException';
  const string REMOTE_WHAT = 'thrown by the new server';

  <<__Override>>
  public async function beforeEach(): Awaitable<void> {
    await parent::beforeEach();
    self::setKnob(true);
  }

  private static function setKnob(bool $value): void {
    MockJustKnobs::setBool(self::KNOB, $value);
  }

  public static function unknownExceptionHeaders(): dict<string, shape(
    'headers' => dict<string, string>,
    'suffix' => string,
  )> {
    $name_and_what = ' '.self::REMOTE_NAME.': '.self::REMOTE_WHAT;
    return dict[
      'direct' => shape(
        'headers' =>
          dict['uex' => self::REMOTE_NAME, 'uexw' => self::REMOTE_WHAT],
        'suffix' => $name_and_what,
      ),
      'proxied' => shape(
        'headers' =>
          dict['puex' => self::REMOTE_NAME, 'puexw' => self::REMOTE_WHAT],
        'suffix' => $name_and_what,
      ),
      'name only' => shape(
        'headers' => dict['uex' => self::REMOTE_NAME],
        'suffix' => ' '.self::REMOTE_NAME,
      ),
      'message only' => shape(
        'headers' => dict['uexw' => self::REMOTE_WHAT],
        'suffix' => ': '.self::REMOTE_WHAT,
      ),
    ];
  }

  private static function serializeReply(
    string $name,
    IThriftStruct $result,
  ): string {
    $buffer = new TMemoryBuffer();
    (new TCompactProtocolAccelerated($buffer))
      ->writeRPCMessage($name, TMessageType::REPLY, $result, 0);
    return $buffer->getBuffer();
  }

  // `doNothing` declares no exception, so a reply carrying `sendRequest`'s
  // exception field is exactly what an older void client gets from a newer
  // server: a result field it cannot decode.
  private static function voidReplyWithUnknownException(): string {
    return self::serializeReply(
      'doNothing',
      ExampleRootService_sendRequest_result::fromShape(shape(
        'ex' => example_WhisperException::fromShape(
          shape('message' => self::REMOTE_WHAT),
        ),
      )),
    );
  }

  private static function emptyValueReply(): string {
    return self::serializeReply(
      'sendRequest',
      ExampleRootService_sendRequest_result::withDefaultValues(),
    );
  }

  private static function channelClient(
    string $reply,
    dict<string, string> $read_headers,
  ): ExampleRootServiceAsyncClient {
    $channel = strict_mock(IThriftMigrationAsyncChannel::class)
      ->mockImplementation(
        'genSendRequestResponse',
        async (RpcOptions $_options, string $_message) ==>
          tuple($reply, $read_headers),
      );
    return new ExampleRootServiceAsyncClient(
      new TCompactProtocolAccelerated(new TMemoryBuffer()),
      new TCompactProtocolAccelerated(new TMemoryBuffer()),
      $channel,
    );
  }

  private static async function genCaught(
    (function(): Awaitable<mixed>) $call,
  ): Awaitable<?Exception> {
    try {
      await $call();
    } catch (Exception $ex) {
      Ope::markClownyControlFlowException(
        $ex,
        'because the test asserts on the exception the client throws',
      );
      return $ex;
    }
    return null;
  }

  private static function expectMissingResult(
    ?Exception $caught,
    string $message,
  ): void {
    expect($caught)->toBeInstanceOf(TApplicationException::class);
    expect($caught?->getCode())->toEqual(TApplicationException::MISSING_RESULT);
    expect($caught?->getMessage())->toEqual($message);
  }

  <<DataProvider('unknownExceptionHeaders')>>
  public async function testVoidMethodReportsUnknownDeclaredException(
    dict<string, string> $headers,
    string $suffix,
  ): Awaitable<void> {
    $client =
      self::channelClient(self::voidReplyWithUnknownException(), $headers);

    $caught = await self::genCaught(async () ==> await $client->doNothing());

    self::expectMissingResult(
      $caught,
      'doNothing failed: unknown declared exception'.$suffix,
    );
  }

  <<DataProvider('unknownExceptionHeaders')>>
  public async function testValueMethodReportsUnknownDeclaredException(
    dict<string, string> $headers,
    string $suffix,
  ): Awaitable<void> {
    $client = self::channelClient(self::emptyValueReply(), $headers);

    $caught = await self::genCaught(
      async () ==> await $client->sendRequest(
        example_RequestStruct::fromShape(shape('text' => 'request')),
      ),
    );

    self::expectMissingResult(
      $caught,
      'sendRequest failed: unknown declared exception'.$suffix,
    );
  }

  public async function testUnknownDeclaredExceptionReachesErrorHooks(
  ): Awaitable<void> {
    $errors = Vector<mixed> {};
    $events = strict_mock(TClientEventHandler::class)
      ->mockImplementation('preSend', ($_name, $_args, $_id, $_service) ==> {})
      ->mockImplementation('postSend', ($_name, $_args, $_id) ==> {})
      ->mockImplementation('preRecv', ($_name, $_id) ==> {})
      ->mockImplementation('recvError', ($_name, $_id, $ex) ==> {
        $errors[] = $ex;
      });
    $async = strict_mock(TClientAsyncHandler::class)
      ->mockImplementation('genBefore', async (
        $_service,
        $_name,
        $_args,
      ) ==> {})
      ->mockImplementation('genOnError', async ($_name, $ex) ==> {
        $errors[] = $ex;
      });
    $client = self::channelClient(
      self::voidReplyWithUnknownException(),
      dict['uex' => self::REMOTE_NAME, 'uexw' => self::REMOTE_WHAT],
    );
    $client->setEventHandler($events)->setAsyncHandler($async);

    $caught = await self::genCaught(async () ==> await $client->doNothing());

    expect($caught)->toBeInstanceOf(TApplicationException::class);
    expect($errors->toVArray())->toEqual(vec[$caught, $caught]);
  }

  public async function testHeaderTransportReplyReportsUnknownDeclaredException(
  ): Awaitable<void> {
    $wire = new TMemoryBuffer();
    $server_transport = new THeaderTransport($wire);
    $server_transport->setProtocolID(THeaderTransport::TCOMPACT_PROTOCOL);
    $server_transport->setWriteHeader('uex', self::REMOTE_NAME);
    $server_transport->setWriteHeader('uexw', self::REMOTE_WHAT);
    (new TCompactProtocolAccelerated($server_transport))->writeRPCMessage(
      'doNothing',
      TMessageType::REPLY,
      ExampleRootService_sendRequest_result::fromShape(shape(
        'ex' => example_WhisperException::fromShape(
          shape('message' => self::REMOTE_WHAT),
        ),
      )),
      0,
    );
    $client = new ExampleRootServiceAsyncClient(
      new TCompactProtocolAccelerated(
        new THeaderTransport(new TMemoryBuffer($wire->getBuffer())),
      ),
      new TCompactProtocolAccelerated(new TMemoryBuffer()),
    );

    $caught = await self::genCaught(async () ==> await $client->doNothing());

    self::expectMissingResult(
      $caught,
      'doNothing failed: unknown declared exception '.
      self::REMOTE_NAME.
      ': '.
      self::REMOTE_WHAT,
    );
  }

  public async function testKnownDeclaredExceptionIsUnchanged(
  ): Awaitable<void> {
    $client = self::channelClient(
      self::serializeReply(
        'sendRequest',
        ExampleRootService_sendRequest_result::fromShape(shape(
          'ex' =>
            example_WhisperException::fromShape(shape('message' => 'known')),
        )),
      ),
      dict['uex' => 'example_WhisperException', 'uexw' => 'known'],
    );

    $caught = await self::genCaught(
      async () ==> await $client->sendRequest(
        example_RequestStruct::fromShape(shape('text' => 'request')),
      ),
    );

    expect($caught)->toBeInstanceOf(example_WhisperException::class);
    expect(($caught as example_WhisperException)->message)->toEqual('known');
  }

  public async function testSuccessfulRepliesAreUnchanged(): Awaitable<void> {
    $response = example_ResponseStruct::fromShape(shape('text' => 'ok'));
    $value_client = self::channelClient(
      self::serializeReply(
        'sendRequest',
        ExampleRootService_sendRequest_result::fromShape(
          shape('success' => $response),
        ),
      ),
      dict[],
    );
    $void_client = self::channelClient(
      self::serializeReply(
        'doNothing',
        ExampleRootService_doNothing_result::withDefaultValues(),
      ),
      dict[],
    );

    $returned = await $value_client->sendRequest(
      example_RequestStruct::fromShape(shape('text' => 'request')),
    );
    $caught =
      await self::genCaught(async () ==> await $void_client->doNothing());

    expect($returned->text)->toEqual('ok');
    expect($caught)->toBeNull();
  }

  public async function testValueMethodWithoutHeadersReportsUnknownResult(
  ): Awaitable<void> {
    $client = self::channelClient(self::emptyValueReply(), dict[]);

    $caught = await self::genCaught(
      async () ==> await $client->sendRequest(
        example_RequestStruct::fromShape(shape('text' => 'request')),
      ),
    );

    self::expectMissingResult($caught, 'sendRequest failed: unknown result');
  }

  public async function testKnobOffKeepsPreviousBehavior(): Awaitable<void> {
    self::setKnob(false);
    $headers = dict['uex' => self::REMOTE_NAME, 'uexw' => self::REMOTE_WHAT];
    $void_client =
      self::channelClient(self::voidReplyWithUnknownException(), $headers);
    $value_client = self::channelClient(self::emptyValueReply(), $headers);

    $void_caught =
      await self::genCaught(async () ==> await $void_client->doNothing());
    $value_caught = await self::genCaught(
      async () ==> await $value_client->sendRequest(
        example_RequestStruct::fromShape(shape('text' => 'request')),
      ),
    );

    expect($void_caught)->toBeNull();
    self::expectMissingResult(
      $value_caught,
      'sendRequest failed: unknown result',
    );
  }
}
