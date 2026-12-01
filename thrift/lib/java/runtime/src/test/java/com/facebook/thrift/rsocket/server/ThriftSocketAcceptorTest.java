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

package com.facebook.thrift.rsocket.server;

import static org.apache.thrift.Constants.K_ROCKET_PROTOCOL_KEY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.facebook.nifty.core.RequestContext;
import com.facebook.thrift.payload.Constants;
import com.facebook.thrift.payload.ServerRequestPayload;
import com.facebook.thrift.payload.ServerResponsePayload;
import com.facebook.thrift.protocol.ProtocolUtil;
import com.facebook.thrift.rsocket.util.PayloadUtil;
import com.facebook.thrift.server.RpcServerHandler;
import com.facebook.thrift.util.Writers;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.rsocket.ConnectionSetupPayload;
import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.exceptions.UnsupportedSetupException;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.thrift.ClientMetadata;
import org.apache.thrift.ProtocolId;
import org.apache.thrift.RequestRpcMetadata;
import org.apache.thrift.RequestSetupMetadata;
import org.apache.thrift.ResponseRpcMetadata;
import org.apache.thrift.RpcKind;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

public class ThriftSocketAcceptorTest {
  private static final String SETUP_SERVICE_ID_KEY = "service_id";
  private static final int LEGACY_ROCKET_PROTOCOL_KEY = 1;

  private static RSocket mockSendingSocket() {
    RSocket sendingSocket = mock(RSocket.class);
    when(sendingSocket.metadataPush(any(Payload.class)))
        .thenAnswer(
            inv -> {
              Payload payload = inv.getArgument(0);
              payload.release();
              return Mono.empty();
            });

    return sendingSocket;
  }

  private static ConnectionSetupPayload mockSetup(ByteBuf metadata) {
    ConnectionSetupPayload setup = mock(ConnectionSetupPayload.class);
    when(setup.metadataMimeType()).thenReturn(Constants.ROCKET_METADATA_COMPACT_MIME_TYPE);
    when(setup.sliceMetadata()).thenReturn(metadata);

    return setup;
  }

  private static ByteBuf encodeSetupMetadata(Integer protocolKey, RequestSetupMetadata meta) {
    ByteBuf buf = Unpooled.buffer();

    if (protocolKey != null) {
      buf.writeInt(protocolKey);
    }

    ProtocolUtil.writeCompact(meta::write0, buf);
    return buf;
  }

  private static Payload createRequestPayload(Map<String, String> otherMetadata) {
    RequestRpcMetadata.Builder builder =
        new RequestRpcMetadata.Builder()
            .setName("ping")
            .setProtocol(ProtocolId.COMPACT)
            .setKind(RpcKind.SINGLE_REQUEST_SINGLE_RESPONSE);

    if (otherMetadata != null) {
      builder.setOtherMetadata(otherMetadata);
    }

    ByteBuf metadataBuf = Unpooled.buffer();
    ProtocolUtil.writeCompact(builder.build()::write0, metadataBuf);

    return PayloadUtil.createPayload(Unpooled.EMPTY_BUFFER, metadataBuf);
  }

  private static Optional<String> acceptAndCaptureSourceServiceId(
      ByteBuf encodedSetup, Map<String, String> requestHeaders) {
    AtomicReference<RequestContext> captured = new AtomicReference<>();
    RpcServerHandler handler =
        new RpcServerHandler() {
          @Override
          public Mono<ServerResponsePayload> singleRequestSingleResponse(
              ServerRequestPayload payload) {
            captured.set(payload.getRequestContext());
            return Mono.just(
                ServerResponsePayload.create(
                    Writers.emptyStruct(), new ResponseRpcMetadata.Builder().build(), null, false));
          }
        };
    ThriftSocketAcceptor acceptor = new ThriftSocketAcceptor(handler);

    RSocket rSocket = acceptor.accept(mockSetup(encodedSetup), mockSendingSocket()).block();
    Payload response = rSocket.requestResponse(createRequestPayload(requestHeaders)).block();
    response.release();

    return captured.get().getSourceServiceId();
  }

  @Test
  public void testAcceptPropagatesSourceServiceIdWithProtocolKey() {
    ClientMetadata clientMetadata =
        new ClientMetadata.Builder()
            .setAgent("cpp2-client")
            .setHostname("host1.facebook.com")
            .setOtherMetadata(Collections.singletonMap(SETUP_SERVICE_ID_KEY, "mldp/dpp_worker"))
            .build();
    RequestSetupMetadata setupMetadata =
        new RequestSetupMetadata.Builder()
            .setMinVersion(8)
            .setMaxVersion(8)
            .setClientMetadata(clientMetadata)
            .build();
    ByteBuf encoded = encodeSetupMetadata((int) K_ROCKET_PROTOCOL_KEY, setupMetadata);

    try {
      Optional<String> sourceServiceId = acceptAndCaptureSourceServiceId(encoded, null);

      assertEquals(Optional.of("mldp/dpp_worker"), sourceServiceId);
      assertEquals(1, encoded.refCnt());
      assertEquals(0, encoded.readerIndex());
    } finally {
      encoded.release();
    }
  }

  @Test
  public void testAcceptPropagatesSourceServiceIdWithLegacyProtocolKey() {
    ClientMetadata clientMetadata =
        new ClientMetadata.Builder()
            .setOtherMetadata(Collections.singletonMap(SETUP_SERVICE_ID_KEY, "legacy/service"))
            .build();
    RequestSetupMetadata setupMetadata =
        new RequestSetupMetadata.Builder().setClientMetadata(clientMetadata).build();
    ByteBuf encoded = encodeSetupMetadata(LEGACY_ROCKET_PROTOCOL_KEY, setupMetadata);

    try {
      Optional<String> sourceServiceId = acceptAndCaptureSourceServiceId(encoded, null);

      assertEquals(Optional.of("legacy/service"), sourceServiceId);
    } finally {
      encoded.release();
    }
  }

  @Test
  public void testAcceptPropagatesSourceServiceIdWithoutProtocolKey() {
    ClientMetadata clientMetadata =
        new ClientMetadata.Builder()
            .setOtherMetadata(Collections.singletonMap(SETUP_SERVICE_ID_KEY, "presto/worker"))
            .build();
    RequestSetupMetadata setupMetadata =
        new RequestSetupMetadata.Builder().setClientMetadata(clientMetadata).build();
    ByteBuf encoded = encodeSetupMetadata(null, setupMetadata);

    try {
      Optional<String> sourceServiceId = acceptAndCaptureSourceServiceId(encoded, null);

      assertEquals(Optional.of("presto/worker"), sourceServiceId);
    } finally {
      encoded.release();
    }
  }

  @Test
  public void testPerRequestSourceServiceIdOverridesSetupServiceId() {
    ClientMetadata clientMetadata =
        new ClientMetadata.Builder()
            .setOtherMetadata(Collections.singletonMap(SETUP_SERVICE_ID_KEY, "srproxy/service"))
            .build();
    RequestSetupMetadata setupMetadata =
        new RequestSetupMetadata.Builder().setClientMetadata(clientMetadata).build();
    ByteBuf encoded = encodeSetupMetadata((int) K_ROCKET_PROTOCOL_KEY, setupMetadata);
    Map<String, String> requestHeaders =
        Collections.singletonMap(RequestContext.SRC_SERVICE_ID_HEADER_KEY, "origin/caller");

    try {
      Optional<String> sourceServiceId = acceptAndCaptureSourceServiceId(encoded, requestHeaders);

      assertEquals(Optional.of("origin/caller"), sourceServiceId);
    } finally {
      encoded.release();
    }
  }

  @Test
  public void testAcceptHandlesEmptyAndKeyOnlySetupMetadata() {
    ByteBuf keyOnly = Unpooled.buffer(4).writeInt((int) K_ROCKET_PROTOCOL_KEY);
    RequestSetupMetadata noClientMeta = new RequestSetupMetadata.Builder().setMinVersion(8).build();
    ByteBuf encodedNoClientMeta = encodeSetupMetadata((int) K_ROCKET_PROTOCOL_KEY, noClientMeta);

    try {
      Optional<String> emptyResult = acceptAndCaptureSourceServiceId(Unpooled.EMPTY_BUFFER, null);
      Optional<String> keyOnlyResult = acceptAndCaptureSourceServiceId(keyOnly, null);
      Optional<String> noClientMetaResult =
          acceptAndCaptureSourceServiceId(encodedNoClientMeta, null);

      assertEquals(Optional.empty(), emptyResult);
      assertEquals(Optional.empty(), keyOnlyResult);
      assertEquals(Optional.empty(), noClientMetaResult);
    } finally {
      keyOnly.release();
      encodedNoClientMeta.release();
    }
  }

  @Test
  public void testAcceptHandlesMalformedSetupMetadata() {
    ByteBuf malformed = Unpooled.wrappedBuffer(new byte[] {(byte) 0xff, (byte) 0xff});

    try {
      Optional<String> malformedResult = acceptAndCaptureSourceServiceId(malformed, null);

      assertEquals(Optional.empty(), malformedResult);
    } finally {
      malformed.release();
    }
  }

  @Test
  public void testAcceptRejectsNullMetadataMimeType() {
    ConnectionSetupPayload setup = mock(ConnectionSetupPayload.class);
    when(setup.metadataMimeType()).thenReturn(null);
    ThriftSocketAcceptor acceptor = new ThriftSocketAcceptor(mock(RpcServerHandler.class));

    assertThrows(
        UnsupportedSetupException.class, () -> acceptor.accept(setup, mockSendingSocket()));
  }

  @Test
  public void testAcceptReleasesSetupPayloadOnMetadataPushOom() {
    AtomicReference<Payload> sent = new AtomicReference<>();
    RSocket sendingSocket = mock(RSocket.class);

    when(sendingSocket.metadataPush(any(Payload.class)))
        .thenAnswer(
            inv -> {
              sent.set(inv.getArgument(0));
              throw new OutOfMemoryError("metadata push full");
            });

    ConnectionSetupPayload setup = mockSetup(Unpooled.EMPTY_BUFFER);
    ThriftSocketAcceptor acceptor = new ThriftSocketAcceptor(mock(RpcServerHandler.class));

    assertThrows(OutOfMemoryError.class, () -> acceptor.accept(setup, sendingSocket).block());

    assertEquals(0, sent.get().refCnt());
  }
}
