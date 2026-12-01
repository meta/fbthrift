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

import com.facebook.nifty.core.ConnectionContext;
import com.facebook.swift.service.ThriftServerConfig;
import com.facebook.thrift.payload.Constants;
import com.facebook.thrift.protocol.ProtocolUtil;
import com.facebook.thrift.server.RpcServerHandler;
import com.facebook.thrift.util.resources.RpcResources;
import io.airlift.units.Duration;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.ssl.ClientAuth;
import io.netty.util.ReferenceCountUtil;
import io.rsocket.ConnectionSetupPayload;
import io.rsocket.Payload;
import io.rsocket.RSocket;
import io.rsocket.SocketAcceptor;
import io.rsocket.exceptions.UnsupportedSetupException;
import io.rsocket.util.ByteBufPayload;
import java.util.Map;
import org.apache.thrift.ClientMetadata;
import org.apache.thrift.RequestSetupMetadata;
import org.apache.thrift.ServerPushMetadata;
import org.apache.thrift.SetupResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

public class ThriftSocketAcceptor implements SocketAcceptor {
  private static final Logger LOGGER = LoggerFactory.getLogger(ThriftSocketAcceptor.class);
  private static final int LEGACY_ROCKET_PROTOCOL_KEY = 1;
  private static final String SETUP_SERVICE_ID_KEY = "service_id";

  private static final ThriftServerConfig DEFAULT_CONFIG =
      new ThriftServerConfig().setClientAuth(ClientAuth.OPTIONAL);

  private final RpcServerHandler serverHandler;
  private final ConnectionContext connectionContext;
  private final Duration taskExpirationTimeout;

  public ThriftSocketAcceptor(RpcServerHandler serverHandler) {
    this(serverHandler, null);
  }

  public ThriftSocketAcceptor(RpcServerHandler serverHandler, ConnectionContext connectionContext) {
    this(serverHandler, connectionContext, DEFAULT_CONFIG);
  }

  public ThriftSocketAcceptor(
      RpcServerHandler serverHandler,
      ConnectionContext connectionContext,
      ThriftServerConfig config) {
    this.serverHandler = serverHandler;
    this.connectionContext = connectionContext;
    this.taskExpirationTimeout = config.getTaskExpirationTimeout();
  }

  @Override
  public Mono<RSocket> accept(ConnectionSetupPayload setup, RSocket sendingSocket) {
    String metadataMimeType = setup.metadataMimeType();

    if (!Constants.ROCKET_METADATA_COMPACT_MIME_TYPE.equals(metadataMimeType)) {
      throw new UnsupportedSetupException("Unsupported Metadata Mime Type: " + metadataMimeType);
    }

    String setupSourceServiceId = decodeSourceServiceId(setup);

    ThriftServerRSocket rSocket =
        new ThriftServerRSocket(
            serverHandler,
            RpcResources.getByteBufAllocator(),
            connectionContext,
            taskExpirationTimeout,
            setupSourceServiceId);

    return sendSetupResponse(sendingSocket).thenReturn(rSocket);
  }

  private static String decodeSourceServiceId(ConnectionSetupPayload setup) {
    ClientMetadata clientMetadata = decodeClientMetadata(setup);

    if (clientMetadata == null) {
      return null;
    }

    Map<String, String> otherMetadata = clientMetadata.getOtherMetadata();

    if (otherMetadata == null) {
      return null;
    }

    return otherMetadata.get(SETUP_SERVICE_ID_KEY);
  }

  private static ClientMetadata decodeClientMetadata(ConnectionSetupPayload setup) {
    ByteBuf metadataBuf = setup.sliceMetadata();

    if (metadataBuf == null || !metadataBuf.isReadable()) {
      return null;
    }

    ByteBuf slice = metadataBuf.duplicate();

    if (slice.readableBytes() >= Integer.BYTES) {
      int key = slice.getInt(slice.readerIndex());

      if (key == (int) K_ROCKET_PROTOCOL_KEY || key == LEGACY_ROCKET_PROTOCOL_KEY) {
        slice.skipBytes(Integer.BYTES);
      }
    }

    if (!slice.isReadable()) {
      return null;
    }

    try {
      RequestSetupMetadata setupMetadata =
          ProtocolUtil.readCompact(RequestSetupMetadata::read0, slice);

      return setupMetadata.getClientMetadata();
    } catch (Exception e) {
      LOGGER.warn("Failed to decode Rocket RequestSetupMetadata", e);
      return null;
    }
  }

  /**
   * Sends a ServerPushMetadata with SetupResponse to the client, advertising compression support.
   * Matches C++ ThriftRocketServerHandler which sends zstdSupported=true during connection setup.
   *
   * <p>lz4Supported is unconditionally true: the Java runtime's CompressionManager always resolves
   * LZ4/LZ4_LESS/LZ4_MORE to Lz4Compressor, so support is not build-dependent as it is in C++.
   * Legacy Swift/Nifty servers never reach this acceptor and so correctly advertise nothing.
   */
  private static Mono<Void> sendSetupResponse(RSocket sendingSocket) {
    SetupResponse setupResponse =
        new SetupResponse.Builder().setZstdSupported(true).setLz4Supported(true).build();
    ServerPushMetadata serverPushMetadata = ServerPushMetadata.fromSetupResponse(setupResponse);
    ByteBuf metadata = null;
    Payload payload = null;

    try {
      metadata = RpcResources.getByteBufAllocator().buffer();
      ProtocolUtil.writeCompact(serverPushMetadata::write0, metadata);

      payload = ByteBufPayload.create(Unpooled.EMPTY_BUFFER, metadata);
      metadata = null;

      return sendingSocket.metadataPush(payload);
    } catch (Throwable t) {
      if (payload != null) {
        ReferenceCountUtil.safeRelease(payload);
      } else {
        ReferenceCountUtil.safeRelease(metadata);
      }

      return Mono.error(t);
    }
  }
}
