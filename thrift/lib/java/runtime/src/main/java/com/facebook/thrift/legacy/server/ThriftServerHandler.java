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

package com.facebook.thrift.legacy.server;

import static com.facebook.thrift.util.RpcServerUtils.getThriftSslSession;
import static com.facebook.thrift.util.ThriftProtocolConstants.FRAME_NO_REPLY_SEQ_ID;
import static com.google.common.base.Strings.nullToEmpty;
import static java.util.Objects.requireNonNull;
import static java.util.regex.Pattern.CASE_INSENSITIVE;

import com.facebook.nifty.core.NiftyConnectionContext;
import com.facebook.nifty.core.RequestContext;
import com.facebook.nifty.core.RequestContextScope;
import com.facebook.thrift.legacy.codec.FrameInfo;
import com.facebook.thrift.legacy.codec.LegacyTransportType;
import com.facebook.thrift.legacy.codec.ThriftFrame;
import com.facebook.thrift.legacy.exceptions.FrameTooLargeException;
import com.facebook.thrift.loadbalancing.LoadHeaderRpcServerHandler;
import com.facebook.thrift.payload.RequestData;
import com.facebook.thrift.payload.ServerRequestPayload;
import com.facebook.thrift.payload.ServerResponsePayload;
import com.facebook.thrift.protocol.TProtocolType;
import com.facebook.thrift.server.OverloadedException;
import com.facebook.thrift.server.RpcServerHandler;
import com.facebook.thrift.util.HeaderOverloadError;
import com.facebook.thrift.util.HeaderRequestContext;
import com.facebook.thrift.util.MonoTimeoutTransformer;
import com.facebook.thrift.util.NettyUtil;
import com.facebook.thrift.util.ResponseBuffers;
import com.facebook.thrift.util.resources.RpcResources;
import io.airlift.units.Duration;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.ssl.SslHandler;
import io.netty.util.ReferenceCountUtil;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.thrift.RequestRpcMetadata;
import org.apache.thrift.RpcKind;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.protocol.TMessage;
import org.apache.thrift.protocol.TMessageType;
import org.apache.thrift.protocol.TProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;

public class ThriftServerHandler extends ChannelDuplexHandler {
  private static final Logger log = LoggerFactory.getLogger(ThriftServerHandler.class);

  private static final Pattern CONNECTION_CLOSED_MESSAGE =
      Pattern.compile(
          "^.*(?:connection.*(?:reset|closed|abort|broken)|broken.*pipe).*$", CASE_INSENSITIVE);

  private final RpcServerHandler rpcServerHandler;
  private final Duration requestTimeout;

  ThriftServerHandler(RpcServerHandler rpcServerHandler, Duration requestTimeout) {
    this.rpcServerHandler = requireNonNull(rpcServerHandler, "rpcServerHandler is null");
    this.requestTimeout = requireNonNull(requestTimeout, "requestTimeout is null");
  }

  @Override
  public void channelRead(ChannelHandlerContext context, Object message) {
    if (message instanceof ThriftFrame) {
      messageReceived(context, (ThriftFrame) message);
      return;
    }
    context.fireChannelRead(message);
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
    // if possible, try to reply with an exception in case of a too large request
    if (cause instanceof FrameTooLargeException) {
      FrameTooLargeException e = (FrameTooLargeException) cause;
      // frame info may be missing in case of a large, but invalid request
      if (e.getFrameInfo().isPresent()) {
        FrameInfo frameInfo = e.getFrameInfo().get();
        try {
          context.writeAndFlush(
              encodeApplicationException(
                  context,
                  frameInfo.getMethodName(),
                  frameInfo.getTransport(),
                  frameInfo.getProtocol(),
                  frameInfo.getSequenceId(),
                  frameInfo.isSupportOutOfOrderResponse(),
                  new TApplicationException(TApplicationException.PROTOCOL_ERROR, e.getMessage()),
                  Collections.emptyMap()));
        } catch (Throwable t) {
          context.close();
          log.error("Failed to write frame info", t);
        }
        return;
      }
    }

    context.close();

    // Don't log connection closed exceptions
    if (!isConnectionClosed(cause)) {
      log.error("exception caught", cause);
    }
  }

  private void messageReceived(ChannelHandlerContext context, ThriftFrame frame) {
    HeaderRequestContext headerRequestContext =
        new HeaderRequestContext(frame.getHeaders(), getConnectionContext(context));
    RequestContextScope.run(
        headerRequestContext, () -> dispatch(context, frame, headerRequestContext));
  }

  /**
   * Decodes the frame, assembles the response pipeline and subscribes to it, all under the binding
   * its caller opened. The method body runs synchronously on the event loop thread that read the
   * frame. Completion callbacks on the pipeline, such as its {@code doFinally}, run on whichever
   * thread terminates it, so they must not assume event loop affinity or touch the binding; the
   * pipeline carries the context through the Reactor {@code Context} the generated dispatcher
   * writes.
   */
  private void dispatch(
      ChannelHandlerContext context, ThriftFrame frame, HeaderRequestContext headerRequestContext) {
    ServerRequestPayload serverRequestPayload = null;
    RequestRpcMetadata metadata;
    Mono<Void> response;
    try {
      serverRequestPayload = decodeMessage(frame, headerRequestContext);
      metadata = serverRequestPayload.getRequestRpcMetadata();
      if (metadata.getKind() == RpcKind.SINGLE_REQUEST_NO_RESPONSE) {
        response =
            handleRequestNoResponse(
                context,
                frame,
                serverRequestPayload,
                metadata,
                headerRequestContext.getResponseHeaders());
      } else {
        response =
            handleRequestResponse(
                context,
                frame,
                serverRequestPayload,
                metadata,
                headerRequestContext.getResponseHeaders());
      }

      final ServerRequestPayload payload = serverRequestPayload;
      response
          .onErrorResume(
              throwable ->
                  handleException(
                      context,
                      throwable,
                      metadata,
                      frame,
                      headerRequestContext.getResponseHeaders()))
          .onErrorResume(
              throwable -> {
                log.error("Exception processing request", throwable);
                context.disconnect();
                return Mono.empty();
              })
          .doFinally(
              __ ->
                  // The generated handler released the frame right after the read. This is the
                  // idempotent backstop for the paths where it never runs (e.g. the off-loop
                  // scheduler rejecting the request under load shedding).
                  payload.releaseRequestData())
          .subscribe();

    } catch (Throwable t) {
      // Synchronous failure decoding the message or assembling the response pipeline. The reactive
      // doFinally above never runs on this path, so release the frame here (idempotent with
      // decodeMessage's own release) to avoid leaking the underlying direct buffer, then surface
      // the error as before.
      if (serverRequestPayload != null) {
        // Payload took ownership of the frame: route through its idempotent release so the catch
        // and success paths stay consistent and the payload's internal frame ref is cleared.
        serverRequestPayload.releaseRequestData();
      } else if (frame.refCnt() > 0) {
        // Decode failed before the payload took ownership; release the frame directly.
        frame.release();
      }
      throw Exceptions.propagate(t);
    }
  }

  private Mono<Void> handleRequestNoResponse(
      ChannelHandlerContext context,
      ThriftFrame frame,
      ServerRequestPayload serverRequestPayload,
      RequestRpcMetadata metadata,
      Map<String, String> responseHeaders) {
    return rpcServerHandler
        .singleRequestNoResponse(serverRequestPayload)
        .transform(
            new MonoTimeoutTransformer<>(
                RpcResources.getOffLoopScheduler(),
                requestTimeout.toMillis(),
                TimeUnit.MILLISECONDS,
                Mono.defer(
                    () -> {
                      log.warn(
                          "oneway method {} timed out after {}",
                          metadata.getName(),
                          requestTimeout);
                      return Mono.empty();
                    })));
  }

  private Mono<Void> handleApplicationResponse(
      ChannelHandlerContext context,
      ThriftFrame frame,
      ServerResponsePayload serverResponsePayload,
      RequestRpcMetadata metadata,
      Map<String, String> responseHeaders,
      int sequenceId) {
    if (!context.channel().isActive()) {
      return Mono.error(new IllegalStateException("unable to write to closed channel"));
    }

    try {
      ThriftFrame responseFrame =
          encodeApplicationResponse(
              context, metadata, frame, serverResponsePayload, responseHeaders, sequenceId);

      return NettyUtil.toMono(context.writeAndFlush(responseFrame));
    } catch (Throwable t) {
      log.error("Failed to encode application response", t);
      context.disconnect();

      return Mono.empty();
    }
  }

  private Mono<Void> handleRequestResponse(
      ChannelHandlerContext context,
      ThriftFrame frame,
      ServerRequestPayload serverRequestPayload,
      RequestRpcMetadata metadata,
      Map<String, String> responseHeaders) {
    // The timeout guards the handler Mono: a value that arrives after the timeout won is
    // dropped before encoding, so only one frame reaches the wire.
    return rpcServerHandler
        .singleRequestSingleResponse(serverRequestPayload)
        .transform(
            new MonoTimeoutTransformer<ServerResponsePayload>(
                RpcResources.getOffLoopScheduler(),
                requestTimeout.toMillis(),
                TimeUnit.MILLISECONDS,
                Mono.defer(
                    () -> {
                      String message =
                          String.format(
                              "method %s timed out after %s", metadata.getName(), requestTimeout);
                      log.warn(message);

                      // A still-running handler can add headers while the timeout encodes: the
                      // timeout frame uses a fresh map so late headers stay off it.
                      try {
                        ThriftFrame exceptionFrame =
                            encodeApplicationException(
                                context,
                                metadata.getName(),
                                frame.getTransport(),
                                frame.getProtocol(),
                                frame.getSequenceId(),
                                frame.isSupportOutOfOrderResponse(),
                                new TApplicationException(TApplicationException.TIMEOUT, message),
                                new HashMap<>());

                        return NettyUtil.toMono(context.writeAndFlush(exceptionFrame))
                            .then(Mono.<ServerResponsePayload>empty());
                      } catch (Throwable t) {
                        log.error("Failed to encode timeout exception", t);
                        context.disconnect();

                        return Mono.<ServerResponsePayload>empty();
                      }
                    })))
        .flatMap(
            serverResponsePayload ->
                handleApplicationResponse(
                    context,
                    frame,
                    serverResponsePayload,
                    metadata,
                    responseHeaders,
                    serverRequestPayload.getMessageSeqId()));
  }

  private Mono<Void> handleException(
      ChannelHandlerContext context,
      Throwable throwable,
      RequestRpcMetadata metadata,
      ThriftFrame frame,
      Map<String, String> responseHeaders) {
    log.error("ThriftServerHandler received uncaught exception", throwable);
    if (metadata.getKind() == RpcKind.SINGLE_REQUEST_NO_RESPONSE) {
      return Mono.empty();
    }
    if (throwable instanceof RejectedExecutionException) {
      if (!context.channel().isActive()) {
        return Mono.error(new IllegalStateException("unable to write to closed channel"));
      }

      try {
        ThriftFrame exceptionFrame =
            encodeApplicationException(
                context,
                metadata.getName(),
                frame.getTransport(),
                frame.getProtocol(),
                frame.getSequenceId(),
                frame.isSupportOutOfOrderResponse(),
                OverloadedException.host(throwable.getMessage()),
                responseHeaders);

        return NettyUtil.toMono(context.writeAndFlush(exceptionFrame))
            .doOnError(
                throwable1 -> {
                  log.error("Exception while processing RejectedExecutionException", throwable1);
                  context.disconnect();
                });
      } catch (Throwable t) {
        log.error("Exception while encoding RejectedExecutionException", t);
        context.disconnect();

        return Mono.empty();
      }
    } else {
      context.disconnect();

      throw Exceptions.propagate(throwable);
    }
  }

  ServerRequestPayload decodeMessage(ThriftFrame frame, RequestContext requestContext) {
    try {
      TProtocolType protocol = frame.getProtocol();
      final TProtocol byteBufTProtocol = protocol.apply(frame.getMessage());

      TMessage message = byteBufTProtocol.readMessageBegin();

      // A C++ Header oneway arrives with the reserved frame sequence above and a T_CALL body;
      // either sentinel routes to no-response. A bare body seqid -1 keeps the Java-only behavior.
      RpcKind kind =
          message.seqid == -1 || frame.getSequenceId() == FRAME_NO_REPLY_SEQ_ID
              ? RpcKind.SINGLE_REQUEST_NO_RESPONSE
              : RpcKind.SINGLE_REQUEST_SINGLE_RESPONSE;

      // Hand the frame to the payload so the generated handler can release it (via
      // releaseRequestData()) right after reading the request args.
      // The frame is the reference to free; byteBufTProtocol reads frame.getMessage() from just
      // past the envelope that was consumed above. Bind the two so the generated handler claims
      // and frees them together, and no reader can outlive the release.
      return ServerRequestPayload.create(
          new RequestRpcMetadata.Builder()
              .setKind(kind)
              .setProtocol(protocol.getProtocolId())
              .setName(message.name)
              .build(),
          requestContext,
          message.seqid,
          RequestData.of(frame, byteBufTProtocol));
    } catch (Throwable t) {
      // Decode failed before the payload took ownership; release the frame here.
      ReferenceCountUtil.safeRelease(frame);
      throw Exceptions.propagate(t);
    }
  }

  private static ThriftFrame encodeApplicationResponse(
      ChannelHandlerContext context,
      RequestRpcMetadata metadata,
      ThriftFrame frame,
      ServerResponsePayload serverResponsePayload,
      Map<String, String> responseHeaders,
      int sequenceId) {
    ByteBuf buf = null;

    try {
      buf =
          ResponseBuffers.allocate(
              context.alloc(),
              serverResponsePayload.getDataWriter(),
              frame.getProtocol(),
              metadata.getName());

      TProtocol out = frame.getProtocol().apply(buf);

      if (serverResponsePayload.isTApplicationException()) {
        out.writeMessageBegin(new TMessage(metadata.getName(), TMessageType.EXCEPTION, sequenceId));
      } else {
        out.writeMessageBegin(new TMessage(metadata.getName(), TMessageType.REPLY, sequenceId));
      }

      serverResponsePayload.getDataWriter().write(out);
      out.writeMessageEnd();

      Map<String, String> otherMetadata =
          serverResponsePayload.getResponseRpcMetadata().getOtherMetadata();
      if (otherMetadata != null && !otherMetadata.isEmpty()) {
        responseHeaders.putAll(otherMetadata);
      }
      LoadHeaderRpcServerHandler.stampResponseHeaders(
          responseHeaders, serverResponsePayload.getResponseRpcMetadata());
      HeaderOverloadError.stampResponseHeaders(
          responseHeaders, serverResponsePayload.getApplicationException());

      ThriftFrame response =
          new ThriftFrame(
              frame.getSequenceId(),
              buf,
              responseHeaders,
              Collections.emptyMap(),
              frame.getTransport(),
              frame.getProtocol(),
              frame.isSupportOutOfOrderResponse(),
              frame.getTransforms());

      buf = null; // Prevent release in finally

      return response;
    } finally {
      if (buf != null && buf.refCnt() > 0) {
        ReferenceCountUtil.safeRelease(buf);
      }
    }
  }

  private static ThriftFrame encodeApplicationException(
      ChannelHandlerContext context,
      String methodName,
      LegacyTransportType transport,
      TProtocolType protocol,
      int sequenceId,
      boolean supportOutOfOrderResponse,
      TApplicationException applicationException,
      Map<String, String> responseHeaders) {
    ByteBuf buf = null;

    try {
      buf = context.alloc().buffer();
      TProtocol out = protocol.apply(buf);

      out.writeMessageBegin(new TMessage(methodName, TMessageType.EXCEPTION, sequenceId));
      applicationException.write(out);
      out.writeMessageEnd();

      HeaderOverloadError.stampResponseHeaders(responseHeaders, applicationException);

      ThriftFrame response =
          new ThriftFrame(
              sequenceId,
              buf,
              responseHeaders,
              Collections.emptyMap(),
              transport,
              protocol,
              supportOutOfOrderResponse);

      buf = null;

      return response;
    } finally {
      if (buf != null) {
        ReferenceCountUtil.safeRelease(buf);
      }
    }
  }

  /*
   * There is no good way of detecting connection closed exception
   *
   * This implementation is a simplified version of the implementation proposed
   * in Netty: io.netty.handler.ssl.SslHandler#exceptionCaught
   *
   * This implementation ony checks a message with the regex, and doesn't do any
   * more sophisticated matching, as the regex works in most of the cases.
   */
  private boolean isConnectionClosed(Throwable t) {
    if (t instanceof IOException) {
      return CONNECTION_CLOSED_MESSAGE.matcher(nullToEmpty(t.getMessage())).matches();
    }
    return false;
  }

  /**
   * Creates nifty connection context given handler channel handler context
   *
   * @param context Netty 4 ChannelHandlerContext
   */
  private NiftyConnectionContext getConnectionContext(ChannelHandlerContext context) {
    NiftyConnectionContext connectionContext = new NiftyConnectionContext();
    connectionContext.setRemoteAddress(context.channel().remoteAddress());
    connectionContext.setSslSession(getThriftSslSession(context.pipeline().get(SslHandler.class)));
    return connectionContext;
  }
}
