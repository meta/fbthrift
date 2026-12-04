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

package com.facebook.thrift.loadbalancing;

import com.facebook.nifty.core.RequestContext;
import com.facebook.thrift.payload.ServerRequestPayload;
import com.facebook.thrift.payload.ServerResponsePayload;
import com.facebook.thrift.payload.Writer;
import com.facebook.thrift.server.RpcServerHandler;
import io.netty.util.internal.StringUtil;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;
import org.apache.thrift.RequestRpcMetadata;
import org.apache.thrift.ResponseRpcMetadata;
import org.apache.thrift.StreamPayloadMetadata;
import org.apache.thrift.TApplicationException;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Adds load information to ResponseRpcMetadata */
public final class LoadHeaderRpcServerHandler implements RpcServerHandler {
  private static final Logger log = LoggerFactory.getLogger(LoadHeaderRpcServerHandler.class);

  private static final String LOAD_HEADER = "load";
  private static final String FIRST_REQUEST_SERVED_HEADER = "first_request_served_unix_time_sec";
  private static final String SECONDARY_LOAD_HEADER = "secondary_load";
  private static final String STOPPER_METRIC_HEADER = "stopper_metric";
  private static final String GR_LOAD_HEADER = "gr_load";
  private static final String GR_SECONDARY_LOAD_HEADER = "gr_secondary_load";
  private static final String GR_HEALTH_HEADER = "gr_health";
  private static final String DEFAULT_LOAD = "default";

  private static final Set<String> MONITORING_METHODS =
      Collections.unmodifiableSet(
          new HashSet<>(
              Arrays.asList(
                  "getStatus",
                  "getStatusDetails",
                  "getCounters",
                  "getRegexCounters",
                  "getSelectedCounters",
                  "getCounter",
                  "getExportedValues",
                  "getSelectedExportedValues",
                  "getRegexExportedValues",
                  "getExportedValue",
                  "aliveSince",
                  "getMemoryUsage",
                  "getPid",
                  "getCommandLine")));

  private final RpcServerHandler delegate;
  private final Function<String, Long> counterProvider;
  private final LoadHeaderSupplier loadSupplier;
  private final LongSupplier epochSecondSupplier;
  private final AtomicLong firstRequestServedUnixTimeSec = new AtomicLong();

  public LoadHeaderRpcServerHandler(
      RpcServerHandler delegate, Function<String, Long> counterProvider) {
    this(delegate, counterProvider, new OutstandingRequestLoadSupplier());
  }

  public LoadHeaderRpcServerHandler(
      RpcServerHandler delegate,
      Function<String, Long> counterProvider,
      LoadHeaderSupplier loadSupplier) {
    this(delegate, counterProvider, loadSupplier, () -> System.currentTimeMillis() / 1000L);
  }

  LoadHeaderRpcServerHandler(
      RpcServerHandler delegate,
      Function<String, Long> counterProvider,
      LoadHeaderSupplier loadSupplier,
      LongSupplier epochSecondSupplier) {
    this.delegate = delegate;
    this.counterProvider = counterProvider;
    this.loadSupplier = loadSupplier;
    this.epochSecondSupplier = epochSecondSupplier;
  }

  /**
   * Writes the typed load fields of {@code metadata} into THeader response headers, so header
   * clients without Rocket metadata still see the server load.
   */
  public static void stampResponseHeaders(
      Map<String, String> responseHeaders, @Nullable ResponseRpcMetadata metadata) {
    if (metadata == null) {
      return;
    }

    if (metadata.getLoad() != null) {
      responseHeaders.put(LOAD_HEADER, String.valueOf(metadata.getLoad()));
    }

    if (metadata.getFirstRequestServedUnixTimeSec() != null) {
      responseHeaders.put(
          FIRST_REQUEST_SERVED_HEADER, String.valueOf(metadata.getFirstRequestServedUnixTimeSec()));
    }

    if (metadata.getSecondaryLoad() != null) {
      responseHeaders.put(SECONDARY_LOAD_HEADER, String.valueOf(metadata.getSecondaryLoad()));
    }

    if (metadata.getStopperMetric() != null) {
      responseHeaders.put(STOPPER_METRIC_HEADER, String.valueOf(metadata.getStopperMetric()));
    }

    if (metadata.getGrLoad() != null) {
      responseHeaders.put(GR_LOAD_HEADER, String.valueOf(metadata.getGrLoad()));
    }

    if (metadata.getGrSecondaryLoad() != null) {
      responseHeaders.put(GR_SECONDARY_LOAD_HEADER, String.valueOf(metadata.getGrSecondaryLoad()));
    }

    if (metadata.getGrHealth() != null) {
      responseHeaders.put(GR_HEALTH_HEADER, String.valueOf(metadata.getGrHealth()));
    }
  }

  @Override
  public Mono<ServerResponsePayload> singleRequestSingleResponse(ServerRequestPayload payload) {
    LoadRequest loadRequest = LoadRequest.from(payload);

    return Mono.defer(
        () -> {
          Runnable releaseOnce = trackLoad(payload);

          Mono<ServerResponsePayload> response;
          try {
            response = delegate.singleRequestSingleResponse(payload);
          } catch (Throwable t) {
            releaseOnce.run();
            throw t;
          }

          if (!loadRequest.wantsLoad()) {
            return response.doFinally(s -> releaseOnce.run());
          }

          return response
              .map(inner -> stampWithLoads(inner, loadRequest, releaseOnce))
              .doFinally(s -> releaseOnce.run());
        });
  }

  @Override
  public Mono<Void> singleRequestNoResponse(ServerRequestPayload payload) {
    return delegate.singleRequestNoResponse(payload);
  }

  @Override
  public Flux<ServerResponsePayload> singleRequestStreamingResponse(ServerRequestPayload payload) {
    LoadRequest loadRequest = LoadRequest.from(payload);

    return Flux.defer(
        () -> {
          Runnable releaseOnce = trackLoad(payload);

          Flux<ServerResponsePayload> responses;
          try {
            responses = delegate.singleRequestStreamingResponse(payload);
          } catch (Throwable t) {
            releaseOnce.run();
            throw t;
          }

          if (!loadRequest.wantsLoad()) {
            return responses
                .doOnNext(
                    inner -> {
                      if (inner.getResponseRpcMetadata() != null) {
                        releaseOnce.run();
                      }
                    })
                .doFinally(s -> releaseOnce.run());
          }

          return responses
              .map(response -> stampWithLoads(response, loadRequest, releaseOnce))
              .doFinally(s -> releaseOnce.run());
        });
  }

  @Override
  public Flux<ServerResponsePayload> streamingRequestStreamingResponse(
      ServerRequestPayload initial, Publisher<ServerRequestPayload> payloads) {
    LoadRequest loadRequest = LoadRequest.from(initial);

    return Flux.defer(
        () -> {
          Runnable releaseOnce = trackLoad(initial);

          Flux<ServerResponsePayload> responses;
          try {
            responses = delegate.streamingRequestStreamingResponse(initial, payloads);
          } catch (Throwable t) {
            releaseOnce.run();
            throw t;
          }

          if (!loadRequest.wantsLoad()) {
            return responses
                .doOnNext(
                    inner -> {
                      if (inner.getResponseRpcMetadata() != null) {
                        releaseOnce.run();
                      }
                    })
                .doFinally(s -> releaseOnce.run());
          }

          return responses
              .map(response -> stampWithLoads(response, loadRequest, releaseOnce))
              .doFinally(s -> releaseOnce.run());
        });
  }

  @Override
  public Map<String, RpcServerHandler> getMethodMap() {
    return delegate.getMethodMap();
  }

  private Runnable trackLoad(ServerRequestPayload payload) {
    loadSupplier.onRequest();
    recordFirstRequestServed(payload);

    AtomicBoolean released = new AtomicBoolean();

    return () -> {
      if (released.compareAndSet(false, true)) {
        loadSupplier.doFinally();
      }
    };
  }

  private void recordFirstRequestServed(ServerRequestPayload payload) {
    RequestRpcMetadata rpcMetadata = payload.getRequestRpcMetadata();

    String methodName = rpcMetadata != null ? rpcMetadata.getName() : null;

    if (methodName != null && MONITORING_METHODS.contains(methodName)) {
      return;
    }

    if (firstRequestServedUnixTimeSec.get() == 0L) {
      firstRequestServedUnixTimeSec.compareAndSet(
          0L, Math.max(1L, epochSecondSupplier.getAsLong()));
    }
  }

  private ServerResponsePayload stampWithLoads(
      ServerResponsePayload response, LoadRequest request, Runnable releaseOnce) {
    if (response.getResponseRpcMetadata() == null) {
      return response;
    }

    LoadValues loads = resolveLoads(request);

    releaseOnce.run();

    if (loads.isEmpty()) {
      return response;
    }

    return new LoadHeaderServerResponsePayloadWrapper(response, loads);
  }

  private LoadValues resolveLoads(LoadRequest request) {
    Long primary = resolveMetric(request.primaryMetric);
    Long secondary = resolveMetric(request.secondaryMetric);
    Long stopper = resolveMetric(request.stopperMetric);
    Long grLoad = resolveMetric(request.grLoadMetric);
    Long grSecondary = resolveMetric(request.grSecondaryLoadMetric);
    Long grHealth = resolveMetric(request.grHealthMetric);

    Long firstServed = primary != null ? firstRequestServedUnixTimeSec.get() : null;

    return new LoadValues(primary, secondary, stopper, grLoad, grSecondary, grHealth, firstServed);
  }

  private Long resolveMetric(String metric) {
    if (metric == null) {
      return null;
    }

    if (metric.isEmpty() || DEFAULT_LOAD.equals(metric)) {
      return loadSupplier.getLoad();
    }

    return queryCounter(metric);
  }

  private Long queryCounter(String metric) {
    if (StringUtil.isNullOrEmpty(metric)) {
      return null;
    }

    try {
      return counterProvider.apply(metric);
    } catch (RuntimeException e) {
      log.warn("Failed to read load counter {}", metric, e);
      return null;
    }
  }

  private static final class LoadRequest {
    final String primaryMetric;
    final String secondaryMetric;
    final String stopperMetric;
    final String grLoadMetric;
    final String grSecondaryLoadMetric;
    final String grHealthMetric;

    LoadRequest(
        String primaryMetric,
        String secondaryMetric,
        String stopperMetric,
        String grLoadMetric,
        String grSecondaryLoadMetric,
        String grHealthMetric) {
      this.primaryMetric = primaryMetric;
      this.secondaryMetric = secondaryMetric;
      this.stopperMetric = stopperMetric;
      this.grLoadMetric = grLoadMetric;
      this.grSecondaryLoadMetric = grSecondaryLoadMetric;
      this.grHealthMetric = grHealthMetric;
    }

    static LoadRequest from(ServerRequestPayload payload) {
      RequestRpcMetadata rpcMetadata = payload.getRequestRpcMetadata();

      Map<String, String> headers = requestHeaders(payload);

      String primary =
          firstPresent(
              rpcMetadata == null ? null : rpcMetadata.getLoadMetric(),
              headers == null ? null : headers.get(LOAD_HEADER));

      String secondary =
          firstPresent(
              rpcMetadata == null ? null : rpcMetadata.getSecondaryLoadMetric(),
              headers == null ? null : headers.get(SECONDARY_LOAD_HEADER));

      String stopper =
          firstPresent(
              rpcMetadata == null ? null : rpcMetadata.getStopperMetric(),
              headers == null ? null : headers.get(STOPPER_METRIC_HEADER));

      String grLoad =
          firstPresent(
              rpcMetadata == null ? null : rpcMetadata.getGrLoadMetric(),
              headers == null ? null : headers.get(GR_LOAD_HEADER));

      String grSecondary =
          firstPresent(
              rpcMetadata == null ? null : rpcMetadata.getGrSecondaryLoadMetric(),
              headers == null ? null : headers.get(GR_SECONDARY_LOAD_HEADER));

      String grHealth =
          firstPresent(
              rpcMetadata == null ? null : rpcMetadata.getGrHealthMetric(),
              headers == null ? null : headers.get(GR_HEALTH_HEADER));

      return new LoadRequest(primary, secondary, stopper, grLoad, grSecondary, grHealth);
    }

    boolean wantsLoad() {
      return primaryMetric != null
          || secondaryMetric != null
          || stopperMetric != null
          || grLoadMetric != null
          || grSecondaryLoadMetric != null
          || grHealthMetric != null;
    }

    private static Map<String, String> requestHeaders(ServerRequestPayload payload) {
      RequestContext context = payload.getRequestContext();

      if (context == null) {
        return null;
      }

      return context.getRequestHeader();
    }

    private static String firstPresent(String first, String second) {
      return first != null ? first : second;
    }
  }

  private static final class LoadValues {
    final Long primary;
    final Long secondary;
    final Long stopper;
    final Long grLoad;
    final Long grSecondary;
    final Long grHealth;
    final Long firstRequestServedUnixTimeSec;

    LoadValues(
        Long primary,
        Long secondary,
        Long stopper,
        Long grLoad,
        Long grSecondary,
        Long grHealth,
        Long firstRequestServedUnixTimeSec) {
      this.primary = primary;
      this.secondary = secondary;
      this.stopper = stopper;
      this.grLoad = grLoad;
      this.grSecondary = grSecondary;
      this.grHealth = grHealth;
      this.firstRequestServedUnixTimeSec = firstRequestServedUnixTimeSec;
    }

    boolean isEmpty() {
      return primary == null
          && secondary == null
          && stopper == null
          && grLoad == null
          && grSecondary == null
          && grHealth == null
          && firstRequestServedUnixTimeSec == null;
    }
  }

  private static class LoadHeaderServerResponsePayloadWrapper implements ServerResponsePayload {
    private final ServerResponsePayload delegate;
    private final ResponseRpcMetadata responseRpcMetadata;

    public LoadHeaderServerResponsePayloadWrapper(
        ServerResponsePayload delegate, LoadValues loads) {
      this.delegate = delegate;
      this.responseRpcMetadata = withLoads(delegate.getResponseRpcMetadata(), loads);
    }

    private static ResponseRpcMetadata withLoads(ResponseRpcMetadata src, LoadValues loads) {
      ResponseRpcMetadata.Builder builder = new ResponseRpcMetadata.Builder(src);

      if (loads.primary != null) {
        builder.setLoad(loads.primary);
      }

      if (loads.firstRequestServedUnixTimeSec != null
          && loads.firstRequestServedUnixTimeSec != 0L) {
        builder.setFirstRequestServedUnixTimeSec(loads.firstRequestServedUnixTimeSec);
      }

      if (loads.secondary != null) {
        builder.setSecondaryLoad(loads.secondary);
      }

      if (loads.stopper != null) {
        builder.setStopperMetric(loads.stopper);
      }

      if (loads.grLoad != null) {
        builder.setGrLoad(loads.grLoad);
      }

      if (loads.grSecondary != null) {
        builder.setGrSecondaryLoad(loads.grSecondary);
      }

      if (loads.grHealth != null) {
        builder.setGrHealth(loads.grHealth);
      }

      return builder.build();
    }

    @Override
    public Writer getDataWriter() {
      return delegate.getDataWriter();
    }

    @Override
    @Nullable
    public TApplicationException getApplicationException() {
      return delegate.getApplicationException();
    }

    @Override
    public boolean isTApplicationException() {
      return delegate.isTApplicationException();
    }

    @Override
    public ResponseRpcMetadata getResponseRpcMetadata() {
      return responseRpcMetadata;
    }

    @Override
    public StreamPayloadMetadata getStreamPayloadMetadata() {
      return delegate.getStreamPayloadMetadata();
    }

    @Override
    public boolean isStreamingResponse() {
      return delegate.isStreamingResponse();
    }
  }
}
