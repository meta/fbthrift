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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.MockitoAnnotations.openMocks;

import com.facebook.nifty.core.RequestContext;
import com.facebook.thrift.payload.ServerRequestPayload;
import com.facebook.thrift.payload.ServerResponsePayload;
import com.facebook.thrift.server.OverloadedException;
import com.facebook.thrift.server.RpcServerHandler;
import com.facebook.thrift.util.HeaderRequestContext;
import com.facebook.thrift.util.RpcPayloadUtil;
import com.google.common.collect.ImmutableMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Function;
import org.apache.commons.lang3.RandomUtils;
import org.apache.thrift.RequestRpcMetadata;
import org.apache.thrift.ResponseRpcMetadata;
import org.apache.thrift.RpcKind;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.test.publisher.TestPublisher;

public class LoadHeaderRpcServerHandlerTest {
  @Mock RpcServerHandler rpcServerHandler;
  @Mock Function<String, Long> counterProvider;
  @Mock LoadHeaderSupplier loadSupplier;
  @Mock ServerResponsePayload serverResponsePayload;

  private static final String CUSTOM_COUNTER = "foo.bar";

  private static final RequestContext REQUEST_CTX_NO_HEADER =
      new HeaderRequestContext(ImmutableMap.of(), null);

  private static final ServerRequestPayload PAYLOAD_NO_HEADER =
      ServerRequestPayload.create(null, null, REQUEST_CTX_NO_HEADER, 1);

  // HeaderRequestContext normalizes a null header map to an empty map so containsKey never throws.
  private static final RequestContext REQUEST_CTX_NULL_HEADER_MAP =
      new HeaderRequestContext(null, null);

  private static final ServerRequestPayload PAYLOAD_NULL_HEADER_MAP =
      ServerRequestPayload.create(null, null, REQUEST_CTX_NULL_HEADER_MAP, 1);

  private static final RequestContext REQUEST_CTX_DEFAULT_HEADER =
      new HeaderRequestContext(ImmutableMap.of("load", "default"), null);

  private static final ServerRequestPayload PAYLOAD_DEFAULT_HEADER =
      ServerRequestPayload.create(null, null, REQUEST_CTX_DEFAULT_HEADER, 1);

  private static final RequestContext REQUEST_CTX_CUSTOM_HEADER =
      new HeaderRequestContext(ImmutableMap.of("load", CUSTOM_COUNTER), null);

  private static final ServerRequestPayload PAYLOAD_CUSTOM_HEADER =
      ServerRequestPayload.create(null, null, REQUEST_CTX_CUSTOM_HEADER, 1);

  private static final RequestContext REQUEST_CTX_EMPTY_LOAD_HEADER =
      new HeaderRequestContext(ImmutableMap.of("load", ""), null);

  private static final ServerRequestPayload PAYLOAD_EMPTY_LOAD_HEADER =
      ServerRequestPayload.create(null, null, REQUEST_CTX_EMPTY_LOAD_HEADER, 1);

  private AutoCloseable closeable;
  private LoadHeaderRpcServerHandler loadHeaderHandler;

  @BeforeEach
  public void setUp() throws Exception {
    closeable = openMocks(this);

    loadHeaderHandler =
        new LoadHeaderRpcServerHandler(rpcServerHandler, counterProvider, loadSupplier);

    when(serverResponsePayload.getResponseRpcMetadata())
        .thenReturn(ResponseRpcMetadata.defaultInstance());

    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenReturn(Mono.just(serverResponsePayload));
  }

  @AfterEach
  public void tearDown() throws Exception {
    closeable.close();
  }

  @Test
  public void testNoLoadHeader() {
    ServerResponsePayload payload =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_NO_HEADER).block();

    assertNull(payload.getResponseRpcMetadata().getLoad());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();

    verifyNoInteractions(counterProvider);
  }

  @Test
  public void testNullRequestHeaderMap_doesNotNpe() {
    ServerResponsePayload payload =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_NULL_HEADER_MAP).block();

    assertNull(payload.getResponseRpcMetadata().getLoad());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();

    verifyNoInteractions(counterProvider);
  }

  @Test
  public void test_ReturnsDefaultLoad_WhenDefaultSupplied() {
    Long expectedLoad = RandomUtils.nextLong();
    when(loadSupplier.getLoad()).thenReturn(expectedLoad);

    ServerResponsePayload payload =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER).block();

    assertEquals(expectedLoad, payload.getResponseRpcMetadata().getLoad());
    assertNotNull(payload.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());

    assertOtherMetadataHasNoKey(payload, "load");
  }

  @Test
  public void test_ReturnsCustomCounter_WhenCustomStringSupplied() {
    Long expectedLoad = RandomUtils.nextLong();
    when(counterProvider.apply(eq(CUSTOM_COUNTER))).thenReturn(expectedLoad);

    ServerResponsePayload payload =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_CUSTOM_HEADER).block();

    assertEquals(expectedLoad, payload.getResponseRpcMetadata().getLoad());
    assertNotNull(payload.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());

    assertOtherMetadataHasNoKey(payload, "load");
  }

  @Test
  public void test_LoadSupplierIsCalled_WhenDefaultIsApplied() {
    Long expectedLoad = RandomUtils.nextLong();
    when(loadSupplier.getLoad()).thenReturn(expectedLoad);

    ServerResponsePayload payload =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER).block();

    assertEquals(payload.getResponseRpcMetadata().getLoad(), expectedLoad);
    assertOtherMetadataHasNoKey(payload, "load");

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();

    verifyNoInteractions(counterProvider);
  }

  @Test
  public void test_CounterProviderIsCalled_WhenCustomLoadHeaderSupplier() {
    Long expectedLoad = RandomUtils.nextLong();
    when(counterProvider.apply(eq(CUSTOM_COUNTER))).thenReturn(expectedLoad);

    ServerResponsePayload payload =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_CUSTOM_HEADER).block();

    assertEquals(payload.getResponseRpcMetadata().getLoad(), expectedLoad);
    assertOtherMetadataHasNoKey(payload, "load");

    verify(counterProvider, times(1)).apply(eq(CUSTOM_COUNTER));

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_LoadSupplierIsCalled_WhenExceptionIsThrown() {
    Long expectedLoad = RandomUtils.nextLong();
    when(loadSupplier.getLoad()).thenReturn(expectedLoad);

    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenReturn(Mono.error(new RuntimeException("BOOM")));

    StepVerifier.create(loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER))
        .expectError()
        .verify();

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(0)).getLoad();
    verify(loadSupplier, times(1)).doFinally();

    verifyNoInteractions(counterProvider);
  }

  @Test
  public void test_CounterProviderIsCalled_WhenExceptionIsThrown() {
    Long expectedLoad = RandomUtils.nextLong();
    when(counterProvider.apply(eq(CUSTOM_COUNTER))).thenReturn(expectedLoad);

    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenReturn(Mono.error(new RuntimeException("BOOM")));

    StepVerifier.create(loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_CUSTOM_HEADER))
        .expectError()
        .verify();

    verify(counterProvider, times(0)).apply(eq(CUSTOM_COUNTER));

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_OverloadActualForwardedWithLoadAndNoWireEx() {
    OverloadedException overload = OverloadedException.host("shed");
    ServerResponsePayload helperPayload =
        RpcPayloadUtil.fromTApplicationException(overload, overloadRequestMetadata(), null);
    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenReturn(Mono.just(helperPayload));
    when(loadSupplier.getLoad()).thenReturn(42L);

    ServerResponsePayload wrapped =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER).block();

    assertEquals(Long.valueOf(42L), wrapped.getResponseRpcMetadata().getLoad());
    assertOtherMetadataHasNoKey(wrapped, "load");
    assertOtherMetadataHasNoKey(wrapped, "ex");
    assertSame(overload, wrapped.getApplicationException());
  }

  @Test
  public void test_OrdinaryMetadataAndLoadPreserved() {
    Map<String, String> customMetadata = new HashMap<>();
    customMetadata.put("ex", "1");
    customMetadata.put("uex", "OrdinaryException");
    customMetadata.put("k", "v");
    ServerResponsePayload ordinary =
        ServerResponsePayload.create(
            out -> {},
            new ResponseRpcMetadata.Builder().setOtherMetadata(customMetadata).build(),
            null,
            false);
    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenReturn(Mono.just(ordinary));
    when(loadSupplier.getLoad()).thenReturn(7L);

    ServerResponsePayload wrapped =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER).block();

    assertEquals("1", wrapped.getResponseRpcMetadata().getOtherMetadata().get("ex"));
    assertEquals(
        "OrdinaryException", wrapped.getResponseRpcMetadata().getOtherMetadata().get("uex"));
    assertEquals("v", wrapped.getResponseRpcMetadata().getOtherMetadata().get("k"));
    assertEquals(Long.valueOf(7L), wrapped.getResponseRpcMetadata().getLoad());
    assertOtherMetadataHasNoKey(wrapped, "load");
    assertNull(wrapped.getApplicationException());
  }

  private static void assertOtherMetadataHasNoKey(ServerResponsePayload payload, String key) {
    Map<String, String> otherMetadata = payload.getResponseRpcMetadata().getOtherMetadata();

    assertTrue(
        otherMetadata == null || !otherMetadata.containsKey(key),
        "key " + key + " must stay typed-only and not duplicate into otherMetadata");
  }

  private static RequestRpcMetadata overloadRequestMetadata() {
    return new RequestRpcMetadata.Builder()
        .setName("method")
        .setKind(RpcKind.SINGLE_REQUEST_SINGLE_RESPONSE)
        .setOtherMetadata(Collections.emptyMap())
        .build();
  }

  @Test
  public void test_RocketPrimaryDefaultMetric_stampsLoadAndTracksSupplier() {
    Long expectedLoad = RandomUtils.nextLong();
    when(loadSupplier.getLoad()).thenReturn(expectedLoad);

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder().setLoadMetric("default").build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(expectedLoad, response.getResponseRpcMetadata().getLoad());
    assertNotNull(response.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());
    assertOtherMetadataHasNoKey(response, "load");

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();

    verifyNoInteractions(counterProvider);
  }

  @Test
  public void test_RocketPrimaryCustomMetric_queriesCounter() {
    Long expectedLoad = RandomUtils.nextLong();
    when(counterProvider.apply(eq("rockets.counter"))).thenReturn(expectedLoad);

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder().setLoadMetric("rockets.counter").build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(expectedLoad, response.getResponseRpcMetadata().getLoad());
    assertOtherMetadataHasNoKey(response, "load");

    verify(counterProvider, times(1)).apply(eq("rockets.counter"));

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_RocketSecondaryMetrics_stampTypedFieldsWithoutOtherMetadata() {
    when(counterProvider.apply(eq("sec.counter"))).thenReturn(11L);
    when(counterProvider.apply(eq("stopper.counter"))).thenReturn(22L);
    when(counterProvider.apply(eq("gr.counter"))).thenReturn(33L);
    when(counterProvider.apply(eq("grsec.counter"))).thenReturn(44L);
    when(counterProvider.apply(eq("grhealth.counter"))).thenReturn(55L);

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder()
            .setSecondaryLoadMetric("sec.counter")
            .setStopperMetric("stopper.counter")
            .setGrLoadMetric("gr.counter")
            .setGrSecondaryLoadMetric("grsec.counter")
            .setGrHealthMetric("grhealth.counter")
            .build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(Long.valueOf(11L), response.getResponseRpcMetadata().getSecondaryLoad());
    assertEquals(Long.valueOf(22L), response.getResponseRpcMetadata().getStopperMetric());
    assertEquals(Long.valueOf(33L), response.getResponseRpcMetadata().getGrLoad());
    assertEquals(Long.valueOf(44L), response.getResponseRpcMetadata().getGrSecondaryLoad());
    assertEquals(Long.valueOf(55L), response.getResponseRpcMetadata().getGrHealth());
    assertNull(response.getResponseRpcMetadata().getLoad());
    assertNull(response.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());

    assertTrue(
        response.getResponseRpcMetadata().getOtherMetadata() == null
            || response.getResponseRpcMetadata().getOtherMetadata().isEmpty());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_HeaderFallbackSecondaryMetrics_stampWhenNoRpcMetadata() {
    RequestContext context = mock(RequestContext.class);

    Map<String, String> headers = new HashMap<>();
    headers.put("secondary_load", "sec.counter");
    headers.put("stopper_metric", "stopper.counter");
    when(context.getRequestHeader()).thenReturn(headers);

    when(counterProvider.apply(eq("sec.counter"))).thenReturn(11L);
    when(counterProvider.apply(eq("stopper.counter"))).thenReturn(22L);

    ServerRequestPayload payload = ServerRequestPayload.create(null, null, context, 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(Long.valueOf(11L), response.getResponseRpcMetadata().getSecondaryLoad());
    assertEquals(Long.valueOf(22L), response.getResponseRpcMetadata().getStopperMetric());
    assertOtherMetadataHasNoKey(response, "secondary_load");
    assertOtherMetadataHasNoKey(response, "stopper_metric");
    assertNull(response.getResponseRpcMetadata().getLoad());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_NullCounter_leavesFieldUnsetWithoutThrowing() {
    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder()
            .setLoadMetric("missing.counter")
            .setSecondaryLoadMetric("also.missing")
            .build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertNull(response.getResponseRpcMetadata().getLoad());
    assertNull(response.getResponseRpcMetadata().getSecondaryLoad());

    verify(counterProvider, times(1)).apply(eq("missing.counter"));
    verify(counterProvider, times(1)).apply(eq("also.missing"));

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_SecondaryDefaultMetric_usesSupplierLoad() {
    when(loadSupplier.getLoad()).thenReturn(9L);

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder().setSecondaryLoadMetric("default").build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(Long.valueOf(9L), response.getResponseRpcMetadata().getSecondaryLoad());
    assertNull(response.getResponseRpcMetadata().getLoad());
    assertNull(response.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());

    verify(counterProvider, never()).apply(any());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_GrLoadDefaultMetric_usesSupplierLoad() {
    when(loadSupplier.getLoad()).thenReturn(9L);

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder().setGrLoadMetric("default").build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(Long.valueOf(9L), response.getResponseRpcMetadata().getGrLoad());
    assertNull(response.getResponseRpcMetadata().getLoad());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_ExplicitEmptyPrimaryMetric_usesSupplierLoad() {
    when(loadSupplier.getLoad()).thenReturn(4L);

    ServerResponsePayload response =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_EMPTY_LOAD_HEADER).block();

    assertEquals(Long.valueOf(4L), response.getResponseRpcMetadata().getLoad());
    assertNotNull(response.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());
    assertOtherMetadataHasNoKey(response, "load");

    verify(counterProvider, never()).apply(any());

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_ExplicitEmptyRpcMetric_usesSupplierLoad() {
    when(loadSupplier.getLoad()).thenReturn(4L);

    RequestRpcMetadata rpcMetadata = new RequestRpcMetadata.Builder().setLoadMetric("").build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(Long.valueOf(4L), response.getResponseRpcMetadata().getLoad());

    verify(loadSupplier, times(1)).getLoad();
  }

  @Test
  public void test_ThrowingCounterProvider_skipsSlotWithoutFailingRpc() {
    when(counterProvider.apply(eq("ok.counter"))).thenReturn(3L);
    when(counterProvider.apply(eq("boom.counter")))
        .thenThrow(new RuntimeException("counter exploded"));

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder()
            .setLoadMetric("ok.counter")
            .setSecondaryLoadMetric("boom.counter")
            .build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload response = loadHeaderHandler.singleRequestSingleResponse(payload).block();

    assertEquals(Long.valueOf(3L), response.getResponseRpcMetadata().getLoad());
    assertNull(response.getResponseRpcMetadata().getSecondaryLoad());

    verify(counterProvider, times(1)).apply(eq("ok.counter"));
    verify(counterProvider, times(1)).apply(eq("boom.counter"));
  }

  @Test
  public void test_FirstRequestServedUnixTimeSec_stampedWithPrimaryLoad() {
    LoadHeaderRpcServerHandler fixedClockHandler =
        new LoadHeaderRpcServerHandler(
            rpcServerHandler, counterProvider, loadSupplier, () -> 1234567890L);
    when(loadSupplier.getLoad()).thenReturn(6L);

    ServerResponsePayload response =
        fixedClockHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER).block();

    assertEquals(Long.valueOf(6L), response.getResponseRpcMetadata().getLoad());
    assertEquals(
        Long.valueOf(1234567890L),
        response.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());

    Map<String, String> responseHeaders = new HashMap<>();
    LoadHeaderRpcServerHandler.stampResponseHeaders(
        responseHeaders, response.getResponseRpcMetadata());

    assertEquals("6", responseHeaders.get("load"));
    assertEquals("1234567890", responseHeaders.get("first_request_served_unix_time_sec"));
  }

  @Test
  public void test_stampResponseHeaders_writesAllTypedFields() {
    ResponseRpcMetadata metadata =
        new ResponseRpcMetadata.Builder()
            .setLoad(1L)
            .setFirstRequestServedUnixTimeSec(2L)
            .setSecondaryLoad(3L)
            .setStopperMetric(4L)
            .setGrLoad(5L)
            .setGrSecondaryLoad(6L)
            .setGrHealth(7L)
            .build();

    Map<String, String> responseHeaders = new HashMap<>();
    LoadHeaderRpcServerHandler.stampResponseHeaders(responseHeaders, metadata);

    assertEquals("1", responseHeaders.get("load"));
    assertEquals("2", responseHeaders.get("first_request_served_unix_time_sec"));
    assertEquals("3", responseHeaders.get("secondary_load"));
    assertEquals("4", responseHeaders.get("stopper_metric"));
    assertEquals("5", responseHeaders.get("gr_load"));
    assertEquals("6", responseHeaders.get("gr_secondary_load"));
    assertEquals("7", responseHeaders.get("gr_health"));
  }

  @Test
  public void test_stampResponseHeaders_nullMetadataIsNoop() {
    Map<String, String> responseHeaders = new HashMap<>();

    LoadHeaderRpcServerHandler.stampResponseHeaders(responseHeaders, null);

    assertTrue(responseHeaders.isEmpty());
  }

  @Test
  public void test_ConcurrentNonDefaultRpcs_countedInDefaultLoad() {
    OutstandingRequestLoadSupplier supplier = new OutstandingRequestLoadSupplier();
    LoadHeaderRpcServerHandler handler =
        new LoadHeaderRpcServerHandler(rpcServerHandler, counterProvider, supplier);

    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenReturn(Mono.never(), Mono.just(serverResponsePayload));

    Disposable inFlight = handler.singleRequestSingleResponse(PAYLOAD_NO_HEADER).subscribe();

    ServerResponsePayload response =
        handler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER).block();

    assertEquals(
        Long.valueOf(2L),
        response.getResponseRpcMetadata().getLoad(),
        "default load must count every active RPC, not just default ones");

    inFlight.dispose();

    assertEquals(0L, supplier.getLoad());

    verify(counterProvider, never()).apply(any());
  }

  @Test
  public void test_UnsubscribedMono_doesNotTouchLoadSupplier() {
    Mono<ServerResponsePayload> unsubscribed =
        loadHeaderHandler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER);

    assertNotNull(unsubscribed);

    verify(loadSupplier, never()).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, never()).doFinally();
  }

  @Test
  public void test_UnsubscribedFlux_doesNotTouchLoadSupplier() {
    Flux<ServerResponsePayload> unsubscribed =
        loadHeaderHandler.singleRequestStreamingResponse(PAYLOAD_DEFAULT_HEADER);

    assertNotNull(unsubscribed);

    verify(loadSupplier, never()).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, never()).doFinally();
  }

  @Test
  public void test_SynchronousDelegateThrow_doesNotLeakLoad() {
    OutstandingRequestLoadSupplier supplier = new OutstandingRequestLoadSupplier();
    LoadHeaderRpcServerHandler handler =
        new LoadHeaderRpcServerHandler(rpcServerHandler, counterProvider, supplier);

    when(rpcServerHandler.singleRequestSingleResponse(any(ServerRequestPayload.class)))
        .thenThrow(new RuntimeException("sync-boom"));

    StepVerifier.create(handler.singleRequestSingleResponse(PAYLOAD_DEFAULT_HEADER))
        .expectErrorMessage("sync-boom")
        .verify();

    assertEquals(0L, supplier.getLoad());
  }

  @Test
  public void test_SynchronousStreamingDelegateThrow_doesNotLeakLoad() {
    OutstandingRequestLoadSupplier supplier = new OutstandingRequestLoadSupplier();
    LoadHeaderRpcServerHandler handler =
        new LoadHeaderRpcServerHandler(rpcServerHandler, counterProvider, supplier);

    when(rpcServerHandler.singleRequestStreamingResponse(any(ServerRequestPayload.class)))
        .thenThrow(new RuntimeException("sync-boom"));

    StepVerifier.create(handler.singleRequestStreamingResponse(PAYLOAD_DEFAULT_HEADER))
        .expectErrorMessage("sync-boom")
        .verify();

    assertEquals(0L, supplier.getLoad());
  }

  @Test
  public void test_StreamingNoLoadHeader_tracksWithoutStamping() {
    ServerResponsePayload element = ServerResponsePayload.create(out -> {}, null, null, true);

    TestPublisher<ServerResponsePayload> publisher = TestPublisher.create();

    when(rpcServerHandler.singleRequestStreamingResponse(any(ServerRequestPayload.class)))
        .thenReturn(publisher.flux());

    StepVerifier.create(loadHeaderHandler.singleRequestStreamingResponse(PAYLOAD_NO_HEADER))
        .then(
            () -> {
              publisher.next(element);
              publisher.complete();
            })
        .assertNext(response -> assertNull(response.getResponseRpcMetadata()))
        .verifyComplete();

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, never()).getLoad();
    verify(loadSupplier, times(1)).doFinally();

    verifyNoInteractions(counterProvider);
  }

  @Test
  public void test_StreamingSingleRequest_releasesSupplierAtInitialFrame() {
    Long expectedLoad = RandomUtils.nextLong();
    when(loadSupplier.getLoad()).thenReturn(expectedLoad);

    ServerResponsePayload initial =
        ServerResponsePayload.create(out -> {}, ResponseRpcMetadata.defaultInstance(), null, true);

    ServerResponsePayload element = ServerResponsePayload.create(out -> {}, null, null, true);

    TestPublisher<ServerResponsePayload> publisher = TestPublisher.create();

    when(rpcServerHandler.singleRequestStreamingResponse(any(ServerRequestPayload.class)))
        .thenReturn(publisher.flux());

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder().setLoadMetric("default").build();

    ServerRequestPayload payload =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    StepVerifier.create(loadHeaderHandler.singleRequestStreamingResponse(payload))
        .then(() -> publisher.next(initial))
        .assertNext(
            response -> {
              assertEquals(expectedLoad, response.getResponseRpcMetadata().getLoad());
              assertOtherMetadataHasNoKey(response, "load");

              verify(loadSupplier, times(1)).doFinally();
            })
        .then(
            () -> {
              publisher.next(element);
              publisher.complete();
            })
        .assertNext(response -> assertNull(response.getResponseRpcMetadata()))
        .verifyComplete();

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_StreamingBidi_releasesSupplierAtInitialFrame() {
    Long expectedLoad = RandomUtils.nextLong();
    when(loadSupplier.getLoad()).thenReturn(expectedLoad);

    ServerResponsePayload initial =
        ServerResponsePayload.create(out -> {}, ResponseRpcMetadata.defaultInstance(), null, true);

    ServerResponsePayload element = ServerResponsePayload.create(out -> {}, null, null, true);

    TestPublisher<ServerResponsePayload> publisher = TestPublisher.create();

    when(rpcServerHandler.streamingRequestStreamingResponse(any(), any()))
        .thenReturn(publisher.flux());

    RequestRpcMetadata rpcMetadata =
        new RequestRpcMetadata.Builder().setLoadMetric("default").build();

    ServerRequestPayload request =
        ServerRequestPayload.create(null, rpcMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    StepVerifier.create(
            loadHeaderHandler.streamingRequestStreamingResponse(request, Mono.just(request)))
        .then(() -> publisher.next(initial))
        .assertNext(
            response -> {
              assertEquals(expectedLoad, response.getResponseRpcMetadata().getLoad());

              verify(loadSupplier, times(1)).doFinally();
            })
        .then(
            () -> {
              publisher.next(element);
              publisher.complete();
            })
        .assertNext(response -> assertNull(response.getResponseRpcMetadata()))
        .verifyComplete();

    verify(loadSupplier, times(1)).onRequest();
    verify(loadSupplier, times(1)).getLoad();
    verify(loadSupplier, times(1)).doFinally();
  }

  @Test
  public void test_MonitoringMethodDoesNotStartFirstRequestServed() {
    when(loadSupplier.getLoad()).thenReturn(5L);

    RequestRpcMetadata monitoringMetadata =
        new RequestRpcMetadata.Builder().setName("getStatus").setLoadMetric("default").build();

    ServerRequestPayload monitoringPayload =
        ServerRequestPayload.create(
            null, monitoringMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    RequestRpcMetadata realMetadata =
        new RequestRpcMetadata.Builder().setName("myMethod").setLoadMetric("default").build();

    ServerRequestPayload realPayload =
        ServerRequestPayload.create(null, realMetadata, PAYLOAD_NO_HEADER.getRequestContext(), 1);

    ServerResponsePayload monitoringResponse =
        loadHeaderHandler.singleRequestSingleResponse(monitoringPayload).block();

    ServerResponsePayload realResponse =
        loadHeaderHandler.singleRequestSingleResponse(realPayload).block();

    assertNotNull(monitoringResponse.getResponseRpcMetadata().getLoad());
    assertNull(monitoringResponse.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());
    assertNotNull(realResponse.getResponseRpcMetadata().getFirstRequestServedUnixTimeSec());
  }
}
