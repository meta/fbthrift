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

package com.facebook.thrift.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.facebook.nifty.core.RequestContext;
import java.time.Duration;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.thrift.RequestRpcMetadata;
import org.junit.jupiter.api.Test;

public class RocketRequestContextTest {

  @Test
  public void testTypedAccessorsReadFromMetadataWithoutPollutingHeaders() {
    RequestRpcMetadata metadata =
        new RequestRpcMetadata.Builder()
            .setClientId("presto-batch")
            .setServiceTraceMeta("trace-meta")
            .setTenantId("tenant-a")
            .setClientTimeoutMs(2500)
            .setOtherMetadata(Collections.singletonMap("custom", "val"))
            .build();

    RequestContext context = new RocketRequestContext(metadata, null, "mldp/dpp_worker");

    assertEquals(Optional.of("presto-batch"), context.getClientId());
    assertEquals(Optional.of("trace-meta"), context.getServiceTraceMeta());
    assertEquals(Optional.of("tenant-a"), context.getTenantId());
    assertEquals(Optional.of("mldp/dpp_worker"), context.getSourceServiceId());
    assertEquals(Duration.ofMillis(2500), context.getClientTimeout());
    assertEquals("val", context.getRequestHeader().get("custom"));
    assertFalse(context.getRequestHeader().containsKey(RequestContext.CLIENT_ID_HEADER_KEY));
    assertFalse(context.getRequestHeader().containsKey(RequestContext.SRC_SERVICE_ID_HEADER_KEY));
  }

  @Test
  public void testMetadataFieldsTakePrecedenceOverOtherMetadata() {
    Map<String, String> otherMetadata = new HashMap<>();
    otherMetadata.put(RequestContext.CLIENT_ID_HEADER_KEY, "legacy-client");
    otherMetadata.put(RequestContext.SERVICE_TRACE_META_HEADER_KEY, "legacy-trace");
    otherMetadata.put(RequestContext.TENANT_ID_HEADER_KEY, "legacy-tenant");
    otherMetadata.put(RequestContext.CLIENT_TIMEOUT_HEADER_KEY, "100");

    RequestRpcMetadata metadata =
        new RequestRpcMetadata.Builder()
            .setClientId("typed-client")
            .setServiceTraceMeta("typed-trace")
            .setTenantId("typed-tenant")
            .setClientTimeoutMs(900)
            .setOtherMetadata(otherMetadata)
            .build();

    RequestContext context = new RocketRequestContext(metadata, null);

    assertEquals(Optional.of("typed-client"), context.getClientId());
    assertEquals(Optional.of("typed-trace"), context.getServiceTraceMeta());
    assertEquals(Optional.of("typed-tenant"), context.getTenantId());
    assertEquals(Duration.ofMillis(900), context.getClientTimeout());
  }

  @Test
  public void testFallbackToOtherMetadataWhenTypedFieldsAbsent() {
    Map<String, String> otherMetadata = new HashMap<>();
    otherMetadata.put(RequestContext.CLIENT_ID_HEADER_KEY, "header-client");
    otherMetadata.put(RequestContext.SERVICE_TRACE_META_HEADER_KEY, "header-trace");
    otherMetadata.put(RequestContext.TENANT_ID_HEADER_KEY, "header-tenant");
    otherMetadata.put(RequestContext.SRC_SERVICE_ID_HEADER_KEY, "proxy/origin");
    otherMetadata.put(RequestContext.CLIENT_TIMEOUT_HEADER_KEY, "400");

    RequestRpcMetadata metadata =
        new RequestRpcMetadata.Builder().setOtherMetadata(otherMetadata).build();

    RequestContext context = new RocketRequestContext(metadata, null, "srproxy/host");

    assertEquals(Optional.of("header-client"), context.getClientId());
    assertEquals(Optional.of("header-trace"), context.getServiceTraceMeta());
    assertEquals(Optional.of("header-tenant"), context.getTenantId());
    assertEquals(Optional.of("proxy/origin"), context.getSourceServiceId());
    assertEquals(Duration.ofMillis(400), context.getClientTimeout());
  }

  @Test
  public void testNonPositiveClientTimeoutFallsBackToHeaderOrNull() {
    RequestRpcMetadata zeroTimeout = new RequestRpcMetadata.Builder().setClientTimeoutMs(0).build();
    RequestRpcMetadata negativeTimeout =
        new RequestRpcMetadata.Builder()
            .setClientTimeoutMs(-1)
            .setOtherMetadata(
                Collections.singletonMap(RequestContext.CLIENT_TIMEOUT_HEADER_KEY, "750"))
            .build();

    RequestContext zeroContext = new RocketRequestContext(zeroTimeout, null);
    RequestContext negativeContext = new RocketRequestContext(negativeTimeout, null);

    assertNull(zeroContext.getClientTimeout());
    assertEquals(Duration.ofMillis(750), negativeContext.getClientTimeout());
  }

  @Test
  public void testResponseHeadersAreAllocatedLazily() {
    RequestRpcMetadata metadata = new RequestRpcMetadata.Builder().build();
    RocketRequestContext context = new RocketRequestContext(metadata, null);

    assertSame(Collections.emptyMap(), context.getResponseHeaders());

    context.setResponseHeader("trace-reply", "abc");

    assertEquals("abc", context.getResponseHeaders().get("trace-reply"));
  }

  @Test
  public void testEmptyMetadataReturnsEmptyValues() {
    RequestRpcMetadata metadata = new RequestRpcMetadata.Builder().build();

    RequestContext context = new RocketRequestContext(metadata, null);

    assertTrue(context.getRequestHeader().isEmpty());
    assertEquals(Optional.empty(), context.getClientId());
    assertEquals(Optional.empty(), context.getServiceTraceMeta());
    assertEquals(Optional.empty(), context.getTenantId());
    assertEquals(Optional.empty(), context.getSourceServiceId());
    assertNull(context.getClientTimeout());
  }
}
