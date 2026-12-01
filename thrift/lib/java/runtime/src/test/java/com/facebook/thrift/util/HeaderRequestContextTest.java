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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.facebook.nifty.core.RequestContext;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Test;

public class HeaderRequestContextTest {

  @Test
  public void testTypedAccessorsReadFromHeaders() {
    Map<String, String> headers = new HashMap<>();
    headers.put(RequestContext.CLIENT_ID_HEADER_KEY, "presto-batch");
    headers.put(RequestContext.SERVICE_TRACE_META_HEADER_KEY, "trace-meta");
    headers.put(RequestContext.TENANT_ID_HEADER_KEY, "tenant-a");
    headers.put(RequestContext.SRC_SERVICE_ID_HEADER_KEY, "mldp/dpp_worker");
    headers.put(RequestContext.CLIENT_TIMEOUT_HEADER_KEY, "1500");

    RequestContext context = new HeaderRequestContext(headers, null);

    assertEquals(Optional.of("presto-batch"), context.getClientId());
    assertEquals(Optional.of("trace-meta"), context.getServiceTraceMeta());
    assertEquals(Optional.of("tenant-a"), context.getTenantId());
    assertEquals(Optional.of("mldp/dpp_worker"), context.getSourceServiceId());
    assertEquals(Duration.ofMillis(1500), context.getClientTimeout());
  }

  @Test
  public void testNullHeadersReturnEmptyValues() {
    RequestContext context = new HeaderRequestContext(null, null);

    assertTrue(context.getRequestHeader().isEmpty());
    assertEquals(Optional.empty(), context.getClientId());
    assertEquals(Optional.empty(), context.getServiceTraceMeta());
    assertEquals(Optional.empty(), context.getTenantId());
    assertEquals(Optional.empty(), context.getSourceServiceId());
    assertNull(context.getClientTimeout());
  }
}
