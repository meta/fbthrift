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

import com.facebook.nifty.core.ConnectionContext;
import com.facebook.nifty.core.RequestContext;
import io.netty.util.internal.PlatformDependent;
import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.thrift.RequestRpcMetadata;

public class RocketRequestContext implements RequestContext {
  private final Map<String, Object> data;
  private final Map<String, String> requestHeaders;
  private final ConnectionContext connectionContext;
  private final String clientId;
  private final String serviceTraceMeta;
  private final String tenantId;
  private final Integer clientTimeoutMs;
  private final String setupSourceServiceId;
  private volatile Map<String, String> responseHeaders;

  public RocketRequestContext(RequestRpcMetadata metadata, ConnectionContext connectionContext) {
    this(metadata, connectionContext, null);
  }

  public RocketRequestContext(
      RequestRpcMetadata metadata,
      ConnectionContext connectionContext,
      String setupSourceServiceId) {
    Objects.requireNonNull(metadata, "metadata");

    Map<String, String> otherMetadata = metadata.getOtherMetadata();

    this.data = PlatformDependent.newConcurrentHashMap();
    this.requestHeaders = otherMetadata == null ? Collections.emptyMap() : otherMetadata;
    this.connectionContext = connectionContext;
    this.clientId = metadata.getClientId();
    this.serviceTraceMeta = metadata.getServiceTraceMeta();
    this.tenantId = metadata.getTenantId();
    this.clientTimeoutMs = metadata.getClientTimeoutMs();
    this.setupSourceServiceId = setupSourceServiceId;
  }

  @Override
  public ConnectionContext getConnectionContext() {
    return connectionContext;
  }

  @Override
  public void setContextData(String key, Object val) {
    Objects.requireNonNull(key, "context data key is null");
    data.put(key, val);
  }

  @Override
  public Object getContextData(String key) {
    Objects.requireNonNull(key, "context data key is null");
    return data.get(key);
  }

  @Override
  public void clearContextData(String key) {
    Objects.requireNonNull(key, "context data key is null");
    data.remove(key);
  }

  @Override
  public Iterator<Map.Entry<String, Object>> contextDataIterator() {
    return Collections.unmodifiableSet(data.entrySet()).iterator();
  }

  @Override
  public Map<String, String> getRequestHeader() {
    return requestHeaders;
  }

  @Override
  public void setResponseHeader(String key, String value) {
    Map<String, String> map = responseHeaders;

    if (map == null) {
      synchronized (this) {
        map = responseHeaders;

        if (map == null) {
          map = PlatformDependent.newConcurrentHashMap();
          responseHeaders = map;
        }
      }
    }

    map.put(key, value);
  }

  public Map<String, String> getResponseHeaders() {
    Map<String, String> map = responseHeaders;
    return map == null ? Collections.emptyMap() : map;
  }

  @Override
  public Optional<String> getClientId() {
    if (clientId != null) {
      return Optional.of(clientId);
    }

    return RequestContext.super.getClientId();
  }

  @Override
  public Optional<String> getServiceTraceMeta() {
    if (serviceTraceMeta != null) {
      return Optional.of(serviceTraceMeta);
    }

    return RequestContext.super.getServiceTraceMeta();
  }

  @Override
  public Optional<String> getTenantId() {
    if (tenantId != null) {
      return Optional.of(tenantId);
    }

    return RequestContext.super.getTenantId();
  }

  @Override
  public Optional<String> getSourceServiceId() {
    Optional<String> headerValue = RequestContext.super.getSourceServiceId();

    if (headerValue.isPresent()) {
      return headerValue;
    }

    return Optional.ofNullable(setupSourceServiceId);
  }

  @Override
  public Duration getClientTimeout() {
    if (clientTimeoutMs != null && clientTimeoutMs > 0) {
      return Duration.ofMillis(clientTimeoutMs);
    }

    return RequestContext.super.getClientTimeout();
  }
}
