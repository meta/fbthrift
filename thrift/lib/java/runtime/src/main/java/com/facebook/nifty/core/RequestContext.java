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

package com.facebook.nifty.core;

import com.facebook.thrift.util.RequestContextUtil;
import java.time.Duration;
import java.util.Iterator;
import java.util.Map;
import java.util.Optional;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

public interface RequestContext {
  String REQUEST_CONTEXT_KEY = "ThriftRequestContext";
  String CLIENT_TIMEOUT_HEADER_KEY = "client_timeout";
  String CLIENT_ID_HEADER_KEY = "client_id";
  String SERVICE_TRACE_META_HEADER_KEY = "service_trace_meta";
  String TENANT_ID_HEADER_KEY = "tenant_id";
  String SRC_SERVICE_ID_HEADER_KEY = "src_service_id";

  ConnectionContext getConnectionContext();

  void setContextData(String key, Object val);

  Object getContextData(String key);

  void clearContextData(String key);

  Iterator<Map.Entry<String, Object>> contextDataIterator();

  Map<String, String> getRequestHeader();

  void setResponseHeader(String key, String value);

  default Duration getClientTimeout() {
    Map<String, String> headers = getRequestHeader();

    if (headers == null) {
      return null;
    }

    return RequestContextUtil.getDurationFromString(headers.get(CLIENT_TIMEOUT_HEADER_KEY));
  }

  default Optional<String> getClientId() {
    Map<String, String> headers = getRequestHeader();

    if (headers == null) {
      return Optional.empty();
    }

    return Optional.ofNullable(headers.get(CLIENT_ID_HEADER_KEY));
  }

  default Optional<String> getServiceTraceMeta() {
    Map<String, String> headers = getRequestHeader();

    if (headers == null) {
      return Optional.empty();
    }

    return Optional.ofNullable(headers.get(SERVICE_TRACE_META_HEADER_KEY));
  }

  default Optional<String> getTenantId() {
    Map<String, String> headers = getRequestHeader();

    if (headers == null) {
      return Optional.empty();
    }

    return Optional.ofNullable(headers.get(TENANT_ID_HEADER_KEY));
  }

  default Optional<String> getSourceServiceId() {
    Map<String, String> headers = getRequestHeader();

    if (headers == null) {
      return Optional.empty();
    }

    return Optional.ofNullable(headers.get(SRC_SERVICE_ID_HEADER_KEY));
  }

  static Optional<RequestContext> tryContextView(ContextView contextView) {
    return contextView.getOrEmpty(REQUEST_CONTEXT_KEY);
  }

  static RequestContext fromContextView(ContextView contextView) {
    return contextView.get(REQUEST_CONTEXT_KEY);
  }

  /**
   * Masks the key for a null {@code requestContext} rather than leaving whatever an enclosing
   * subscriber context carried: a dispatch with nothing to propagate must read as "no context", or
   * it answers with the metadata of an unrelated request that shares the subscriber context.
   */
  static Context toContext(Context context, RequestContext requestContext) {
    return requestContext == null
        ? context.delete(REQUEST_CONTEXT_KEY)
        : context.put(REQUEST_CONTEXT_KEY, requestContext);
  }
}
