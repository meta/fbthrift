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

#include <thrift/lib/cpp2/transport/http2/common/H2Channel.h>

#include <exception>
#include <stdexcept>

#include <glog/logging.h>

#include <folly/Conv.h>
#include <folly/Range.h>
#include <folly/String.h>
#include <folly/base64.h>
#include <proxygen/lib/http/codec/CodecUtil.h>
#include <proxygen/lib/http/session/HTTPTransaction.h>
#include <proxygen/lib/utils/UtilInl.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/protocol/TProtocolException.h>
#include <thrift/lib/cpp/transport/THeader.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/server/Cpp2ConnContext.h>
#include <thrift/lib/cpp2/server/Cpp2Worker.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/transport/core/EnvelopeUtil.h>
#include <thrift/lib/cpp2/transport/core/RpcMetadataUtil.h>

#include <string_view>

namespace {
// TODO: Replace `encode_<base64url(name)>` with encode_thrift_header, and add
// that header to proxygen/lib/http/HTTPCommonHeaders.txt
// encode_c2vydmljzxjvdxrlcjpob3bfcgf0aa = "servicerouter:hop_path"
//
// That header is no longer in the common list, so it arrives as
// HTTP_HEADER_OTHER and is caught by the "encode_" name prefix like every
// other encoded header.
bool isEncodeHeader(proxygen::HTTPHeaderCode code, const std::string& key) {
  return (
      code == proxygen::HTTP_HEADER_OTHER &&
      folly::StringPiece(key).startsWith("encode_"));
}

// Not in the common header list, so addressed by name.
constexpr std::string_view kThriftPriority{"thrift_priority"};
} // namespace

namespace apache::thrift {

namespace detail {
THRIFT_PLUGGABLE_FUNC_REGISTER(
    void,
    handleFrameworkMetadataHTTPHeader,
    const transport::THeader::StringToStringMap&,
    RequestRpcMetadata*) {}
} // namespace detail

using proxygen::HTTPMessage;
using std::string;
using namespace std::string_view_literals;

namespace {

bool renameHeader(
    transport::THeader::StringToStringMap& headers,
    std::string_view from,
    std::string_view to) {
  std::string value;
  if (!headers.eraseInto(
          from, [&](auto&& /* key */, auto&& v) { value = std::move(v); })) {
    return false;
  }
  headers.try_emplace(to, std::move(value));
  return true;
}

void preprocessExceptionHeaders(ResponseRpcMetadata& metadata) {
  auto otherMetadataRef = metadata.otherMetadata();
  if (!otherMetadataRef) {
    return;
  }
  auto& otherMetadata = *otherMetadataRef;
  const bool isProxied = (bool)metadata.proxiedPayloadMetadata();

  if (auto typeIt =
          otherMetadata.find(apache::thrift::detail::kHeaderAnyexType);
      typeIt != otherMetadata.end() &&
      typeIt->second == "facebook.com/servicerouter/ServiceRouterError") {
    std::string anyex;
    if (otherMetadata.eraseInto(
            apache::thrift::detail::kHeaderAnyex,
            [&](auto&& /* key */, auto&& value) {
              anyex = std::move(value);
            })) {
      otherMetadata.erase(apache::thrift::detail::kHeaderAnyexType);
      otherMetadata.try_emplace(
          isProxied ? "servicerouter:sr_error"sv
                    : "servicerouter:sr_internal_error"sv,
          std::move(anyex));
    }
  }

  if (!isProxied) {
    return;
  }

  if (renameHeader(
          otherMetadata,
          apache::thrift::detail::kHeaderUex,
          apache::thrift::detail::kHeaderProxiedUex)) {
    renameHeader(
        otherMetadata,
        apache::thrift::detail::kHeaderUexw,
        apache::thrift::detail::kHeaderProxiedUexw);
  }

  renameHeader(
      otherMetadata,
      apache::thrift::detail::kHeaderEx,
      apache::thrift::detail::kHeaderProxiedEx);
}

} // namespace

void H2Channel::encodeHeaders(
    const transport::THeader::StringToStringMap& source,
    HTTPMessage& dest) noexcept {
  auto& msgHeaders = dest.getHeaders();
  for (auto it = source.begin(); it != source.end(); ++it) {
    // Keys in Thrift may not comply with HTTP key format requirements.
    // The following algorithm is implemented at multiple locations and
    // should be kept in sync.
    //
    // If the key does not contain a ":", we assume it is compliant
    // and we use the key and value as is.  In case such a key is not
    // compliant, things will break.
    //
    // If it contains a ":", we encode both the key and the value.  We
    // add a prefix tag ("encode_") to the and encode both the key and
    // the value into the value.
    std::string headerNameLowercase(it->first);
    folly::toLowerAscii(headerNameLowercase);
    if (!proxygen::CodecUtil::validateHeaderName(
            folly::ByteRange(folly::StringPiece(headerNameLowercase)),
            proxygen::CodecUtil::HEADER_NAME_STRICT) ||
        !proxygen::CodecUtil::validateHeaderValue(
            folly::ByteRange(folly::StringPiece(it->second)),
            proxygen::CodecUtil::CtlEscapeMode::STRICT)) {
      auto name = folly::base64URLEncode(it->first);
      auto value = folly::base64URLEncode(it->second);
      msgHeaders.set(
          folly::to<std::string>("encode_", name),
          folly::to<std::string>(name, "_", value));
    } else {
      msgHeaders.set(it->first, it->second);
    }
  }
}

void H2Channel::decodeHeaders(
    const HTTPMessage& source,
    transport::THeader::StringToStringMap& dest,
    RequestRpcMetadata* metadata) noexcept {
  auto decodeAndCopyKeyValue = [&](proxygen::HTTPHeaderCode code,
                                   const string& key,
                                   const string& val) {
    if (code == proxygen::HTTP_HEADER_HOST ||
        code == proxygen::HTTP_HEADER_USER_AGENT ||
        code == proxygen::HTTP_HEADER_CONTENT_TYPE) {
      // These headers are not part of thrift metadata
      return;
    }
    if (metadata && handleThriftMetadata(metadata, code, key, val)) {
      return;
    }
    if (isEncodeHeader(code, key)) {
      // This decodes key-value pairs that have been encoded using
      // encodeHeaders() or equivalent methods.  If the key starts with
      // "encode_", the value is split at the underscore and then the
      // key and value are decoded from there.  The key is not used
      // because it will get converted to lowercase and therefore the
      // original key cannot be recovered.
      auto us = val.find('_');
      if (us != string::npos) {
        std::string decodedKey;
        std::string decodedVal;
        try {
          decodedKey = folly::base64URLDecode(std::string_view(val.data(), us));
          decodedVal = folly::base64URLDecode(
              std::string_view(val.data() + us + 1, val.length() - us - 1));
        } catch (...) {
          // Code previously used proxygen::Base64::urlDecode which converted
          // exceptions to empty string.  Preserving that behavior.
        }
        dest.emplace(std::move(decodedKey), std::move(decodedVal));
        return;
      }
      LOG(ERROR) << "Encoded value does not contain '_'; preserving original";
    } else if (code != proxygen::HTTP_HEADER_OTHER) {
      DCHECK(!folly::StringPiece(key).startsWith("encode_"));
    }
    dest.emplace(key, val);
  };
  source.getHeaders().forEachWithCode(decodeAndCopyKeyValue);
}

bool H2Channel::handleThriftMetadata(
    RequestRpcMetadata* metadata,
    proxygen::HTTPHeaderCode code,
    const std::string& key,
    const std::string& value) noexcept {
  if (code == proxygen::HTTP_HEADER_RPCKIND) {
    auto parsed = folly::tryTo<int32_t>(value);
    if (!parsed) {
      LOG(INFO) << "Bad Request Kind " << value;
      return false;
    }
    metadata->kind() = static_cast<RpcKind>(*parsed);
    return true;
  } else if (code == proxygen::HTTP_HEADER_QUEUE_TIMEOUT) {
    auto parsed = folly::tryTo<int64_t>(value);
    if (!parsed) {
      LOG(INFO) << "Bad client timeout " << value;
      return false;
    }
    metadata->queueTimeoutMs() = *parsed;
    return true;
  } else if (
      code == proxygen::HTTP_HEADER_OTHER &&
      proxygen::caseInsensitiveEqual(key, kThriftPriority)) {
    auto parsed = folly::tryTo<int32_t>(value);
    if (!parsed) {
      LOG(INFO) << "Bad method priority " << value;
      return false;
    }
    auto pr = static_cast<RpcPriority>(*parsed);
    if (pr >= RpcPriority::N_PRIORITIES) {
      LOG(INFO) << "Too large value for method priority " << value;
      return false;
    }
    metadata->priority() = pr;
    return true;
  } else if (code == proxygen::HTTP_HEADER_CLIENT_TIMEOUT) {
    auto parsed = folly::tryTo<int64_t>(value);
    if (!parsed) {
      LOG(INFO) << "Bad client timeout " << value;
      return false;
    }
    metadata->clientTimeoutMs() = *parsed;
    return true;
  }
  return false;
}

folly::Expected<H2Channel::DecodedRequest, H2Channel::RequestError>
H2Channel::decodeRequest(
    const HTTPMessage& headers, std::unique_ptr<folly::IOBuf> body) noexcept {
  if (!body) {
    return folly::makeUnexpected(RequestError{"Proxygen stream has no body"});
  }
  DecodedRequest request;
  auto& metadata = request.metadata;
  {
    auto envelopeAndRequest =
        EnvelopeUtil::stripRequestEnvelope(std::move(body));
    if (!envelopeAndRequest) {
      return folly::makeUnexpected(
          RequestError{"Invalid envelope: see logs for error"});
    }
    metadata.name() = envelopeAndRequest->first.methodName;
    const auto protocolId = envelopeAndRequest->first.protocolId;
    if (protocolId == protocol::T_BINARY_PROTOCOL) {
      metadata.protocol() = ProtocolId::BINARY;
    } else if (protocolId == protocol::T_COMPACT_PROTOCOL) {
      metadata.protocol() = ProtocolId::COMPACT;
    } else {
      return folly::makeUnexpected(
          RequestError{
              folly::to<std::string>(
                  "Unsupported protocol: ", static_cast<int>(protocolId)),
              ProtocolId::COMPACT,
              envelopeAndRequest->first.methodName});
    }
    request.payload = std::move(envelopeAndRequest->second);
  }
  // Default Single Request Single Response
  metadata.kind() = RpcKind::SINGLE_REQUEST_SINGLE_RESPONSE;
  try {
    extractHeaderInfo(headers, &metadata);
  } catch (const std::exception& ex) {
    return folly::makeUnexpected(
        RequestError{
            folly::to<std::string>("Invalid request headers: ", ex.what()),
            *metadata.protocol(),
            std::string(metadata.name()->view())});
  }
  return request;
}

void H2Channel::extractHeaderInfo(
    const HTTPMessage& message, RequestRpcMetadata* metadata) {
  transport::THeader::StringToStringMap headers;
  decodeHeaders(message, headers, metadata);
  detail::handleFrameworkMetadataHTTPHeader(headers, metadata);
  // Request processing reads the buffer whenever the field is set.
  if (auto frameworkMetadata = metadata->frameworkMetadata();
      frameworkMetadata &&
      (!*frameworkMetadata || (*frameworkMetadata)->empty())) {
    throw std::invalid_argument("Empty framework metadata");
  }

  if (const auto& loadIt = headers.find(transport::THeader::QUERY_LOAD_HEADER);
      loadIt != headers.end()) {
    metadata->loadMetric() = loadIt->second;
  }

  if (const auto& secLoadIt =
          headers.find(transport::THeader::QUERY_SECONDARY_LOAD_HEADER);
      secLoadIt != headers.end()) {
    metadata->secondaryLoadMetric() = secLoadIt->second;
  }

  if (const auto& grLoadIt =
          headers.find(transport::THeader::QUERY_GLOBAL_ROUTING_LOAD_HEADER);
      grLoadIt != headers.end()) {
    metadata->grLoadMetric() = grLoadIt->second;
  }

  if (const auto& grSecondaryLoadIt = headers.find(
          transport::THeader::QUERY_GLOBAL_ROUTING_SECONDARY_LOAD_HEADER);
      grSecondaryLoadIt != headers.end()) {
    metadata->grSecondaryLoadMetric() = grSecondaryLoadIt->second;
  }

  if (const auto& grHealthIt =
          headers.find(transport::THeader::QUERY_GLOBAL_ROUTING_HEALTH_HEADER);
      grHealthIt != headers.end()) {
    metadata->grHealthMetric() = grHealthIt->second;
  }

  if (!headers.empty()) {
    metadata->otherMetadata() = std::move(headers);
  }
}

std::unique_ptr<Cpp2ConnContext> H2Channel::makeConnContext(
    const HTTPMessage& headers,
    proxygen::HTTPTransaction* txn,
    Cpp2Worker& worker) {
  const folly::AsyncTransport* transport =
      txn ? txn->getTransport().getUnderlyingTransport() : nullptr;
  DCHECK(worker.getEventBase()->inRunningEventBaseThread());
  auto connContext = std::make_unique<Cpp2ConnContext>(
      &headers.getClientAddress(),
      transport,
      nullptr,
      nullptr,
      nullptr,
      &worker,
      worker.getServer()->getServiceInterceptors().size());
  connContext->setTransportType(Cpp2ConnContext::TransportType::HTTP2);
  return connContext;
}

std::unique_ptr<folly::IOBuf> H2Channel::serializeErrorResponse(
    const string& message, ProtocolId protoId, const string& name) noexcept {
  TApplicationException tae(message);
  auto proto = static_cast<int16_t>(protoId);
  try {
    return serializeError</*includeEnvelope=*/true>(proto, tae, name, 0);
  } catch (const TProtocolException& pe) {
    // Should never happen.  Log an error and return an empty
    // payload.
    LOG(ERROR) << "serializeError failed. type=" << pe.getType()
               << " what()=" << pe.what();
    return nullptr;
  }
}

HTTPMessage H2Channel::makeResponseMessage(
    ResponseRpcMetadata&& metadata) noexcept {
  preprocessExceptionHeaders(metadata);
  HTTPMessage msg;
  msg.setStatusCode(200);

  if (auto load = metadata.load()) {
    metadata.otherMetadata().ensure().emplace(
        transport::THeader::QUERY_LOAD_HEADER, folly::to<std::string>(*load));
  }

  if (auto load = metadata.secondaryLoad()) {
    metadata.otherMetadata().ensure().emplace(
        transport::THeader::QUERY_SECONDARY_LOAD_HEADER,
        folly::to<std::string>(*load));
  }

  if (auto grLoad = metadata.grLoad()) {
    metadata.otherMetadata().ensure().emplace(
        transport::THeader::QUERY_GLOBAL_ROUTING_LOAD_HEADER,
        folly::to<std::string>(*grLoad));
  }

  if (auto grSecondaryLoad = metadata.grSecondaryLoad()) {
    metadata.otherMetadata().ensure().emplace(
        transport::THeader::QUERY_GLOBAL_ROUTING_SECONDARY_LOAD_HEADER,
        folly::to<std::string>(*grSecondaryLoad));
  }

  if (auto grHealth = metadata.grHealth()) {
    metadata.otherMetadata().ensure().emplace(
        transport::THeader::QUERY_GLOBAL_ROUTING_HEALTH_HEADER,
        folly::to<std::string>(*grHealth));
  }

  if (auto firstRequestServedUnixTimeSec =
          metadata.firstRequestServedUnixTimeSec()) {
    metadata.otherMetadata().ensure().emplace(
        transport::THeader::FIRST_REQUEST_SERVED_UNIX_TIME_SEC_HEADER,
        folly::to<std::string>(*firstRequestServedUnixTimeSec));
  }

  if (auto otherMetadata = metadata.otherMetadata()) {
    encodeHeaders(*otherMetadata, msg);
  }
  return msg;
}

void H2Channel::sendResponse(
    proxygen::HTTPTransaction& txn,
    ResponseRpcMetadata&& metadata,
    std::unique_ptr<folly::IOBuf> payload) noexcept {
  auto msg = makeResponseMessage(std::move(metadata));
  if (payload) {
    txn.sendHeaders(msg);
    txn.sendBody(std::move(payload));
    txn.sendEOM();
  } else {
    txn.sendHeadersWithEOM(msg);
  }
}

} // namespace apache::thrift
