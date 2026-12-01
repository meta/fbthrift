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

// A client built from an IDL that predates a server's newly declared exception
// skips the unknown exception field in the result struct. These tests pin what
// the C++ client then reports over Rocket, with the
// thrift_client_error_on_unknown_declared_exception flag on and off.

#include <gtest/gtest.h>

#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Promise.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/Flags.h>
#include <thrift/lib/cpp2/test/gen-cpp2/NewExceptionService.h>
#include <thrift/lib/cpp2/test/gen-cpp2/OldExceptionService.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

THRIFT_FLAG_DECLARE_bool(thrift_client_error_on_unknown_declared_exception);

namespace apache::thrift::test {

namespace {

constexpr std::string_view kMessage = "thrown by the new server";
constexpr std::string_view kUnknownDeclaredExceptionMessage =
    "failed: unknown declared exception "
    "apache::thrift::test::AddedException: thrown by the new server";

AddedException makeAddedException() {
  AddedException ex;
  ex.message() = kMessage;
  return ex;
}

class NewExceptionHandler : public ServiceHandler<NewExceptionService> {
 public:
  void voidMethod() override { throw makeAddedException(); }
  int32_t valueMethod() override { throw makeAddedException(); }
  ServerStream<int32_t> streamMethod() override { throw makeAddedException(); }
};

class SucceedingHandler : public ServiceHandler<NewExceptionService> {
 public:
  void voidMethod() override {}
  int32_t valueMethod() override { return 42; }
};

template <typename F>
void expectApplicationException(
    F&& call,
    TApplicationException::TApplicationExceptionType type,
    std::string_view message) {
  try {
    std::forward<F>(call)();
    ADD_FAILURE() << "Expected TApplicationException";
  } catch (const TApplicationException& ex) {
    EXPECT_EQ(ex.getType(), type);
    EXPECT_EQ(ex.getMessage(), message);
  }
}

template <typename F>
void expectUnknownDeclaredException(F&& call) {
  expectApplicationException(
      std::forward<F>(call),
      TApplicationException::MISSING_RESULT,
      kUnknownDeclaredExceptionMessage);
}

class UnknownDeclaredExceptionTest : public ::testing::Test {
 protected:
  ScopedServerInterfaceThread runner_{std::make_shared<NewExceptionHandler>()};
};

class UnknownDeclaredExceptionFlagOffTest
    : public UnknownDeclaredExceptionTest {
 protected:
  UnknownDeclaredExceptionFlagOffTest() {
    THRIFT_FLAG_SET_MOCK(
        thrift_client_error_on_unknown_declared_exception, false);
  }
  ~UnknownDeclaredExceptionFlagOffTest() override {
    THRIFT_FLAG_UNMOCK(thrift_client_error_on_unknown_declared_exception);
  }
};

} // namespace

TEST_F(UnknownDeclaredExceptionTest, ClientThatKnowsExceptionReceivesIt) {
  auto client = runner_.newClient<Client<NewExceptionService>>();

  EXPECT_THROW(client->semifuture_voidMethod().get(), AddedException);
  EXPECT_THROW(client->semifuture_valueMethod().get(), AddedException);
  EXPECT_THROW(client->semifuture_streamMethod().get(), AddedException);
}

TEST(UnknownDeclaredExceptionSuccessTest, SuccessfulRepliesAreUnchanged) {
  ScopedServerInterfaceThread runner{std::make_shared<SucceedingHandler>()};
  auto client = runner.newClient<Client<OldExceptionService>>();

  EXPECT_NO_THROW(client->semifuture_voidMethod().get());
  EXPECT_EQ(client->semifuture_valueMethod().get(), 42);
}

TEST_F(UnknownDeclaredExceptionTest, VoidMethodReportsRemoteException) {
  auto client = runner_.newClient<Client<OldExceptionService>>();

  expectUnknownDeclaredException(
      [&] { client->semifuture_voidMethod().get(); });
}

TEST_F(UnknownDeclaredExceptionTest, ValueMethodReportsRemoteException) {
  auto client = runner_.newClient<Client<OldExceptionService>>();

  expectUnknownDeclaredException(
      [&] { client->semifuture_valueMethod().get(); });
}

TEST_F(UnknownDeclaredExceptionTest, StreamInitialResponseReportsException) {
  auto client = runner_.newClient<Client<OldExceptionService>>();

  expectUnknownDeclaredException(
      [&] { client->semifuture_streamMethod().get(); });
}

TEST_F(UnknownDeclaredExceptionTest, VoidMethodKeepsExceptionHeaders) {
  auto client = runner_.newClient<Client<OldExceptionService>>(
      &folly::InlineExecutor::instance());
  folly::Promise<ClientReceiveState> promise;
  auto future = promise.getSemiFuture();

  client->voidMethod([&promise](ClientReceiveState&& state) {
    promise.setValue(std::move(state));
  });
  auto state = std::move(future).get();

  auto ew = Client<OldExceptionService>::recv_wrapped_voidMethod(state);
  EXPECT_TRUE(ew.is_compatible_with<TApplicationException>());
  ASSERT_NE(state.header(), nullptr);
  const auto& headers = state.header()->getHeaders();
  EXPECT_EQ(headers.at("uex"), "apache::thrift::test::AddedException");
  EXPECT_EQ(headers.at("uexw"), kMessage);
}

TEST_F(UnknownDeclaredExceptionFlagOffTest, VoidMethodReportsSuccess) {
  auto client = runner_.newClient<Client<OldExceptionService>>();

  EXPECT_NO_THROW(client->semifuture_voidMethod().get());
}

TEST_F(UnknownDeclaredExceptionFlagOffTest, ValueMethodReportsMissingResult) {
  auto client = runner_.newClient<Client<OldExceptionService>>();

  expectApplicationException(
      [&] { client->semifuture_valueMethod().get(); },
      TApplicationException::MISSING_RESULT,
      "failed: unknown result");
}

} // namespace apache::thrift::test
