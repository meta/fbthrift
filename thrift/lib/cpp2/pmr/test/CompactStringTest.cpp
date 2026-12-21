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

#include <thrift/lib/cpp2/pmr/CompactString.h>

#include <cstddef>
#include <initializer_list>
#include <list>
#include <memory_resource>
#include <new>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <folly/FBString.h>
#include <folly/Range.h>
#include <folly/memory/UninitializedMemoryHacks.h>

namespace apache::thrift::pmr {
namespace {

static_assert(std::uses_allocator_v<
              CompactString,
              std::pmr::polymorphic_allocator<std::byte>>);
static_assert(std::is_nothrow_move_constructible_v<CompactString>);
static_assert(std::is_convertible_v<const CompactString&, std::string_view>);
static_assert(std::is_convertible_v<const CompactString&, folly::StringPiece>);
static_assert(std::is_convertible_v<const char*, CompactString>);
static_assert(!std::is_convertible_v<std::string_view, CompactString>);

constexpr std::size_t kMaxInline = sizeof(void*) == 8 ? 22 : 10;

class CountingResource : public std::pmr::memory_resource {
 public:
  int allocations = 0;
  int deallocations = 0;
  std::ptrdiff_t outstandingBytes = 0;
  std::ptrdiff_t bytes = 0;

 private:
  void* do_allocate(std::size_t numBytes, std::size_t alignment) override {
    ++allocations;
    outstandingBytes += static_cast<std::ptrdiff_t>(numBytes);
    return std::pmr::new_delete_resource()->allocate(numBytes, alignment);
  }
  void do_deallocate(
      void* p, std::size_t numBytes, std::size_t alignment) override {
    ++deallocations;
    outstandingBytes -= static_cast<std::ptrdiff_t>(numBytes);
    std::pmr::new_delete_resource()->deallocate(p, numBytes, alignment);
  }
  bool do_is_equal(const memory_resource& other) const noexcept override {
    return this == &other;
  }
};

std::string chars(std::size_t n) {
  std::string s(n, ' ');
  for (std::size_t i = 0; i < n; ++i) {
    s[i] = static_cast<char>('a' + i % 26);
  }
  return s;
}

TEST(CompactStringTest, ShortStringsDontAllocate) {
  for (std::size_t n = 0; n <= kMaxInline; ++n) {
    const std::string expected = chars(n);
    CompactString s(expected, std::pmr::null_memory_resource());
    EXPECT_EQ(std::string_view(s), expected);
    EXPECT_EQ(s.c_str()[n], '\0');
    EXPECT_EQ(s.capacity(), kMaxInline);
  }
}

TEST(CompactStringTest, LongerStringsAllocateFromTheResource) {
  CountingResource resource;
  const std::string expected = chars(kMaxInline + 1);
  {
    CompactString s(expected, &resource);
    EXPECT_EQ(std::string_view(s), expected);
    EXPECT_EQ(s.c_str()[kMaxInline + 1], '\0');
    EXPECT_EQ(resource.allocations, 1);
  }
  EXPECT_EQ(resource.deallocations, 1);
}

TEST(CompactStringTest, ResizeWithoutInitializationAtTheInlineLimit) {
  CountingResource resource;
  CompactString s(&resource);
  folly::resizeWithoutInitialization(s, kMaxInline);
  EXPECT_EQ(s.size(), kMaxInline);
  EXPECT_EQ(s.c_str()[kMaxInline], '\0');
  EXPECT_EQ(resource.allocations, 0);

  folly::resizeWithoutInitialization(s, kMaxInline + 1);
  EXPECT_EQ(s.size(), kMaxInline + 1);
  EXPECT_EQ(s.capacity(), kMaxInline + 1);
  EXPECT_EQ(s.c_str()[kMaxInline + 1], '\0');
  EXPECT_EQ(resource.allocations, 1);

  folly::resizeWithoutInitialization(s, 3);
  EXPECT_EQ(s.size(), 3);
  EXPECT_EQ(resource.allocations, 1);
}

TEST(CompactStringTest, AppendGrowsPastTheInlineLimit) {
  CompactString s;
  std::string expected;
  for (std::size_t i = 0; i < 100; ++i) {
    s.push_back(static_cast<char>('a' + i % 26));
    expected.push_back(static_cast<char>('a' + i % 26));
    ASSERT_EQ(std::string_view(s), expected);
    ASSERT_EQ(s.c_str()[s.size()], '\0');
  }
}

TEST(CompactStringTest, FillAllocatesExactly) {
  const CompactString s(kMaxInline + 1, 'a');
  EXPECT_EQ(s.capacity(), kMaxInline + 1);
}

TEST(CompactStringTest, AppendCharsGrowsPastTheInlineLimit) {
  CompactString s(20, 'a');
  s.append(10, 'b');
  EXPECT_EQ(s, std::string(20, 'a') + std::string(10, 'b'));
  s.resize(3);
  s.append(10, 'c');
  EXPECT_EQ(s, "aaa" + std::string(10, 'c'));
}

TEST(CompactStringTest, AppendAndAssignFromItself) {
  for (std::size_t n : {std::size_t{5}, kMaxInline, std::size_t{40}}) {
    CompactString s(chars(n));
    s.append(s.data(), s.size());
    EXPECT_EQ(std::string_view(s), chars(n) + chars(n));
    s.assign(s.data() + n, n);
    EXPECT_EQ(std::string_view(s), chars(n));
  }
}

TEST(CompactStringTest, InsertGrowsPastTheInlineLimit) {
  CompactString s(chars(kMaxInline));
  s.insert(s.begin() + 1, '0');
  EXPECT_EQ(std::string_view(s), "a0" + chars(kMaxInline).substr(1));
  EXPECT_EQ(s.c_str()[kMaxInline + 1], '\0');
}

TEST(CompactStringTest, SelfAssignmentKeepsTheChars) {
  for (std::size_t n : {std::size_t{5}, std::size_t{40}}) {
    CompactString s(chars(n));
    const CompactString& self = s;
    s = self;
    EXPECT_EQ(std::string_view(s), chars(n));
  }
}

TEST(CompactStringTest, TooLongThrows) {
  CompactString s;
  EXPECT_THROW(s.reserve(CompactString::max_size() + 1), std::length_error);
  EXPECT_THROW(s.append(CompactString::max_size() + 1, 'a'), std::length_error);
  EXPECT_TRUE(s.empty());
}

TEST(CompactStringTest, AppendingOneByOneAllocatesLogarithmically) {
  CountingResource resource;
  CompactString s(&resource);
  for (int i = 0; i < 1000; ++i) {
    s.push_back('a');
  }
  EXPECT_LE(resource.allocations, 10);
}

TEST(CompactStringTest, ConstructsFromUnsizedRange) {
  const std::string expected = chars(40);
  const std::list<char> l(expected.begin(), expected.end());
  EXPECT_EQ(std::string_view(CompactString(l.begin(), l.end())), expected);
}

TEST(CompactStringTest, StringMembers) {
  CompactString s("abc");
  s += "def";
  s += 'g';
  s.insert(s.begin(), '0');
  s.insert(s.end(), 'h');
  EXPECT_EQ(s, "0abcdefgh");
  s.resize(3);
  EXPECT_EQ(s, "0ab");
  s.resize(5, 'x');
  EXPECT_EQ(s, "0abxx");
  s.pop_back();
  EXPECT_EQ(s.back(), 'x');
  EXPECT_EQ(s.front(), '0');
  EXPECT_EQ(s[1], 'a');
  EXPECT_EQ(std::string(s.begin(), s.end()), "0abx");
  s.clear();
  EXPECT_TRUE(s.empty());
  EXPECT_EQ(CompactString(3, 'z'), "zzz");
  const std::vector<char> v = {'x', 'y'};
  EXPECT_EQ(CompactString(v.begin(), v.end()), "xy");
}

// As with std::string, braces pick the initializer_list overloads.
TEST(CompactStringTest, BracedListAssignsAndAppends) {
  CompactString s("abc");
  s += {};
  EXPECT_EQ(s, "abc");
  s += {'d', 'e'};
  EXPECT_EQ(s, "abcde");
  s = {};
  EXPECT_TRUE(s.empty());
  s = {'x', 'y'};
  EXPECT_EQ(s, "xy");
}

TEST(CompactStringTest, ComparesWithOtherStrings) {
  const CompactString a("abc");
  const CompactString b("abd");
  EXPECT_EQ(a, CompactString("abc"));
  EXPECT_NE(a, b);
  EXPECT_LT(a, b);
  EXPECT_EQ(a, std::string("abc"));
  EXPECT_EQ(std::string("abc"), a);
  EXPECT_EQ(a, folly::fbstring("abc"));
  EXPECT_EQ("abc", a);
  EXPECT_LT("abb", a);
  EXPECT_GT(b, std::string_view("abc"));
}

TEST(CompactStringTest, HashesLikeStringView) {
  const CompactString s(chars(40));
  EXPECT_EQ(
      std::hash<CompactString>{}(s), std::hash<std::string_view>{}(chars(40)));
  const std::unordered_set<CompactString> set = {"a", CompactString(chars(40))};
  EXPECT_EQ(set.count("a"), 1);
  EXPECT_EQ(set.count(CompactString(chars(40))), 1);
}

TEST(CompactStringTest, Formats) {
  const CompactString s("abc");
  EXPECT_EQ(fmt::format("{}", s), "abc");
  std::ostringstream os;
  os << s;
  EXPECT_EQ(os.str(), "abc");
}

TEST(CompactStringTest, CopyUsesTheDefaultResource) {
  CountingResource resource;
  for (std::size_t n : {std::size_t{5}, std::size_t{40}}) {
    const CompactString s(chars(n), &resource);
    // NOLINTNEXTLINE(performance-unnecessary-copy-initialization)
    const CompactString copy(s);
    EXPECT_EQ(copy, s);
    EXPECT_EQ(
        copy.get_allocator().resource(), std::pmr::get_default_resource());

    const CompactString onResource(s, &resource);
    EXPECT_EQ(onResource, s);
    EXPECT_EQ(onResource.get_allocator().resource(), &resource);
  }
}

TEST(CompactStringTest, MoveKeepsTheResource) {
  CountingResource resource;
  CompactString s(chars(40), &resource);
  const char* const data = s.data();
  CompactString moved(std::move(s));
  EXPECT_EQ(moved, chars(40));
  EXPECT_EQ(moved.data(), data);
  EXPECT_EQ(moved.get_allocator().resource(), &resource);
  EXPECT_TRUE(s.empty()); // NOLINT(bugprone-use-after-move)
  EXPECT_EQ(resource.allocations, 1);
}

TEST(CompactStringTest, MoveWithAnotherResourceCopies) {
  CountingResource from;
  CountingResource to;
  CompactString s(chars(40), &from);
  CompactString moved(std::move(s), &to);
  EXPECT_EQ(moved, chars(40));
  EXPECT_EQ(moved.get_allocator().resource(), &to);
  EXPECT_EQ(to.allocations, 1);
}

TEST(CompactStringTest, AssignmentKeepsTheResource) {
  CountingResource a;
  CountingResource b;
  CompactString s(chars(40), &a);
  CompactString t(&b);
  t = s;
  EXPECT_EQ(t, chars(40));
  EXPECT_EQ(t.get_allocator().resource(), &b);

  CompactString u(&b);
  u = std::move(s);
  EXPECT_EQ(u, chars(40));
  EXPECT_EQ(u.get_allocator().resource(), &b);
  EXPECT_EQ(b.allocations, 2);

  CompactString v(chars(30), &b);
  v = std::move(u);
  EXPECT_EQ(v, chars(40));
  EXPECT_EQ(b.allocations, 3);
  EXPECT_EQ(b.deallocations, 1);
}

TEST(CompactStringTest, SwapKeepsEachResource) {
  CountingResource a;
  CountingResource b;
  CompactString s(chars(40), &a);
  CompactString t("short", &b);
  swap(s, t);
  EXPECT_EQ(s, "short");
  EXPECT_EQ(t, chars(40));
  EXPECT_EQ(s.get_allocator().resource(), &a);
  EXPECT_EQ(t.get_allocator().resource(), &b);

  CompactString u(chars(30), &a);
  const char* const data = u.data();
  swap(s, u);
  EXPECT_EQ(s.data(), data);
  EXPECT_EQ(u, "short");
}

TEST(CompactStringTest, FailedSwapChangesNeitherString) {
  CountingResource a;
  // Holds `t`'s chars and nothing more.
  char buffer[31];
  std::pmr::monotonic_buffer_resource b(
      buffer, sizeof(buffer), std::pmr::null_memory_resource());
  CompactString s(chars(40), &a);
  CompactString t(chars(30), &b);
  EXPECT_THROW(swap(s, t), std::bad_alloc);
  EXPECT_EQ(std::string_view(s), chars(40));
  EXPECT_EQ(std::string_view(t), chars(30));
}

TEST(CompactStringTest, ContainersPassTheirResourceToElements) {
  CountingResource resource;
  std::pmr::vector<CompactString> v(&resource);
  v.emplace_back(chars(40));
  v.emplace_back("short");
  EXPECT_EQ(v[0].get_allocator().resource(), &resource);
  EXPECT_EQ(v[1].get_allocator().resource(), &resource);
  EXPECT_EQ(v[0], chars(40));
}

// Applies the same random operations to CompactStrings and std::pmr::strings
// and checks after each one that they hold the same chars.
TEST(CompactStringTest, RandomOperationsMatchStdPmrString) {
  std::mt19937 rng(20261215);
  const auto below = [&](std::size_t n) {
    return std::uniform_int_distribution<std::size_t>(0, n - 1)(rng);
  };
  const auto randomChar = [&] { return static_cast<char>('a' + below(26)); };
  const auto randomChars = [&](std::size_t n) {
    std::string r(n, ' ');
    for (char& c : r) {
      c = randomChar();
    }
    return r;
  };

  // The two strings use different resources, so that assignment and swap
  // between them copy the chars.
  CountingResource resources[2];
  {
    CompactString actual[] = {
        CompactString(&resources[0]), CompactString(&resources[1])};
    std::pmr::string expected[2];

    for (int i = 0; i < 1'000'000; ++i) {
      const std::size_t k = below(2);
      CompactString& a = actual[k];
      CompactString& otherA = actual[1 - k];
      std::pmr::string& e = expected[k];
      std::pmr::string& otherE = expected[1 - k];
      if (e.size() > 64) {
        a.clear();
        e.clear();
      }
      const int op = static_cast<int>(below(18));
      switch (op) {
        case 0: {
          const std::string chars = randomChars(below(48));
          a.assign(chars);
          e.assign(chars);
          break;
        }
        case 1: {
          const std::string chars = randomChars(below(48));
          a.append(chars);
          e.append(chars);
          break;
        }
        case 2: {
          const std::size_t n = below(48);
          const char c = randomChar();
          a.append(n, c);
          e.append(n, c);
          break;
        }
        case 3: {
          const char c = randomChar();
          a.push_back(c);
          e.push_back(c);
          break;
        }
        case 4:
          if (!e.empty()) {
            a.pop_back();
            e.pop_back();
          }
          break;
        case 5: {
          const std::size_t pos = below(e.size() + 1);
          const char c = randomChar();
          a.insert(a.begin() + pos, c);
          e.insert(e.begin() + pos, c);
          break;
        }
        case 6: {
          const std::size_t n = below(64);
          const char c = randomChar();
          a.resize(n, c);
          e.resize(n, c);
          break;
        }
        case 7: {
          const std::size_t oldSize = e.size();
          const std::size_t n = below(64);
          folly::resizeWithoutInitialization(a, n);
          e.resize(n);
          for (std::size_t j = oldSize; j < n; ++j) {
            a[j] = e[j] = randomChar();
          }
          break;
        }
        case 8:
          a.clear();
          e.clear();
          break;
        case 9: {
          const std::size_t n = below(80);
          a.reserve(n);
          e.reserve(n);
          break;
        }
        case 10: {
          const std::size_t pos = below(e.size() + 1);
          const std::size_t n = below(e.size() - pos + 1);
          a.append(a.data() + pos, n);
          e.append(e.substr(pos, n));
          break;
        }
        case 11: {
          const std::size_t pos = below(e.size() + 1);
          const std::size_t n = below(e.size() - pos + 1);
          a.assign(a.data() + pos, n);
          e = e.substr(pos, n);
          break;
        }
        case 12:
          a = otherA;
          e = otherE;
          break;
        case 13: {
          CompactString copy(
              otherA,
              below(2) ? a.get_allocator() : CompactString::allocator_type());
          a = std::move(copy);
          e = otherE;
          break;
        }
        case 14:
          swap(a, otherA);
          swap(e, otherE);
          break;
        case 15: {
          CompactString moved(std::move(a));
          a = std::move(moved);
          break;
        }
        case 16: {
          CompactString& self = a;
          a = std::move(self);
          break;
        }
        case 17: {
          CompactString sameResource(otherA, a.get_allocator());
          swap(a, sameResource);
          e = otherE;
          break;
        }
      }
      for (std::size_t j = 0; j < 2; ++j) {
        ASSERT_EQ(std::string_view(actual[j]), expected[j])
            << "after operation " << op << " at step " << i;
        ASSERT_EQ(actual[j].c_str()[actual[j].size()], '\0');
        ASSERT_GE(actual[j].capacity(), actual[j].size());
      }
      ASSERT_EQ(actual[0].get_allocator().resource(), &resources[0]);
      ASSERT_EQ(actual[1].get_allocator().resource(), &resources[1]);
    }
  }
  for (const CountingResource& r : resources) {
    EXPECT_EQ(r.allocations, r.deallocations);
    EXPECT_EQ(r.outstandingBytes, 0);
  }
}

} // namespace
} // namespace apache::thrift::pmr
