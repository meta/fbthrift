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

#include <thrift/compiler/detail/hash.h>

#include <algorithm>
#include <bit>
#include <cstddef>

namespace apache::thrift::compiler::detail {

namespace {

constexpr std::size_t block_size = 64;

enum class byte_order { big_endian, little_endian };

// Loads and stores go byte by byte through `std::uint32_t`, so that no value is
// promoted to a signed `int`, and no step depends on the host byte order.
constexpr int byte_shift(int i, byte_order order) {
  return order == byte_order::big_endian ? 24 - 8 * i : 8 * i;
}

std::uint32_t load32(const unsigned char* p, byte_order order) {
  std::uint32_t x = 0;
  for (int i = 0; i < 4; ++i) {
    x |= std::uint32_t{p[i]} << byte_shift(i, order);
  }
  return x;
}

void store32(std::uint32_t x, std::uint8_t* p, byte_order order) {
  for (int i = 0; i < 4; ++i) {
    p[i] = static_cast<std::uint8_t>(x >> byte_shift(i, order));
  }
}

template <std::size_t N>
std::array<std::uint8_t, 4 * N> store_digest(
    const std::array<std::uint32_t, N>& state, byte_order order) {
  std::array<std::uint8_t, 4 * N> digest{};
  for (std::size_t i = 0; i < N; ++i) {
    store32(state[i], digest.data() + 4 * i, order);
  }
  return digest;
}

// Calls `compress` on each 64-byte block of `data` followed by the padding
// that SHA-256 and MD5 share: a 0x80 byte, zeros, and the message length in
// bits as a 64-bit integer in `length_order`.
template <typename Compress>
void for_each_padded_block(
    std::string_view data, byte_order length_order, Compress compress) {
  const auto* bytes = reinterpret_cast<const unsigned char*>(data.data());
  const std::size_t tail_offset = data.size() - data.size() % block_size;
  for (std::size_t i = 0; i < tail_offset; i += block_size) {
    compress(bytes + i);
  }

  std::array<unsigned char, 2 * block_size> tail{};
  const std::size_t tail_size = data.size() - tail_offset;
  std::copy(bytes + tail_offset, bytes + data.size(), tail.begin());
  tail[tail_size] = 0x80;
  // The length takes the last 8 bytes, so it needs a second block when the
  // tail and the 0x80 byte leave less room than that.
  const std::size_t padded_size =
      tail_size < block_size - 8 ? block_size : 2 * block_size;
  // RFC 1321 (section 3.2) appends the length modulo 2^64. FIPS 180-4
  // (section 5.1.1) only admits messages shorter than 2^64 bits.
  const std::uint64_t bit_length = static_cast<std::uint64_t>(data.size()) * 8;
  for (std::size_t i = 0; i < 8; ++i) {
    const auto byte = static_cast<unsigned char>(bit_length >> (8 * i));
    const std::size_t pos = length_order == byte_order::big_endian
        ? padded_size - 1 - i
        : padded_size - 8 + i;
    tail[pos] = byte;
  }
  for (std::size_t i = 0; i < padded_size; i += block_size) {
    compress(tail.data() + i);
  }
}

// FIPS 180-4, section 4.2.2.
constexpr std::array<std::uint32_t, 64> sha256_k = {
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
    0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
    0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
    0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
    0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
    0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
};

// FIPS 180-4, section 6.2.2.
void sha256_compress(
    std::array<std::uint32_t, 8>& state, const unsigned char* p) {
  std::array<std::uint32_t, 64> w{};
  for (std::size_t t = 0; t < 16; ++t) {
    w[t] = load32(p + 4 * t, byte_order::big_endian);
  }
  for (std::size_t t = 16; t < 64; ++t) {
    const std::uint32_t s0 =
        std::rotr(w[t - 15], 7) ^ std::rotr(w[t - 15], 18) ^ (w[t - 15] >> 3);
    const std::uint32_t s1 =
        std::rotr(w[t - 2], 17) ^ std::rotr(w[t - 2], 19) ^ (w[t - 2] >> 10);
    w[t] = w[t - 16] + s0 + w[t - 7] + s1;
  }

  std::uint32_t a = state[0], b = state[1], c = state[2], d = state[3];
  std::uint32_t e = state[4], f = state[5], g = state[6], h = state[7];
  for (std::size_t t = 0; t < 64; ++t) {
    const std::uint32_t sigma1 =
        std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
    const std::uint32_t ch = (e & f) ^ (~e & g);
    const std::uint32_t t1 = h + sigma1 + ch + sha256_k[t] + w[t];
    const std::uint32_t sigma0 =
        std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
    const std::uint32_t maj = (a & b) ^ (a & c) ^ (b & c);
    const std::uint32_t t2 = sigma0 + maj;
    h = g;
    g = f;
    f = e;
    e = d + t1;
    d = c;
    c = b;
    b = a;
    a = t1 + t2;
  }
  state[0] += a;
  state[1] += b;
  state[2] += c;
  state[3] += d;
  state[4] += e;
  state[5] += f;
  state[6] += g;
  state[7] += h;
}

// RFC 1321, section 3.4: T[i] is the integer part of 2^32 * abs(sin(i + 1)).
constexpr std::array<std::uint32_t, 64> md5_t = {
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a,
    0xa8304613, 0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
    0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340,
    0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8,
    0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
    0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
    0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92,
    0xffeff47d, 0x85845dd1, 0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
    0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
};

// The per-step left rotation amounts of the four rounds.
constexpr std::array<int, 16> md5_s = {
    7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21};

// RFC 1321, section 3.4, with the four rounds written as one loop.
void md5_compress(std::array<std::uint32_t, 4>& state, const unsigned char* p) {
  std::array<std::uint32_t, 16> x{};
  for (std::size_t i = 0; i < 16; ++i) {
    x[i] = load32(p + 4 * i, byte_order::little_endian);
  }

  std::uint32_t a = state[0], b = state[1], c = state[2], d = state[3];
  for (std::size_t i = 0; i < 64; ++i) {
    const std::size_t round = i / 16;
    std::uint32_t f = 0;
    std::size_t k = 0;
    switch (round) {
      case 0:
        f = (b & c) | (~b & d);
        k = i;
        break;
      case 1:
        f = (b & d) | (c & ~d);
        k = (5 * i + 1) % 16;
        break;
      case 2:
        f = b ^ c ^ d;
        k = (3 * i + 5) % 16;
        break;
      default:
        f = c ^ (b | ~d);
        k = (7 * i) % 16;
        break;
    }
    const std::uint32_t sum = a + f + md5_t[i] + x[k];
    a = d;
    d = c;
    c = b;
    b += std::rotl(sum, md5_s[round * 4 + i % 4]);
  }
  state[0] += a;
  state[1] += b;
  state[2] += c;
  state[3] += d;
}

} // namespace

std::array<std::uint8_t, 32> sha256(std::string_view data) {
  // FIPS 180-4, section 5.3.3.
  std::array<std::uint32_t, 8> state = {
      0x6a09e667,
      0xbb67ae85,
      0x3c6ef372,
      0xa54ff53a,
      0x510e527f,
      0x9b05688c,
      0x1f83d9ab,
      0x5be0cd19,
  };
  for_each_padded_block(
      data, byte_order::big_endian, [&](const unsigned char* p) {
        sha256_compress(state, p);
      });
  return store_digest(state, byte_order::big_endian);
}

std::array<std::uint8_t, 16> md5(std::string_view data) {
  // RFC 1321, section 3.3.
  std::array<std::uint32_t, 4> state = {
      0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476};
  for_each_padded_block(
      data, byte_order::little_endian, [&](const unsigned char* p) {
        md5_compress(state, p);
      });
  return store_digest(state, byte_order::little_endian);
}

} // namespace apache::thrift::compiler::detail
