# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


from __future__ import absolute_import, division, print_function, unicode_literals

import unittest

from thrift.transport.TSSLSocket import TSSLSocket


class TSSLSocketNameTest(unittest.TestCase):
    def test_leftmost_wildcard_still_matches(self):
        self.assertTrue(TSSLSocket._matchName("www.example.com", "*.example.com"))
        self.assertTrue(TSSLSocket._matchName("WWW.Example.COM", "*.example.com"))
        self.assertFalse(TSSLSocket._matchName("www.example.com", "*.example.org"))

    def test_wildcard_only_in_leftmost_label(self):
        for pattern in ("www.*.com", "www.example.*", "*.*.com", "*.*.*"):
            self.assertFalse(TSSLSocket._matchName("www.example.com", pattern), pattern)

    def test_sole_wildcard_matches_nothing(self):
        self.assertFalse(TSSLSocket._matchName("intranet", "*"))

    def test_wildcard_does_not_match_ip_literal(self):
        self.assertFalse(TSSLSocket._matchName("10.1.2.3", "*.1.2.3"))
        self.assertFalse(TSSLSocket._matchName("10.1.2.3", "10.1.2.*"))
        self.assertFalse(TSSLSocket._matchName("10.1.2.3", "*.*.*.*"))
        self.assertTrue(TSSLSocket._matchName("10.1.2.3", "10.1.2.3"))

    def test_exact_names(self):
        self.assertTrue(TSSLSocket._matchName("example.com", "example.com"))
        self.assertTrue(TSSLSocket._matchName("localhost", "localhost"))
        self.assertFalse(TSSLSocket._matchName("example.com", "example.org"))
