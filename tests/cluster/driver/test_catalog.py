#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

"""The driver's independent catalog keys match the format fixtures."""

import unittest

from sql import dataset_prefix, ordered_int, ordered_text, row_prefix


class CatalogKeys(unittest.TestCase):
    def test_layout(self) -> None:
        self.assertEqual(dataset_prefix(109), b"\x01\x88\x01\x8a\x01\xf5")
        self.assertEqual(row_prefix(110), b"\x01\x88\x01\x8a\x01\xf6\x6e\x01\x88")
        self.assertEqual(ordered_text("a\0"), b"\x02a\0\xff\0\x01")

    def test_ordered_integer_boundaries(self) -> None:
        values = [-(1 << 63), -257, -256, -1, 0, 109, 110, 255, 256, (1 << 63) - 1]
        encoded = list(map(ordered_int, values))
        self.assertEqual(encoded, sorted(set(encoded)))
        self.assertEqual(ordered_int(-256), b"\x01\x87\0")
        self.assertEqual(ordered_int(-257), b"\x01\x86\xfe\xff")
