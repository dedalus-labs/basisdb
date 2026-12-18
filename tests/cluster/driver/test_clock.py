#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

"""Exercise clock invariants without relying on a real election."""

import unittest
from io import BytesIO
from unittest.mock import patch

from checks import CheckRules


class ClockChecks(unittest.TestCase):
    def setUp(self) -> None:
        self.rules = CheckRules()

    def sample(self, node: int, term: int, index: int, revision: int) -> list[str]:
        metrics = f'basisdb_range_leader_term{{range="1"}} {term}\n'
        status = {
            "ranges": [
                {"rangeId": 1, "appliedIndex": index, "closedRevision": revision}
            ]
        }
        with (
            patch("checks.urlopen", return_value=BytesIO(metrics.encode())),
            patch("checks.rpc", return_value=status),
            patch("properties.always") as check,
        ):
            self.rules.check_clock(node, "http://node")
        return [call.args[1] for call in check.call_args_list if not call.args[0]]

    def test_follower_lag_and_leader_change(self) -> None:
        self.assertEqual(self.sample(1, 3, 8, 55), [])
        self.assertEqual(self.sample(2, 0, 7, 50), [])
        self.assertEqual(self.sample(2, 4, 9, 55), [])
        self.assertEqual(self.sample(3, 4, 10, 56), ["One leader per term"])

    def test_regression_in_either_observation_order(self) -> None:
        self.sample(1, 3, 8, 55)
        for index, revision in [(7, 56), (9, 54)]:
            self.assertEqual(
                self.sample(2, 0, index, revision),
                ["Timestamps stay monotonic per range"],
            )
