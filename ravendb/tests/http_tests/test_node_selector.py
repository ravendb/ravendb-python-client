import time
import unittest
from unittest.mock import patch

from ravendb.http.server_node import ServerNode
from ravendb.http.topology import NodeSelector, Topology


def _topology(*tags: str, etag: int = 1) -> Topology:
    return Topology(etag, [ServerNode(f"http://{tag.lower()}:8080", "db", tag, ServerNode.Role.MEMBER) for tag in tags])


class TestFastestNodeSelection(unittest.TestCase):
    def setUp(self):
        self.topology = _topology("A", "B", "C")
        self.selector = NodeSelector(self.topology)

    def _fastest_tag(self) -> str:
        return self.selector.get_fastest_node().current_node.cluster_tag

    def _win_speed_test(self, node_index: int) -> None:
        for _ in range(10):
            self.selector.record_fastest(node_index, self.selector.topology.nodes[node_index])

    def test_the_first_node_is_used_before_any_speed_test(self):
        self.assertEqual("A", self._fastest_tag())
        self.assertFalse(self.selector.in_speed_test_phase)

    def test_scheduling_starts_a_speed_test(self):
        self.selector.schedule_speed_test()

        self.assertTrue(self.selector.in_speed_test_phase)

    def test_the_node_that_answers_first_ten_times_becomes_the_fastest(self):
        self.selector.schedule_speed_test()

        for _ in range(9):
            self.selector.record_fastest(1, self.topology.nodes[1])
        self.assertTrue(self.selector.in_speed_test_phase)
        self.assertEqual("A", self._fastest_tag())

        self.selector.record_fastest(1, self.topology.nodes[1])
        self.assertFalse(self.selector.in_speed_test_phase)
        self.assertEqual("B", self._fastest_tag())

    def test_the_speed_test_is_repeated_a_minute_later(self):
        self.selector.schedule_speed_test()
        self._win_speed_test(1)

        with patch("ravendb.http.topology.time.monotonic", return_value=time.monotonic() + 61):
            self.assertEqual("B", self._fastest_tag())

        self.assertTrue(self.selector.in_speed_test_phase)

    def test_an_answer_that_comes_after_the_speed_test_does_not_block_the_next_one(self):
        self.selector.schedule_speed_test()
        self._win_speed_test(1)

        self.selector.record_fastest(0, self.topology.nodes[0])
        self.assertFalse(self.selector.in_speed_test_phase)

        with patch("ravendb.http.topology.time.monotonic", return_value=time.monotonic() + 61):
            self._fastest_tag()

        self.assertTrue(self.selector.in_speed_test_phase)

    def test_the_preferred_node_is_used_while_the_fastest_one_is_failing(self):
        self.selector.schedule_speed_test()
        self._win_speed_test(1)

        self.selector.on_failed_request(1)
        self.assertEqual("A", self._fastest_tag())

        self.selector.restore_node_index(1)
        self.assertEqual("B", self._fastest_tag())

    def test_the_fastest_node_is_kept_when_the_topology_is_reordered(self):
        self.selector.schedule_speed_test()
        self._win_speed_test(1)

        self.assertTrue(self.selector.on_update_topology(_topology("C", "A", "B", etag=2)))

        self.assertEqual("B", self._fastest_tag())
        self.assertFalse(self.selector.in_speed_test_phase)

    def test_a_running_speed_test_goes_on_after_a_topology_change(self):
        self.selector.schedule_speed_test()
        self.selector.record_fastest(1, self.topology.nodes[1])

        self.selector.on_update_topology(_topology("A", "B", "C", "D", etag=2))

        self.assertTrue(self.selector.in_speed_test_phase)

    def test_a_new_fastest_node_is_looked_for_when_the_old_one_leaves_the_topology(self):
        self.selector.schedule_speed_test()
        self._win_speed_test(1)

        self.selector.on_update_topology(_topology("A", "C", etag=2))

        self.assertTrue(self.selector.in_speed_test_phase)
        self.assertEqual("A", self._fastest_tag())

    def test_an_answer_from_a_replaced_topology_is_not_counted(self):
        self.selector.schedule_speed_test()
        old_node = self.topology.nodes[1]
        self.selector.on_update_topology(_topology("A", "B", "C", etag=2))

        for _ in range(10):
            self.selector.record_fastest(1, old_node)

        self.assertTrue(self.selector.in_speed_test_phase)
        self.assertEqual("A", self._fastest_tag())

    def test_disabling_ends_the_speed_test(self):
        self.selector.schedule_speed_test()

        self.selector.disable_fastest_node_read_balance()
        self.assertFalse(self.selector.in_speed_test_phase)

        self._win_speed_test(1)
        self.assertEqual("A", self._fastest_tag())
