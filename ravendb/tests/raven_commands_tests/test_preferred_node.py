import json
import unittest
from concurrent.futures import ThreadPoolExecutor

from ravendb.http.server_node import ServerNode
from ravendb.http.topology import NodeSelector
from ravendb.serverwide.commands import GetDatabaseTopologyCommand


class TestPreferredNode(unittest.TestCase):
    def setUp(self):
        self.thread_pool = ThreadPoolExecutor(1)
        self.addCleanup(self.thread_pool.shutdown)

    def _selector(self, *roles: str) -> NodeSelector:
        # the topology as the server sends it, read the way the request executor reads it
        nodes = [
            {"Url": f"http://{tag.lower()}:8080", "Database": "db", "ClusterTag": tag, "ServerRole": role}
            for tag, role in zip("ABC", roles)
        ]
        command = GetDatabaseTopologyCommand()
        command.set_response(json.dumps({"Etag": 5, "Nodes": nodes}), False)
        return NodeSelector(command.result, self.thread_pool)

    def test_the_role_of_a_node_is_read_as_a_role(self):
        selector = self._selector("Member", "Promotable", "Rehab")

        self.assertEqual(
            [ServerNode.Role.MEMBER, ServerNode.Role.PROMOTABLE, ServerNode.Role.REHAB],
            [node.server_role for node in selector.topology.nodes],
        )

    def test_the_first_member_is_preferred_on_every_call(self):
        selector = self._selector("Member", "Member", "Member")

        self.assertEqual(["A", "A", "A"], [selector.get_preferred_node().current_node.cluster_tag for _ in range(3)])

    def test_a_node_that_is_not_a_member_is_passed_over(self):
        selector = self._selector("Rehab", "Promotable", "Member")

        self.assertEqual("C", selector.get_preferred_node().current_node.cluster_tag)

    def test_a_node_that_failed_is_passed_over(self):
        selector = self._selector("Member", "Member", "Member")

        selector.on_failed_request(0)

        self.assertEqual(["B", "B", "B"], [selector.get_preferred_node().current_node.cluster_tag for _ in range(3)])

    def test_a_session_keeps_to_one_node(self):
        selector = self._selector("Member", "Member", "Member")

        self.assertEqual(
            ["B", "B", "B"], [selector.get_node_by_session_id(1).current_node.cluster_tag for _ in range(3)]
        )

    def test_a_topology_with_an_unknown_role_is_refused(self):
        command = GetDatabaseTopologyCommand()
        nodes = [{"Url": "http://a:8080", "Database": "db", "ClusterTag": "A", "ServerRole": "Bystander"}]

        with self.assertRaises(RuntimeError) as raised:
            command.set_response(json.dumps({"Etag": 5, "Nodes": nodes}), False)

        self.assertIn("unexpected database topology response", str(raised.exception))
