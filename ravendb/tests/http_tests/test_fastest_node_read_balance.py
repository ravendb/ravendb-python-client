from ravendb import DocumentStore
from ravendb.http.misc import ReadBalanceBehavior
from ravendb.http.server_node import ServerNode
from ravendb.http.topology import Topology
from ravendb.infrastructure.entities import User
from ravendb.tests.test_base import TestBase


class TestFastestNodeReadBalance(TestBase):
    def _customize_store(self, store: DocumentStore) -> None:
        super()._customize_store(store)
        store.conventions.read_balance_behavior = ReadBalanceBehavior.FASTEST_NODE

    def setUp(self):
        super().setUp()
        with self.store.open_session() as session:
            session.store(User(name="John"), "users/1")
            session.save_changes()

    def _load_user(self) -> None:
        with self.store.open_session() as session:
            self.assertEqual("John", session.load("users/1", User).name)

    def test_can_read_from_a_single_node(self):
        self._load_user()

    def test_speed_test_asks_every_node_and_then_reads_from_one(self):
        executor = self.store.get_request_executor()
        self._load_user()

        # the test server is one node, so the topology lists it twice, as nodes A and B
        selector = executor._node_selector
        url = selector.topology.nodes[0].url
        two_nodes = [ServerNode(url, self.store.database, tag, ServerNode.Role.MEMBER) for tag in ("A", "B")]
        self.assertTrue(selector.on_update_topology(Topology(selector.topology.etag + 1, two_nodes)))
        self.assertTrue(selector.in_speed_test_phase)

        # every read of the speed test has one winner and a node needs ten wins, so 19 reads always end it
        requests_before = executor.number_of_server_requests
        for _ in range(19):
            self._load_user()

        self.assertFalse(selector.in_speed_test_phase)
        requests_of_the_speed_test = executor.number_of_server_requests - requests_before
        self.assertGreaterEqual(requests_of_the_speed_test, 19 + 10)

        requests_before = executor.number_of_server_requests
        for _ in range(5):
            self._load_user()

        self.assertEqual(5, executor.number_of_server_requests - requests_before)
