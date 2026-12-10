import unittest

from ravendb.http.server_node import ServerNode


class TestServerNode(unittest.TestCase):
    def test_nodes_with_the_same_url_and_database_are_equal(self):
        first = ServerNode("http://a:8080", "db", "A")
        second = ServerNode("http://a:8080", "db", "B")

        self.assertEqual(first, second)
        self.assertEqual(hash(first), hash(second))

    def test_nodes_with_another_url_or_database_are_not_equal(self):
        node = ServerNode("http://a:8080", "db")

        self.assertNotEqual(node, ServerNode("http://b:8080", "db"))
        self.assertNotEqual(node, ServerNode("http://a:8080", "other"))
        self.assertNotEqual(node, ServerNode("http://a:8080"))
        self.assertNotEqual(node, "http://a:8080")

    def test_a_node_is_looked_up_in_a_dictionary_by_an_equal_node(self):
        # nodes without a database, the way the cluster-wide executor has them
        failed_nodes = {ServerNode("http://a:8080"): "connection refused"}

        self.assertIn(ServerNode("http://a:8080"), failed_nodes)
        self.assertNotIn(ServerNode("http://b:8080"), failed_nodes)
