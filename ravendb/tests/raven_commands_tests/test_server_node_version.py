import unittest

from ravendb.http.server_node import ServerNode


class TestServerVersionOfANode(unittest.TestCase):
    def test_a_discarded_version_is_asked_for_again(self):
        node = ServerNode("http://a:8080", "db")
        node.update_server_version("7.2")
        self.assertFalse(node.should_update_server_version())

        node.discard_server_version()

        self.assertIsNone(node.last_server_version)
        self.assertTrue(node.should_update_server_version())
