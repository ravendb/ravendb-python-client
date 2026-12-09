from ravendb.exceptions.exceptions import DatabaseDoesNotExistException
from ravendb.http.request_executor import RequestExecutor
from ravendb.http.server_node import ServerNode
from ravendb.http.topology import UpdateTopologyParameters
from ravendb.tests.test_base import TestBase


class TestRDBC1042(TestBase):
    def setUp(self):
        super(TestRDBC1042, self).setUp()

    def test_missing_database_is_reported_under_its_own_name(self):
        database = "no such database"

        with RequestExecutor.create(
            self.store.urls, database, self.store.conventions, None, None, self.store.thread_pool_executor
        ) as executor:
            parameters = UpdateTopologyParameters(ServerNode(self.store.urls[0], database))
            parameters.timeout_in_ms = 5000

            with self.assertRaises(DatabaseDoesNotExistException) as raised:
                executor.update_topology_async(parameters).result()

        self.assertEqual("Database 'no such database' does not exist.", str(raised.exception))
