from ravendb.documents.operations.statistics import GetStatisticsOperation
from ravendb.exceptions.exceptions import DatabaseDoesNotExistException
from ravendb.exceptions.raven_exceptions import RavenException
from ravendb.serverwide.operations.common import DeleteDatabaseOperation
from ravendb.tests.test_base import TestBase


class TestDatabaseDoesNotExist(TestBase):
    def setUp(self):
        super().setUp()

    def test_a_request_to_a_database_that_was_never_there(self):
        with self.assertRaises(DatabaseDoesNotExistException) as raised:
            self.store.maintenance.for_database("no-such-database").send(GetStatisticsOperation())

        self.assertIsInstance(raised.exception, RavenException)
        self.assertIn("Database 'no-such-database' does not exist.", str(raised.exception))

    def test_a_request_to_a_database_that_was_deleted_under_the_store(self):
        with self.get_document_store() as store:
            store.maintenance.send(GetStatisticsOperation())
            self.store.maintenance.server.send(DeleteDatabaseOperation(store.database, hard_delete=True))

            with self.assertRaises(DatabaseDoesNotExistException) as raised:
                store.maintenance.send(GetStatisticsOperation())

            self.assertIn(f"Database '{store.database}' does not exist.", str(raised.exception))
