import unittest
from unittest.mock import MagicMock, patch

from ravendb import DocumentStore
from ravendb.documents.operations.statistics import GetStatisticsOperation
from ravendb.http.request_executor import RequestExecutor
from ravendb.tests.test_base import TestBase, User


class TestStoreRequestEvents(TestBase):
    def setUp(self):
        self.before = []
        self.succeeded = []
        super().setUp()

    def _customize_store(self, store: DocumentStore) -> None:
        super()._customize_store(store)
        store.add_on_before_request(self.before.append)
        store.add_on_succeed_request(self.succeeded.append)

    def test_a_listener_of_the_store_sees_a_request_to_its_database(self):
        with self.store.open_session() as session:
            session.store(User("John"), "users/1")
            session.save_changes()

        before = [args for args in self.before if "/bulk_docs" in args.url]
        succeeded = [args for args in self.succeeded if "/bulk_docs" in args.url]

        self.assertEqual(1, len(before))
        self.assertEqual(self.store.database, before[0].database)
        self.assertEqual("POST", before[0].request.method)
        self.assertEqual(1, before[0].attempt_number)

        self.assertEqual(1, len(succeeded))
        self.assertEqual(before[0].url, succeeded[0].url)
        self.assertEqual(201, succeeded[0].response.status_code)

    def test_a_listener_of_the_store_sees_a_request_to_another_database(self):
        other = self.get_document_store("other")

        self.store.maintenance.for_database(other.database).send(GetStatisticsOperation())

        before = [args for args in self.before if "/stats" in args.url]
        self.assertEqual(1, len(before))
        self.assertEqual(other.database, before[0].database)
        self.assertIn(f"/databases/{other.database}/stats", before[0].url)


class TestStoreRequestEventsWithoutTopologyUpdates(TestStoreRequestEvents):
    def _customize_store(self, store: DocumentStore) -> None:
        super()._customize_store(store)
        store.conventions.disable_topology_updates = True


class TestStoreRequestEventsRegistration(unittest.TestCase):
    def setUp(self):
        self.store = DocumentStore("http://127.0.0.1:8080", "db")
        self.addCleanup(self.store.close)

    def test_the_executor_of_a_database_is_handed_every_listener_of_the_store(self):
        before, succeeded, failed = MagicMock(), MagicMock(), MagicMock()
        self.store.add_on_before_request(before)
        self.store.add_on_succeed_request(succeeded)
        self.store.add_on_failed_request(failed)
        self.store.initialize()

        executor = MagicMock()
        with patch.object(RequestExecutor, "create", return_value=executor):
            self.assertIs(executor, self.store.get_request_executor())

        executor.add_on_before_request.assert_called_once_with(before)
        executor.add_on_succeed_request.assert_called_once_with(succeeded)
        executor.add_on_failed_request.assert_called_once_with(failed)

    def test_a_removed_listener_is_not_handed_to_the_executor(self):
        listener = MagicMock()
        self.store.add_on_failed_request(listener)
        self.store.remove_on_failed_request(listener)
        self.store.initialize()

        executor = MagicMock()
        with patch.object(RequestExecutor, "create", return_value=executor):
            self.store.get_request_executor()

        executor.add_on_failed_request.assert_not_called()

    def test_the_listeners_are_settled_once_the_store_is_initialized(self):
        listener = MagicMock()
        self.store.add_on_before_request(listener)
        self.store.add_on_succeed_request(listener)
        self.store.add_on_failed_request(listener)
        self.store.initialize()

        changes = {
            "on_before_request": (self.store.add_on_before_request, self.store.remove_on_before_request),
            "on_succeed_request": (self.store.add_on_succeed_request, self.store.remove_on_succeed_request),
            "on_failed_request": (self.store.add_on_failed_request, self.store.remove_on_failed_request),
        }
        for name, (add, remove) in changes.items():
            for change in (add, remove):
                with self.subTest(change=change.__name__):
                    with self.assertRaises(RuntimeError) as raised:
                        change(listener)
                    self.assertEqual(
                        f"You cannot set '{name}' after the document store has been initialized.",
                        str(raised.exception),
                    )
