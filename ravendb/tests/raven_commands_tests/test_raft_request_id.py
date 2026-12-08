from ravendb import DocumentStore, SessionOptions, TransactionMode
from ravendb.documents.indexes.definitions import IndexDefinition
from ravendb.documents.operations.compare_exchange.operations import PutCompareExchangeValueOperation
from ravendb.documents.operations.identities import NextIdentityForCommand
from ravendb.documents.operations.indexes import PutIndexesOperation
from ravendb.documents.session.event_args import BeforeRequestEventArgs
from ravendb.http.server_node import ServerNode
from ravendb.serverwide.database_record import DatabaseRecord
from ravendb.serverwide.operations.common import CreateDatabaseOperation, DeleteDatabaseOperation
from ravendb.tests.test_base import TestBase, User

RAFT_ID = r"raft-request-id=[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$"


class TestRaftRequestId(TestBase):
    def setUp(self):
        self.sent = []
        super().setUp()
        self.store.get_request_executor().add_on_before_request(self._record)

    def _customize_store(self, store: DocumentStore) -> None:
        super()._customize_store(store)
        # the store hands its listeners to the executor of the server wide operations
        store.add_on_before_request(self._record)

    def _record(self, args: BeforeRequestEventArgs) -> None:
        self.sent.append(f"{args.request.method} {args.url}")

    def _last_sent_to(self, path: str) -> str:
        return next(request for request in reversed(self.sent) if path in request)

    def test_a_command_sent_again_is_applied_once(self):
        executor = self.store.get_request_executor()
        command = PutCompareExchangeValueOperation("john", "users/1", 0).get_command(
            self.store, self.store.conventions, None
        )

        executor.execute_command(command)
        first = command.result
        executor.execute_command(command)

        # index 0 asks to create the value, so applying the command a second time would have been refused
        self.assertTrue(first.successful)
        self.assertTrue(command.result.successful)
        self.assertEqual(first.index, command.result.index)

    def test_every_command_has_an_id_of_its_own(self):
        first = self.store.operations.send(PutCompareExchangeValueOperation("john", "users/1", 0))
        second = self.store.operations.send(PutCompareExchangeValueOperation("john", "users/1", 0))

        self.assertTrue(first.successful)
        self.assertFalse(second.successful)

    def test_the_id_extends_the_query_string_or_starts_one(self):
        self.store.operations.send(PutCompareExchangeValueOperation("john", "users/1", 0))
        self.store.maintenance.send(
            PutIndexesOperation(
                IndexDefinition(name="Users/ByName", maps={"from u in docs.Users select new { u.name }"})
            )
        )

        self.assertRegex(self._last_sent_to("/cmpxchg"), rf"^PUT .*/cmpxchg\?key=john&index=0&{RAFT_ID}")
        self.assertRegex(self._last_sent_to("/admin/indexes"), rf"^PUT .*/admin/indexes\?{RAFT_ID}")

    def test_creating_and_deleting_a_database_is_sent_with_one_id(self):
        name = f"{self.store.database}_raft"

        self.store.maintenance.server.send(CreateDatabaseOperation(DatabaseRecord(name)))
        created = self._last_sent_to("/admin/databases")
        self.store.maintenance.server.send(DeleteDatabaseOperation(name, hard_delete=True))
        deleted = self._last_sent_to("/admin/databases")

        self.assertRegex(created, rf"^PUT .*/admin/databases\?name={name}&replicationFactor=1&{RAFT_ID}")
        self.assertRegex(deleted, rf"^DELETE .*/admin/databases\?{RAFT_ID}")

    def test_only_a_cluster_wide_save_is_sent_with_an_id(self):
        with self.store.open_session() as session:
            session.store(User(name="John"), "users/1")
            session.save_changes()

        self.assertNotIn("raft-request-id", self._last_sent_to("/bulk_docs"))

        cluster_wide = SessionOptions(transaction_mode=TransactionMode.CLUSTER_WIDE)
        with self.store.open_session(session_options=cluster_wide) as session:
            session.store(User(name="Jane"), "users/2")
            session.save_changes()

        self.assertRegex(self._last_sent_to("/bulk_docs"), rf"^POST .*/bulk_docs\?{RAFT_ID}")

    def test_a_broadcast_copy_is_the_same_command_under_the_same_id(self):
        node = ServerNode(self.store.urls[0], self.store.database)
        command = NextIdentityForCommand("users")

        copy = command.prepare_to_broadcast(self.store.conventions)

        self.assertEqual(command.create_request(node).url, copy.create_request(node).url)
        self.assertEqual(command.get_raft_unique_request_id(), copy.get_raft_unique_request_id())
