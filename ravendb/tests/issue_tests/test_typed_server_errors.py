from ravendb import SessionOptions, TransactionMode
from ravendb.documents.operations.patch import PatchOperation, PatchRequest
from ravendb.exceptions.documents.counters import CounterOverflowException
from ravendb.exceptions.documents.patching import JavaScriptException, JavaScriptParseException
from ravendb.exceptions.raven_exceptions import (
    ClusterTransactionConcurrencyException,
    ConcurrencyException,
    InvalidQueryException,
)
from ravendb.infrastructure.entities import User
from ravendb.tests.test_base import TestBase


class TestTypedServerErrors(TestBase):
    def setUp(self):
        super().setUp()
        with self.store.open_session() as session:
            session.store(User(name="John"), "users/1")
            session.save_changes()

    def test_query_with_a_missing_parameter_raises_invalid_query(self):
        with self.store.open_session() as session:
            with self.assertRaises(InvalidQueryException) as raised:
                list(session.advanced.raw_query("from Users where name = $missing", User))

        self.assertIn("missing", str(raised.exception))

    def test_patch_script_that_does_not_parse_raises_javascript_parse_exception(self):
        with self.assertRaises(JavaScriptParseException):
            self.store.operations.send(PatchOperation("users/1", None, PatchRequest("this.name = ;")))

    def test_patch_script_that_throws_raises_javascript_exception(self):
        with self.assertRaises(JavaScriptException) as raised:
            self.store.operations.send(PatchOperation("users/1", None, PatchRequest("throw 'not today';")))

        self.assertNotIsInstance(raised.exception, JavaScriptParseException)
        self.assertIn("not today", str(raised.exception))

    def test_counter_that_exceeds_its_range_raises_counter_overflow(self):
        largest_value = 2**63 - 1
        with self.store.open_session() as session:
            session.counters_for("users/1").increment("likes", largest_value)
            session.save_changes()

        with self.store.open_session() as session:
            session.counters_for("users/1").increment("likes", largest_value)
            with self.assertRaises(CounterOverflowException):
                session.save_changes()

    def test_concurrency_exception_tells_which_document_and_change_vectors(self):
        with self.store.open_session() as first, self.store.open_session() as second:
            first.advanced.use_optimistic_concurrency = True
            stale = first.load("users/1", User)
            loaded_change_vector = first.advanced.get_change_vector_for(stale)

            second.load("users/1", User).name = "changed in between"
            second.save_changes()

            stale.name = "changed too late"
            with self.assertRaises(ConcurrencyException) as raised:
                first.save_changes()

        self.assertEqual("users/1", raised.exception.id)
        self.assertEqual(loaded_change_vector, raised.exception.expected_change_vector)
        self.assertIsNotNone(raised.exception.actual_change_vector)
        self.assertNotEqual(loaded_change_vector, raised.exception.actual_change_vector)

    def test_cluster_transaction_conflict_lists_its_violations(self):
        options = SessionOptions(transaction_mode=TransactionMode.CLUSTER_WIDE)
        with self.store.open_session(session_options=options) as first:
            with self.store.open_session(session_options=options) as second:
                first.advanced.cluster_transaction.create_compare_exchange_value("usernames/john", "first")
                second.advanced.cluster_transaction.create_compare_exchange_value("usernames/john", "second")
                first.save_changes()

                with self.assertRaises(ClusterTransactionConcurrencyException) as raised:
                    second.save_changes()

        (violation,) = raised.exception.concurrency_violations
        self.assertEqual(ClusterTransactionConcurrencyException.ViolationOnType.COMPARE_EXCHANGE, violation.type)
        self.assertEqual("usernames/john", violation.id)
        self.assertEqual(0, violation.expected)
        self.assertGreater(violation.actual, 0)
