from datetime import timedelta

from ravendb.documents.operations.misc import DeleteByQueryOperation, QueryOperationOptions
from ravendb.documents.operations.operation import BulkOperationResult
from ravendb.documents.operations.patch import PatchByQueryOperation, PatchStatus
from ravendb.tests.test_base import TestBase, User


class TestByQueryOperationResult(TestBase):
    def setUp(self):
        super().setUp()
        with self.store.open_session() as session:
            for number in range(1, 4):
                session.store(User(name=f"User {number}", age=number), f"users/{number}")
            session.save_changes()

        # the queries below filter on age, so they run over this index once it has caught up
        with self.store.open_session() as session:
            list(session.query(object_type=User).wait_for_non_stale_results().where_greater_than("age", 0))

        self.with_details = QueryOperationOptions(allow_stale=False, retrieve_details=True)

    def test_patch_by_query_reports_what_it_did_to_each_document(self):
        operation = self.store.operations.send_async(
            PatchByQueryOperation("from Users where age > 1 update { this.age = 3 }", self.with_details)
        )

        result = operation.wait_for_completion()

        self.assertEqual(2, result.total)
        self.assertEqual("Processed 2 items.", result.message)
        self.assertEqual(
            {"users/2": PatchStatus.PATCHED, "users/3": PatchStatus.NOT_MODIFIED},
            {detail.id: detail.status for detail in result.details},
        )
        patched = next(detail for detail in result.details if detail.id == "users/2")
        with self.store.open_session() as session:
            self.assertEqual(patched.change_vector, session.advanced.get_change_vector_for(session.load("users/2")))

    def test_delete_by_query_reports_each_deleted_document(self):
        operation = self.store.operations.send_async(
            DeleteByQueryOperation("from Users where age > 1", self.with_details)
        )

        result = operation.wait_for_completion()

        self.assertEqual(2, result.total)
        self.assertEqual(["users/2", "users/3"], sorted(detail.id for detail in result.details))
        for detail in result.details:
            self.assertIsInstance(detail, BulkOperationResult.DeleteDetails)
            self.assertGreater(detail.etag, 0)

    def test_details_stay_empty_unless_asked_for(self):
        operation = self.store.operations.send_async(DeleteByQueryOperation("from Users where age > 1"))

        result = operation.wait_for_completion()

        self.assertEqual(2, result.total)
        self.assertEqual([], result.details)

    def test_wait_for_completion_gives_up_once_the_timeout_runs_out(self):
        # three documents at two a second keep the operation running for about a second
        rate_limited = QueryOperationOptions(max_ops_per_sec=2)
        operation = self.store.operations.send_async(
            PatchByQueryOperation("from Users update { this.age = 0 }", rate_limited)
        )

        with self.assertRaises(TimeoutError):
            operation.wait_for_completion(timedelta(milliseconds=100))

        self.assertEqual(3, operation.wait_for_completion().total)
