from ravendb.exceptions.documents.bulkinsert import BulkInsertAbortedException
from ravendb.tests.test_base import TestBase


class TestBulkInsertServerError(TestBase):
    def setUp(self):
        super().setUp()

    def test_the_error_the_server_reported_reaches_the_caller(self):
        with self.assertRaises(BulkInsertAbortedException) as raised:
            with self.store.bulk_insert() as bulk_insert:
                bulk_insert.attachments_for("users/missing").store("photo.png", b"\x01\x02\x03")

        self.assertIn("users/missing", str(raised.exception))
