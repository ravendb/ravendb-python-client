from ravendb.documents.indexes.definitions import (
    IndexDefinition,
    IndexLockMode,
    IndexPriority,
    IndexSourceType,
    IndexType,
)
from ravendb.documents.operations.attachments import PutAttachmentOperation
from ravendb.documents.operations.indexes import PutIndexesOperation
from ravendb.documents.operations.statistics import GetEssentialStatisticsOperation
from ravendb.tests.test_base import TestBase, User


class TestEssentialStatistics(TestBase):
    def setUp(self):
        super().setUp()

    def test_reports_the_counts_and_the_basics_of_each_index(self):
        with self.store.open_session() as session:
            for number in range(1, 7):
                session.store(User(name=f"User {number}", age=number), f"users/{number}")
            for number in range(1, 4):
                session.counters_for(f"users/{number}").increment("Likes")
            session.save_changes()

        with self.store.open_session() as session:
            session.delete("users/6")
            session.save_changes()

        for name in ("front.png", "back.png"):
            self.store.operations.send(PutAttachmentOperation("users/1", name, b"\x01\x02\x03", "image/png"))

        index = IndexDefinition(name="Users/ByName")
        index.maps = ["from user in docs.Users select new { user.name }"]
        index.priority = IndexPriority.HIGH
        self.store.maintenance.send(PutIndexesOperation(index))

        statistics = self.store.maintenance.send(GetEssentialStatisticsOperation())

        self.assertEqual(5, statistics.count_of_documents)
        self.assertEqual(1, statistics.count_of_tombstones)
        self.assertEqual(3, statistics.count_of_counter_entries)
        self.assertEqual(2, statistics.count_of_attachments)
        self.assertEqual(1, statistics.count_of_indexes)

        [index_information] = statistics.indexes
        self.assertEqual("Users/ByName", index_information.name)
        self.assertEqual(IndexLockMode.UNLOCK, index_information.lock_mode)
        self.assertEqual(IndexPriority.HIGH, index_information.priority)
        self.assertEqual(IndexType.MAP, index_information.type)
        self.assertEqual(IndexSourceType.DOCUMENTS, index_information.source_type)
