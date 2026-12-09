import os
import unittest
from threading import Event

from ravendb.documents.subscriptions.options import SubscriptionWorkerOptions
from ravendb.infrastructure.entities import User
from ravendb.tests.test_base import TestBase


class TestRevisionsSubscriptions(TestBase):
    def setUp(self):
        super(TestRevisionsSubscriptions, self).setUp()

    @unittest.skipIf(os.environ.get("RAVENDB_LICENSE") is None, "Insufficient license permissions. Skipping on CI/CD.")
    def test_plain_revisions_subscriptions(self):
        name = self.store.subscriptions.create_for_revisions(User)
        self.assertEqual(
            "from 'Users' (Revisions = true) as doc", self.store.subscriptions.get_subscription_state(name).query
        )

        self.setup_revisions_for_collection(self.store, "Users")
        for version in ("first", "second", "third"):
            with self.store.open_session() as session:
                session.store(User(name=version), "users/1")
                session.save_changes()

        changes = []
        received_all = Event()

        def process(batch) -> None:
            for item in batch.items:
                revision = item.result
                changes.append(
                    (
                        revision.previous.name if revision.previous else None,
                        revision.current.name if revision.current else None,
                    )
                )
            if len(changes) >= 3:
                received_all.set()

        with self.store.subscriptions.get_subscription_worker_for_revisions(
            SubscriptionWorkerOptions(name), User
        ) as worker:
            worker.run(process)
            self.assertTrue(received_all.wait(15))

        self.assertEqual([(None, "first"), ("first", "second"), ("second", "third")], changes)
