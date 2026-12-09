import unittest

from ravendb import DocumentStore
from ravendb.documents.subscriptions.options import SubscriptionWorkerOptions
from ravendb.documents.subscriptions.worker import SubscriptionWorkerState


class TestClosingTheStoreWithOpenWorkers(unittest.TestCase):
    def test_closing_the_store_closes_every_worker_that_is_still_open(self):
        store = DocumentStore("http://127.0.0.1:8080", "db")
        store.initialize()
        workers = [
            store.subscriptions.get_subscription_worker(SubscriptionWorkerOptions(name)) for name in ("first", "second")
        ]

        store.close()

        self.assertEqual([SubscriptionWorkerState.STOPPED] * 2, [worker.status.state for worker in workers])
        self.assertTrue(store.disposed)
