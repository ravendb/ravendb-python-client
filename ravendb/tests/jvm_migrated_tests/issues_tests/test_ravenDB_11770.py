import time
from datetime import datetime, timezone

from ravendb.infrastructure.orders import Company
from ravendb.tests.test_base import TestBase


class TestRavenDB11770(TestBase):
    def setUp(self):
        super(TestRavenDB11770, self).setUp()

    @staticmethod
    def _now() -> datetime:
        # keep the moment apart from the changes made before and after it
        time.sleep(0.05)
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        time.sleep(0.05)
        return now

    def _rename(self, id_: str, name: str) -> None:
        with self.store.open_session() as session:
            company = session.load(id_, Company)
            company.name = name
            session.save_changes()

    def test_can_get_revisions_by_date(self):
        id_ = "users/1"
        self.setup_revisions_for_collection(self.store, "Companies")

        with self.store.open_session() as session:
            session.store(Company(name="Fitzchak"), id_)
            session.save_changes()

        first = self._now()
        for i in range(3):
            self._rename(id_, f"Fitzchak {i}")

        second = self._now()
        for i in range(3):
            self._rename(id_, f"Oren {i}")

        with self.store.open_session() as session:
            revisions = session.advanced.revisions

            self.assertEqual("Fitzchak", revisions.get_by_before_date(id_, first, Company).name)
            self.assertEqual("Fitzchak 2", revisions.get_by_before_date(id_, second, Company).name)
            self.assertEqual("Oren 2", revisions.get_by_before_date(id_, self._now(), Company).name)

            self.assertEqual("Fitzchak", revisions.lazily.get_by_before_date(id_, first, Company).value.name)
