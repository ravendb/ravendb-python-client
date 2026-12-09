from ravendb import DocumentsChanges
from ravendb.infrastructure.entities import User
from ravendb.tests.test_base import TestBase


class TestRDBC835(TestBase):
    def setUp(self):
        super(TestRDBC835, self).setUp()

    def test_what_changed_gives_documents_changes_for_every_kind_of_change(self):
        with self.store.open_session() as session:
            user = User(name="John")
            session.store(user, "users/1")

            added = session.advanced.what_changed()["users/1"]
            self.assertEqual(1, len(added))
            self.assertIsInstance(added[0], DocumentsChanges)
            self.assertEqual(DocumentsChanges.ChangeType.DOCUMENT_ADDED, added[0].change)
            session.save_changes()

            user.name = "Jane"
            changed = session.advanced.what_changed()["users/1"]
            self.assertEqual(1, len(changed))
            self.assertIsInstance(changed[0], DocumentsChanges)
            self.assertEqual(DocumentsChanges.ChangeType.FIELD_CHANGED, changed[0].change)
            self.assertEqual("name", changed[0].field_name)
            self.assertEqual("John", changed[0].field_old_value)
            self.assertEqual("Jane", changed[0].field_new_value)
            self.assertEqual("name", changed[0].field_full_name)
            session.save_changes()

            session.delete(user)
            deleted = session.advanced.what_changed()["users/1"]
            self.assertEqual(1, len(deleted))
            self.assertIsInstance(deleted[0], DocumentsChanges)
            self.assertEqual(DocumentsChanges.ChangeType.DOCUMENT_DELETED, deleted[0].change)

    def test_what_changed_and_what_changed_for_give_the_same_change(self):
        with self.store.open_session() as session:
            user = User(name="John", age=30)
            session.store(user, "users/1")
            session.save_changes()

            user.age = 31
            of_the_session = session.advanced.what_changed()["users/1"]
            of_the_entity = session.advanced.what_changed_for(user)

            self.assertEqual(1, len(of_the_session))
            self.assertEqual(1, len(of_the_entity))
            self.assertEqual(vars(of_the_session[0]), vars(of_the_entity[0]))

    def test_a_change_still_reads_under_the_keys_of_the_dict_it_used_to_be(self):
        with self.store.open_session() as session:
            user = User(name="John")
            session.store(user, "users/1")
            session.save_changes()

            user.name = "Jane"
            change = session.advanced.what_changed()["users/1"][0]

            self.assertEqual(DocumentsChanges.ChangeType.FIELD_CHANGED, change["change"])
            self.assertEqual("name", change["field_name"])
            self.assertEqual("John", change["old_value"])
            self.assertEqual("Jane", change["new_value"])
            self.assertEqual(change.field_path, change["field_path"])
