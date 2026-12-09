from ravendb.documents.operations.revisions import RevisionsConfiguration, ConfigureRevisionsOperation
from ravendb.primitives.constants import Documents
from ravendb.tests.test_base import TestBase, User


class TestRavenDB14724(TestBase):
    def setUp(self):
        super(TestRavenDB14724, self).setUp()

    def test_delete_document_and_revisions(self):
        user = User("Raven")
        id_ = "user/1"

        self.setup_revisions_for_collection(self.store, "Users", purge_on_delete=True)

        with self.store.open_session() as session:
            session.store(user, id_)
            session.save_changes()

        with self.store.open_session() as session:
            user = session.load(id_, object_type=User)
            user.age = 10

            session.store(user)
            session.save_changes()

            metadata = session.advanced.get_metadata_for(user)

            self.assertEqual("HasRevisions", metadata[Documents.Metadata.FLAGS])

            revisions = session.advanced.revisions.get_for(id_, object_type=User)
            self.assertEqual(2, len(revisions))

            session.delete(id_)
            session.save_changes()

            configuration = RevisionsConfiguration()
            operation = ConfigureRevisionsOperation(configuration)
            self.store.maintenance.send(operation)

        with self.store.open_session() as session:
            session.store(user, id_)
            session.save_changes()

            self.setup_revisions_for_collection(self.store, "Users", purge_on_delete=True)

        with self.store.open_session() as session:
            user = session.load(id_, object_type=User)
            revisions = session.advanced.revisions.get_for(id_, object_type=User)
            self.assertEqual(0, len(revisions))
