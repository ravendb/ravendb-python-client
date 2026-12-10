import logging
from unittest import mock

from ravendb.documents.indexes.definitions import IndexDefinition, IndexLockMode
from ravendb.documents.indexes.index_creation import IndexCreation
from ravendb.documents.operations.indexes import (
    GetIndexesOperation,
    IndexHasChangedOperation,
    PutIndexesOperation,
    SetIndexesLockOperation,
)
from ravendb.tests.test_base import TestBase


def _users_index(name: str) -> IndexDefinition:
    definition = IndexDefinition(name=name)
    definition.maps = ["from user in docs.Users select new { user.name }"]
    return definition


def _index_with_helper(helper_body: str) -> IndexDefinition:
    definition = IndexDefinition(name="Users/ByFormattedName")
    definition.maps = ["from user in docs.Users select new { name = NameFormat.Apply(user.name) }"]
    definition.additional_sources = {
        "NameFormat": f"public static class NameFormat {{ public static string Apply(string name) {{ {helper_body} }} }}"
    }
    return definition


class TestIndexOperations(TestBase):
    def setUp(self):
        super().setUp()

    def test_an_index_with_error_in_its_name_can_be_put(self):
        result = self.store.maintenance.send(PutIndexesOperation(_users_index("Users/ByErrorCode")))
        self.assertEqual("Users/ByErrorCode", result["Results"][0]["Index"])

    def test_get_indexes_returns_the_requested_page(self):
        self.store.maintenance.send(PutIndexesOperation(*[_users_index(f"Users/Index{i}") for i in range(3)]))

        self.assertEqual(2, len(self.store.maintenance.send(GetIndexesOperation(0, 2))))
        self.assertEqual(1, len(self.store.maintenance.send(GetIndexesOperation(2, 2))))

    def test_has_changed_compares_the_whole_definition(self):
        self.store.maintenance.send(PutIndexesOperation(_index_with_helper("return name.ToUpper();")))

        unchanged = IndexHasChangedOperation(_index_with_helper("return name.ToUpper();"))
        self.assertFalse(self.store.maintenance.send(unchanged))

        with_another_helper = IndexHasChangedOperation(_index_with_helper("return name.ToLower();"))
        self.assertTrue(self.store.maintenance.send(with_another_helper))

    def test_executing_no_indexes_sends_nothing(self):
        request_executor = self.store.get_request_executor()

        # Operations go through execute_command. The request counter would also
        # count the executor's own topology updates, which run in the background.
        with mock.patch.object(
            request_executor, "execute_command", wraps=request_executor.execute_command
        ) as execute_command:
            self.store.execute_indexes([])
            with mock.patch.object(logging, "info") as fallback_notice:
                IndexCreation.create_indexes([], self.store)

        fallback_notice.assert_not_called()
        execute_command.assert_not_called()

    def test_lock_mode_cannot_be_set_on_an_auto_index(self):
        with self.assertRaises(ValueError):
            SetIndexesLockOperation(IndexLockMode.LOCKED_IGNORE, "Users/ByName", "Auto/Users/ByName")
