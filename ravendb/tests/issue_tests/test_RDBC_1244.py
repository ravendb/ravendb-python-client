import unittest
from unittest import mock

from ravendb import DocumentStore
from ravendb.infrastructure.entities import User
from ravendb.infrastructure.orders import Company
from ravendb.tests.test_base import TestBase


class TestRDBC1244(TestBase):
    def setUp(self):
        super(TestRDBC1244, self).setUp()

    def test_autocomplete_query_without_options_uses_the_type_of_each_call(self):
        users_subscription = self.store.subscriptions.create_for_options_autocomplete_query(User)
        companies_subscription = self.store.subscriptions.create_for_options_autocomplete_query(Company)

        users_state = self.store.subscriptions.get_subscription_state(users_subscription)
        companies_state = self.store.subscriptions.get_subscription_state(companies_subscription)

        self.assertEqual("from 'Users' as doc", users_state.query)
        self.assertEqual("from 'Companies' as doc", companies_state.query)


class TestAutocompleteQueryDefaultOptions(unittest.TestCase):
    """
    Covers the options sent on create without a server.
    """

    def test_calls_without_options_do_not_share_options(self):
        store = DocumentStore("http://127.0.0.1:8080", "db")
        subscriptions = store.subscriptions

        with mock.patch.object(subscriptions, "create_for_options", return_value="name") as create_for_options:
            subscriptions.create_for_options_autocomplete_query(User)
            subscriptions.create_for_options_autocomplete_query(Company)

        users_options = create_for_options.call_args_list[0].args[0]
        companies_options = create_for_options.call_args_list[1].args[0]

        self.assertIsNot(users_options, companies_options)
        self.assertEqual("from 'Users' as doc", users_options.query)
        self.assertEqual("from 'Companies' as doc", companies_options.query)
