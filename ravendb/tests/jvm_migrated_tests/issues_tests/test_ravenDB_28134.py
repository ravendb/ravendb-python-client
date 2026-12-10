import unittest

from ravendb.documents.data_archival import ArchivedDataProcessingBehavior
from ravendb.documents.subscriptions.options import SubscriptionCreationOptions, SubscriptionUpdateOptions
from ravendb.infrastructure.orders import Company
from ravendb.tests.test_base import TestBase


class TestRavenDB28134(TestBase):
    def setUp(self):
        super(TestRavenDB28134, self).setUp()

    def test_create_for_class_keeps_pin_to_mentor_node_and_archived_data_processing_behavior(self):
        name = self.store.subscriptions.create_for_class(
            Company,
            SubscriptionCreationOptions(
                mentor_node="A",
                pin_to_mentor_node=True,
                archived_data_processing_behavior=ArchivedDataProcessingBehavior.ARCHIVED_ONLY,
            ),
        )

        state = self.store.subscriptions.get_subscription_state(name)
        self.assertEqual("A", state.mentor_node)
        self.assertTrue(state.pin_to_mentor_node)
        self.assertEqual(ArchivedDataProcessingBehavior.ARCHIVED_ONLY, state.archived_data_processing_behavior)

    def test_create_keeps_disabled(self):
        name = self.store.subscriptions.create_for_options(
            SubscriptionCreationOptions(query="from Users", disabled=True)
        )

        state = self.store.subscriptions.get_subscription_state(name)
        self.assertTrue(state.disabled)

    def test_create_keeps_archived_data_processing_behavior(self):
        name = self.store.subscriptions.create_for_options(
            SubscriptionCreationOptions(
                query="from Users",
                archived_data_processing_behavior=ArchivedDataProcessingBehavior.ARCHIVED_ONLY,
            )
        )

        state = self.store.subscriptions.get_subscription_state(name)
        self.assertEqual(ArchivedDataProcessingBehavior.ARCHIVED_ONLY, state.archived_data_processing_behavior)

    def test_update_keeps_stored_archived_data_processing_behavior(self):
        name = self.store.subscriptions.create_for_options(
            SubscriptionCreationOptions(
                query="from Users",
                archived_data_processing_behavior=ArchivedDataProcessingBehavior.ARCHIVED_ONLY,
            )
        )

        self.store.subscriptions.update(SubscriptionUpdateOptions(name=name, query="from Users where Age > 1"))

        state = self.store.subscriptions.get_subscription_state(name)
        self.assertEqual("from Users where Age > 1", state.query)
        self.assertEqual(ArchivedDataProcessingBehavior.ARCHIVED_ONLY, state.archived_data_processing_behavior)

    def test_update_with_create_new_keeps_archived_data_processing_behavior(self):
        self.store.subscriptions.update(
            SubscriptionUpdateOptions(
                name="NewSubscription",
                query="from Users",
                create_new=True,
                archived_data_processing_behavior=ArchivedDataProcessingBehavior.ARCHIVED_ONLY,
            )
        )

        state = self.store.subscriptions.get_subscription_state("NewSubscription")
        self.assertEqual(ArchivedDataProcessingBehavior.ARCHIVED_ONLY, state.archived_data_processing_behavior)

    def test_update_can_change_archived_data_processing_behavior(self):
        name = self.store.subscriptions.create_for_options(SubscriptionCreationOptions(query="from Users"))

        self.store.subscriptions.update(
            SubscriptionUpdateOptions(
                name=name, archived_data_processing_behavior=ArchivedDataProcessingBehavior.ARCHIVED_ONLY
            )
        )

        state = self.store.subscriptions.get_subscription_state(name)
        self.assertEqual("from Users", state.query)
        self.assertEqual(ArchivedDataProcessingBehavior.ARCHIVED_ONLY, state.archived_data_processing_behavior)


class TestSubscriptionOptionsJson(unittest.TestCase):
    """
    Covers the request body of create and update without a server.
    """

    def test_create_sends_all_settings(self):
        json_dict = SubscriptionCreationOptions(
            query="from Users",
            mentor_node="A",
            disabled=True,
            pin_to_mentor_node=True,
            archived_data_processing_behavior=ArchivedDataProcessingBehavior.INCLUDE_ARCHIVED,
        ).to_json()

        self.assertEqual("A", json_dict["MentorNode"])
        self.assertTrue(json_dict["Disabled"])
        self.assertTrue(json_dict["PinToMentorNode"])
        self.assertEqual("IncludeArchived", json_dict["ArchivedDataProcessingBehavior"])

    def test_create_sends_defaults(self):
        json_dict = SubscriptionCreationOptions(query="from Users").to_json()

        self.assertFalse(json_dict["Disabled"])
        self.assertFalse(json_dict["PinToMentorNode"])
        self.assertIsNone(json_dict["ArchivedDataProcessingBehavior"])

    def test_update_leaves_out_settings_that_are_not_set(self):
        json_dict = SubscriptionUpdateOptions(name="sub", query="from Users").to_json()

        self.assertNotIn("Disabled", json_dict)
        self.assertNotIn("PinToMentorNode", json_dict)
        self.assertNotIn("ArchivedDataProcessingBehavior", json_dict)

    def test_update_sends_settings_that_are_set(self):
        json_dict = SubscriptionUpdateOptions(
            name="sub",
            disabled=False,
            pin_to_mentor_node=False,
            archived_data_processing_behavior=ArchivedDataProcessingBehavior.ARCHIVED_ONLY,
        ).to_json()

        self.assertFalse(json_dict["Disabled"])
        self.assertFalse(json_dict["PinToMentorNode"])
        self.assertEqual("ArchivedOnly", json_dict["ArchivedDataProcessingBehavior"])
