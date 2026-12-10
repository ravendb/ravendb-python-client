import unittest

from ravendb.documents.operations.etl.configuration import RavenEtlConfiguration


class TestRavenEtlConfiguration(unittest.TestCase):
    def test_options_are_off_unless_set(self):
        as_json = RavenEtlConfiguration(name="to-archive", connection_string_name="archive").to_json()

        self.assertIs(False, as_json["SkipOverwriteIfUnchanged"])
        self.assertIsNone(as_json["LoadRequestTimeoutInSec"])
        self.assertEqual("Raven", as_json["EtlType"])
        self.assertEqual("archive", as_json["ConnectionStringName"])

    def test_options_are_sent_when_set(self):
        configuration = RavenEtlConfiguration(name="to-archive", connection_string_name="archive")
        configuration.skip_overwrite_if_unchanged = True
        configuration.load_request_timeout_in_sec = 45

        as_json = configuration.to_json()

        self.assertIs(True, as_json["SkipOverwriteIfUnchanged"])
        self.assertEqual(45, as_json["LoadRequestTimeoutInSec"])
