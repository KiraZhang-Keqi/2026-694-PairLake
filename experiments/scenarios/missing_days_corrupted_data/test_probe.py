"""Focused tests for the probe's metadata isolation."""

import importlib.util
import os
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch


spec = importlib.util.spec_from_file_location("issue74_probe", Path(__file__).with_name("probe.py"))
probe = importlib.util.module_from_spec(spec)
spec.loader.exec_module(probe)


class MetadataIsolationTest(unittest.TestCase):
    def test_existing_metadata_connection_is_rejected(self):
        with patch.object(probe.meta_log, "_conn", MagicMock(closed=False)), \
                patch.object(probe.psycopg2, "connect") as connect:
            with self.assertRaisesRegex(RuntimeError, "already open"):
                probe.create_metadata_database("issue74_test")
            connect.assert_not_called()

    def test_only_new_database_receives_metadata(self):
        admin = MagicMock()
        isolated = MagicMock()
        cursor = isolated.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("issue74_test",)
        with patch.object(probe.meta_log, "_conn", None), \
                patch.object(probe.meta_log, "connect", return_value=isolated), \
                patch.object(probe.meta_log, "register_datasets") as register, \
                patch.object(probe.psycopg2, "connect", return_value=admin), \
                patch.dict(os.environ, {"POSTGRES_DB": "shared", "POSTGRES_USER": "test",
                                        "POSTGRES_PASSWORD": "test"}):
            probe.create_metadata_database("issue74_test")
            self.assertEqual(os.environ["POSTGRES_DB"], "issue74_test")
            register.assert_called_once()
            admin.close.assert_called_once()

    def test_wrong_database_is_rejected(self):
        admin = MagicMock()
        isolated = MagicMock()
        cursor = isolated.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("shared",)
        with patch.object(probe.meta_log, "_conn", None), \
                patch.object(probe.meta_log, "connect", return_value=isolated), \
                patch.object(probe.meta_log, "register_datasets") as register, \
                patch.object(probe.psycopg2, "connect", return_value=admin), \
                patch.dict(os.environ, {"POSTGRES_DB": "shared", "POSTGRES_USER": "test",
                                        "POSTGRES_PASSWORD": "test"}):
            with self.assertRaisesRegex(RuntimeError, "not using the scenario database"):
                probe.create_metadata_database("issue74_test")
            register.assert_not_called()


if __name__ == "__main__":
    unittest.main()
