import unittest
from unittest.mock import patch

from shared_config import SharedConfig


class SettingsReaderTests(unittest.TestCase):
    def read(self, payload, *keys):
        with (patch.object(SharedConfig, "_loaded", True),
              patch.object(SharedConfig, "_data", payload),
              patch.object(SharedConfig, "load", side_effect=AssertionError("Must use loaded settings"))):
            return SharedConfig.get_setting_dict(*keys)

    def test_selects_nested_dictionary_without_other_settings(self):
        result = self.read({"bot": {"shadow": {"username": "examplebot"},
                                         "other": {"username": "otherbot"}}}, "bot", "shadow")
        self.assertEqual(result, {"username": "examplebot"})

    def test_missing_key_is_not_silently_replaced(self):
        with self.assertRaises(KeyError):
            self.read({"bot": {"shaow": {}}}, "bot", "shadow")

    def test_rejects_non_dictionary_at_any_level(self):
        for payload in ([], {"bot": []}, {"bot": {"shadow": "value"}}):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                self.read(payload, "bot", "shadow")

    def test_no_keys_returns_all_settings(self):
        payload = {"bot": {"shadow": {}}}
        self.assertEqual(self.read(payload), payload)


if __name__ == "__main__":
    unittest.main()
