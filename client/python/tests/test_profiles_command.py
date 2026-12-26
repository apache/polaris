#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#

import io
from unittest.mock import patch, MagicMock

from apache_polaris.cli.exceptions import CliError
from cli_test_utils import CLITestBase


class TestProfilesCommand(CLITestBase):
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={"dev": {}, "prod": {}},
    )
    def test_profile_list(self, mock_load_profiles: MagicMock) -> None:
        mock_client = self.build_mock_client()
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "list"])
            output = mock_stdout.getvalue()
            self.assertNotIn("Loading profiles from", output)
            self.assertIn("Polaris profiles:", output)
            self.assertIn(" - dev", output)
            self.assertIn(" - prod", output)

    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={
            "dev": {
                "client_id": "root",
                "client_secret": "s3cr3t",
                "host": "localhost",
                "port": 8181,
                "realm": "",
                "header": "Polaris-Realm",
            }
        },
    )
    def test_profile_get(self, mock_load_profiles: MagicMock) -> None:
        mock_client = self.build_mock_client()
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "get", "dev"])
            output = mock_stdout.getvalue()
            self.assertNotIn("Loading profiles from", output)
            self.assertIn("Polaris profile dev:", output)
            self.assertIn("'client_id': 'root'", output)
            self.assertIn("'host': 'localhost'", output)
            self.assertIn("********", output)
            self.assertNotIn("s3cr3t", output)

    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={"dev": {}},
    )
    def test_profile_get_empty(self, mock_load_profiles: MagicMock) -> None:
        mock_client = self.build_mock_client()
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "get", "dev"])
            output = mock_stdout.getvalue()
        self.assertIn("Polaris profile dev: {}", output)

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={},
    )
    @patch("builtins.input")
    def test_profile_create(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        mock_input.side_effect = [
            "root",
            "s3cr3t",
            "localhost",
            8181,
            "https",
            "",
            "Polaris-Realm",
            "",
        ]
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "create", "dev"])
            output = mock_stdout.getvalue()
            self.assertIn("Polaris profile dev created successfully.", output)
        mock_input.assert_any_call("Polaris Client Secret: ")
        mock_save_profiles.assert_called_once()
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertEqual(saved["scheme"], "https")
        self.assertNotIn("catalog_url", saved)

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={},
    )
    @patch("builtins.input")
    def test_profile_create_sets_catalog_url(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        mock_input.side_effect = [
            "root",
            "s3cr3t",
            "localhost",
            8181,
            "https",
            "",
            "Polaris-Realm",
            "https://proxy.example.com/iceberg",
        ]
        with patch("sys.stdout", new_callable=io.StringIO):
            self.mock_execute(mock_client, ["profiles", "create", "dev"])
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertEqual(saved["catalog_url"], "https://proxy.example.com/iceberg")

    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={"dev": {}},
    )
    def test_profile_create_existing_fails(
        self, mock_load_profiles: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()

        with self.assertRaises(CliError):
            self.mock_execute(mock_client, ["profiles", "create", "dev"])

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={
            "dev": {
                "client_id": "root",
                "client_secret": "s3cr3t",
                "host": "localhost",
                "port": 8181,
                "realm": "",
                "header": "Polaris-Realm",
            }
        },
    )
    def test_profile_delete(
        self,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "delete", "dev"])
            output = mock_stdout.getvalue()
            self.assertIn("Polaris profile dev deleted successfully.", output)
        mock_save_profiles.assert_called_once()

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        # A fresh dict per call, because _delete_profile mutates what it is given.
        side_effect=lambda: {
            "dev": {"host": "dev-host"},
            "prod": {"host": "prod-host"},
        },
    )
    def test_profile_delete_uses_the_positional_not_the_profile_option(
        self,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()

        # --profile selects the profile to connect with; the positional names the profile
        # to act on. The two must not be confused for a destructive subcommand, and the
        # target must not depend on the order the two are written in.
        for argv in (
            ["profiles", "delete", "prod", "--profile", "dev"],
            ["--profile", "dev", "profiles", "delete", "prod"],
        ):
            with self.subTest(argv=argv):
                mock_save_profiles.reset_mock()
                with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
                    self.mock_execute(mock_client, argv)
                    output = mock_stdout.getvalue()

                self.assertIn("Polaris profile prod deleted successfully.", output)
                saved_profiles = mock_save_profiles.call_args[0][0]
                self.assertNotIn("prod", saved_profiles)
                self.assertIn("dev", saved_profiles)

    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        side_effect=lambda: {
            "dev": {"host": "dev-host"},
            "prod": {"host": "prod-host"},
        },
    )
    def test_profile_get_uses_the_positional_not_the_profile_option(
        self,
        mock_load_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()

        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(
                mock_client, ["profiles", "get", "prod", "--profile", "dev"]
            )
            output = mock_stdout.getvalue()

        self.assertIn("Polaris profile prod:", output)
        self.assertIn("prod-host", output)
        self.assertNotIn("dev-host", output)

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={
            "dev": {
                "client_id": "root",
                "client_secret": "s3cr3t",
                "host": "localhost",
                "port": 8181,
                "realm": "",
                "header": "Polaris-Realm",
            }
        },
    )
    @patch("builtins.input")
    def test_profile_update(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        mock_input.side_effect = [
            "new-id",
            "new-secret",
            "newhost",
            9090,
            "https",
            "myrealm",
            "Polaris-Realm",
            "",
        ]
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "update", "dev"])
            output = mock_stdout.getvalue()
            self.assertIn("Polaris profile dev updated successfully.", output)
        mock_input.assert_any_call(
            "Enter Polaris Client Secret (empty to reuse previous value): "
        )
        mock_save_profiles.assert_called_once()
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertEqual(saved["scheme"], "https")

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={
            "dev": {
                "client_id": "root",
                "client_secret": "s3cr3t",
                "host": "localhost",
                "port": 8181,
                "scheme": "http",
                "realm": "POLARIS",
                "header": "Polaris-Realm",
                "catalog_url": "https://proxy.example.com/iceberg",
            }
        },
    )
    @patch("builtins.input", return_value="")
    def test_profile_update_keeps_catalog_url(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        with patch("sys.stdout", new_callable=io.StringIO):
            self.mock_execute(mock_client, ["profiles", "update", "dev"])
        mock_save_profiles.assert_called_once()
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertEqual(saved["catalog_url"], "https://proxy.example.com/iceberg")
        self.assertEqual(saved["host"], "localhost")

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={
            "dev": {
                "client_id": "root",
                "client_secret": "s3cr3t",
                "host": "localhost",
                "port": 8181,
                "scheme": "http",
                "realm": "POLARIS",
                "header": "Polaris-Realm",
                "catalog_url": "https://old.example.com/iceberg",
            }
        },
    )
    @patch("builtins.input")
    def test_profile_update_sets_catalog_url(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        mock_input.side_effect = [
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            "https://new.example.com/iceberg",
        ]
        with patch("sys.stdout", new_callable=io.StringIO):
            self.mock_execute(mock_client, ["profiles", "update", "dev"])
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertEqual(saved["catalog_url"], "https://new.example.com/iceberg")

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={
            "dev": {
                "client_id": "root",
                "client_secret": "s3cr3t",
                "host": "localhost",
                "port": 8181,
                "scheme": "http",
                "realm": "POLARIS",
                "header": "Polaris-Realm",
                "catalog_url": "https://old.example.com/iceberg",
            }
        },
    )
    @patch("builtins.input")
    def test_profile_update_clears_catalog_url(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        mock_input.side_effect = ["", "", "", "", "", "", "", "none"]
        with patch("sys.stdout", new_callable=io.StringIO):
            self.mock_execute(mock_client, ["profiles", "update", "dev"])
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertNotIn("catalog_url", saved)

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={"dev": {}},
    )
    def test_profile_missing_fails(
        self,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()

        for subcommand in ("delete", "get", "update"):
            with self.subTest(subcommand=subcommand):
                self.check_exception(
                    lambda: self.mock_execute(
                        mock_client, ["profiles", subcommand, "prod"]
                    ),
                    "Profile prod does not exist.",
                )
        mock_save_profiles.assert_not_called()

    @patch("apache_polaris.cli.command.profiles.save_profiles")
    @patch(
        "apache_polaris.cli.command.profiles.load_profiles",
        return_value={},
    )
    @patch("builtins.input")
    def test_profile_create_rejects_invalid_scheme_and_reprompts(
        self,
        mock_input: MagicMock,
        mock_load_profiles: MagicMock,
        mock_save_profiles: MagicMock,
    ) -> None:
        mock_client = self.build_mock_client()
        mock_input.side_effect = [
            "root",
            "s3cr3t",
            "localhost",
            8181,
            "ftp",
            "https",
            "",
            "Polaris-Realm",
            "",
        ]
        with patch("sys.stdout", new_callable=io.StringIO) as mock_stdout:
            self.mock_execute(mock_client, ["profiles", "create", "dev"])
            output = mock_stdout.getvalue()
            self.assertIn("Invalid scheme 'ftp'", output)
        mock_save_profiles.assert_called_once()
        saved = mock_save_profiles.call_args[0][0]["dev"]
        self.assertEqual(saved["scheme"], "https")
