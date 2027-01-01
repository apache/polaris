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
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Optional
from unittest.mock import call, patch, MagicMock, mock_open

import yaml

from cli_test_utils import CLITestBase, INVALID_ARGS
from apache_polaris.cli.command.setup import SetupCommand
from apache_polaris.cli.constants import Subcommands, UNIT_SEPARATOR
from apache_polaris.cli.exceptions import CliError, CLI_ERROR_EXIT_CODE
from apache_polaris.sdk.catalog.exceptions import NotFoundException
from apache_polaris.sdk.management import (
    PolarisCatalog,
    ExternalCatalog,
    CatalogProperties,
    ConnectionConfigInfo,
    FileStorageConfigInfo,
    AzureStorageConfigInfo,
    AwsStorageConfigInfo,
)
from apache_polaris.sdk.catalog import GetNamespaceResponse


class TestSetupCommand(CLITestBase):
    def test_setup_validation(self) -> None:
        mock_client = self.build_mock_client()
        # Missing setup config
        with self.assertRaises(SystemExit) as cm:
            with patch("sys.stderr", new_callable=io.StringIO):
                self.mock_execute(mock_client, ["setup", "apply"])
        self.assertEqual(cm.exception.code, INVALID_ARGS)

    @patch(
        "apache_polaris.cli.command.setup.open",
        new_callable=mock_open,
        read_data=(
            "principal_roles:\n"
            "  - quickstart_user_role\n"
            "principals:\n"
            "  quickstart_user:\n"
            "    roles:\n"
            "      - quickstart_user_role"
        ),
    )
    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_apply_dry_run(
        self, mock_isfile: MagicMock, mock_file: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        self.mock_execute(mock_client, ["setup", "apply", "config.yaml", "--dry-run"])
        mock_client.list_principals.assert_called()

    def test_setup_apply_succeeds_without_failures(self) -> None:
        mock_client = self.build_mock_client()
        mock_client.list_principal_roles.return_value.roles = []
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            setup_config="config.yaml",
            _config_cache={"principal_roles": ["successful-role"]},
        )

        command.execute(mock_client)

        self.assertEqual(command._failure_count, 0)
        mock_client.create_principal_role.assert_called_once()

    def test_setup_apply_treats_empty_sections_as_empty(self) -> None:
        # YAML parses a key without a value, e.g. "namespaces:", as None
        catalog = (
            "catalogs:\n"
            "  - name: demo\n"
            "    storage_type: file\n"
            "    default_base_location: file:///tmp/demo\n"
        )
        policy = (
            "    policies:\n"
            "      compaction:\n"
            "        namespace: sales\n"
            "        type: system.data-compaction\n"
            "        content: {}\n"
            "        attach:\n"
        )
        configs = {
            "catalogs": "catalogs:\n",
            "namespaces": f"{catalog}    namespaces:\n",
            "policies": f"{catalog}    policies:\n",
            "policy body": f"{catalog}    policies:\n      compaction:\n",
            "policy attach": f"{catalog}{policy}",
            "principal body": "principals:\n  alice:\n",
            "role body": f"{catalog}    roles:\n      reader:\n",
            "role assign_to": f"{catalog}    roles:\n      reader:\n        assign_to:\n",
            "role privileges": f"{catalog}    roles:\n      reader:\n        privileges:\n",
            "role catalog privileges": (
                f"{catalog}    roles:\n      reader:\n        privileges:\n"
                "          catalog:\n"
            ),
            "role namespace privileges": (
                f"{catalog}    roles:\n      reader:\n        privileges:\n"
                "          namespace:\n"
            ),
            "privileges of a namespace": (
                f"{catalog}    roles:\n      reader:\n        privileges:\n"
                "          namespace:\n            sales:\n"
            ),
        }
        for section, config in configs.items():
            with (
                self.subTest(section=section),
                patch("apache_polaris.cli.command.setup.PolicyAPI") as mock_policy_api,
            ):
                mock_policy_api.return_value.load_policy.side_effect = (
                    NotFoundException()
                )
                mock_client = self.build_mock_client()
                mock_client.list_catalogs.return_value.catalogs = []
                mock_client.list_catalog_roles.return_value.roles = []
                mock_client.list_principals.return_value.principals = []
                credentials = mock_client.create_principal.return_value.credentials
                credentials.client_id = "client-id"
                credentials.client_secret.get_secret_value.return_value = "secret"
                command = SetupCommand(
                    setup_subcommand=Subcommands.APPLY,
                    setup_config="config.yaml",
                    _config_cache=yaml.safe_load(config),
                )

                with patch("sys.stdout", new_callable=io.StringIO):
                    command.execute(mock_client)

                self.assertEqual(command._failure_count, 0)
                self.assertEqual(
                    mock_client.create_catalog.call_count, int("- name: demo" in config)
                )
                self.assertEqual(
                    mock_client.create_catalog_role.call_count, int("reader:" in config)
                )
                self.assertEqual(
                    mock_client.create_principal.call_count, int("alice:" in config)
                )
                # A policy without a body has no namespace, so it is skipped
                self.assertEqual(
                    mock_policy_api.return_value.create_policy.call_count,
                    int("namespace: sales" in config),
                )

    def test_setup_apply_skips_principal_role_without_name(self) -> None:
        mock_client = self.build_mock_client()
        mock_client.list_principal_roles.return_value.roles = []
        command = SetupCommand(setup_subcommand=Subcommands.APPLY)

        with self.assertLogs(
            "apache_polaris.cli.command.setup", level="WARNING"
        ) as logs:
            command._create_principal_roles(
                mock_client, [{"properties": {"team": "analytics"}}]
            )

        mock_client.create_principal_role.assert_not_called()
        self.assertIn("Skipping principal role with no name", logs.output[0])

    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_dry_run_reports_lookup_failures(
        self, mock_isfile: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        mock_client.list_principals.side_effect = RuntimeError("listing unavailable")
        setup_yaml = "principals:\n  quickstart_user: {}"

        with (
            patch(
                "apache_polaris.cli.command.setup.open",
                mock_open(read_data=setup_yaml),
            ),
            self.assertRaises(CliError) as cm,
        ):
            self.mock_execute(
                mock_client,
                ["setup", "apply", "config.yaml", "--dry-run"],
            )

        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        self.assertIn("setup errors: 1", str(cm.exception))
        mock_client.create_principal.assert_not_called()

    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_dry_run_reports_missing_role_assignments(
        self, mock_isfile: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        setup_yaml = "principals:\n  user:\n    roles:\n      - missing-role"

        with (
            patch(
                "apache_polaris.cli.command.setup.open",
                mock_open(read_data=setup_yaml),
            ),
            self.assertRaises(CliError) as cm,
        ):
            self.mock_execute(
                mock_client,
                ["setup", "apply", "config.yaml", "--dry-run"],
            )

        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        self.assertIn("setup errors: 1", str(cm.exception))

    def test_setup_dry_run_ignores_missing_catalog_roles(self) -> None:
        mock_client = self.build_mock_client()
        mock_client.list_catalog_roles.side_effect = RuntimeError("(404)")
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            dry_run=True,
        )

        self.assertEqual(
            command._get_existing_catalog_roles(mock_client, "new-catalog"), set()
        )
        self.assertEqual(command._failure_count, 0)

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_dry_run_reports_policy_lookup_failures(
        self, mock_policy_api: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_policy_api.return_value.load_policy.side_effect = RuntimeError(
            "listing unavailable"
        )
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            dry_run=True,
        )

        command._create_policies_and_attachments(
            mock_client,
            "catalog",
            {
                "policy": {
                    "namespace": "namespace",
                    "type": "data-compaction",
                    "content": {},
                }
            },
            dry_run=True,
        )

        self.assertEqual(command._failure_count, 1)

    def _prepare_policy_file_setup(
        self,
        directory: str,
        mock_policy_api: MagicMock,
        mock_catalog_api: MagicMock,
    ) -> tuple[MagicMock, MagicMock, Path]:
        policy_api = mock_policy_api.return_value
        policy_api.load_policy.side_effect = NotFoundException()
        mock_catalog_api.return_value.list_namespaces.return_value = SimpleNamespace(
            namespaces=[["ns"]], next_page_token=None
        )
        mock_client = self.build_mock_client()
        mock_client.list_catalogs.return_value.catalogs = [SimpleNamespace(name="demo")]
        config = Path(directory) / "setup.yaml"
        config.write_text(
            """catalogs:
  - name: demo
    policies:
      - name: expiry
        namespace: [ns]
        type: system.snapshot-expiry
        file: expiry.json
        attach:
          - type: namespace
            path: ns
""",
            encoding="utf-8",
        )
        return mock_client, policy_api, config

    @patch("apache_polaris.cli.command.setup.PoliciesCommand")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_dry_run_reports_missing_policy_file(
        self,
        mock_policy_api: MagicMock,
        mock_catalog_api: MagicMock,
        mock_attachment_command: MagicMock,
    ) -> None:
        with TemporaryDirectory() as directory:
            mock_client, policy_api, config = self._prepare_policy_file_setup(
                directory, mock_policy_api, mock_catalog_api
            )
            with self.assertLogs(
                "apache_polaris.cli.command.setup", level="INFO"
            ) as logs:
                with self.assertRaises(CliError) as cm:
                    self.mock_execute(
                        mock_client, ["setup", "apply", str(config), "--dry-run"]
                    )
        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        output = "\n".join(logs.output)
        self.assertIn("expiry.json", output)
        self.assertNotIn("Would create policy expiry", output)
        self.assertNotIn("Would attach policy", output)
        policy_api.create_policy.assert_not_called()
        mock_attachment_command.assert_not_called()

    @patch("apache_polaris.cli.command.setup.PoliciesCommand")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_dry_run_reports_malformed_policy_file(
        self,
        mock_policy_api: MagicMock,
        mock_catalog_api: MagicMock,
        mock_attachment_command: MagicMock,
    ) -> None:
        with TemporaryDirectory() as directory:
            mock_client, policy_api, config = self._prepare_policy_file_setup(
                directory, mock_policy_api, mock_catalog_api
            )
            config.with_name("expiry.json").write_text(
                "{ invalid json", encoding="utf-8"
            )
            with self.assertLogs(
                "apache_polaris.cli.command.setup", level="INFO"
            ) as logs:
                with self.assertRaises(CliError) as cm:
                    self.mock_execute(
                        mock_client, ["setup", "apply", str(config), "--dry-run"]
                    )
        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        output = "\n".join(logs.output)
        self.assertIn("expiry.json", output)
        self.assertNotIn("Would create policy expiry", output)
        self.assertNotIn("Would attach policy", output)
        policy_api.create_policy.assert_not_called()
        mock_attachment_command.assert_not_called()

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_continues_after_unserializable_policy_content(
        self, mock_policy_api: MagicMock, mock_catalog_api: MagicMock
    ) -> None:
        with TemporaryDirectory() as directory:
            mock_client, policy_api, config = self._prepare_policy_file_setup(
                directory, mock_policy_api, mock_catalog_api
            )
            # YAML parses the unquoted date as a date object, which JSON cannot hold
            config.write_text(
                """catalogs:
  - name: demo
    policies:
      - name: bad
        namespace: [ns]
        type: system.snapshot-expiry
        content: {since: 2026-01-01}
      - name: good
        namespace: [ns]
        type: system.snapshot-expiry
        content: {enable: true}
""",
                encoding="utf-8",
            )
            with self.assertLogs(
                "apache_polaris.cli.command.setup", level="INFO"
            ) as logs:
                with self.assertRaises(CliError) as cm:
                    self.mock_execute(
                        mock_client, ["setup", "apply", str(config), "--dry-run"]
                    )
            self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
            output = "\n".join(logs.output)
            self.assertNotIn("Would create policy bad", output)
            self.assertIn("Would create policy good", output)
            policy_api.create_policy.assert_not_called()

            with self.assertRaises(CliError) as cm:
                self.mock_execute(mock_client, ["setup", "apply", str(config)])
            self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        policy_api.create_policy.assert_called_once()
        request = policy_api.create_policy.call_args.kwargs["create_policy_request"]
        self.assertEqual(request.name, "good")

    @patch("apache_polaris.cli.command.setup.PoliciesCommand")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_apply_and_dry_run_accept_valid_policy_file(
        self,
        mock_policy_api: MagicMock,
        mock_catalog_api: MagicMock,
        mock_attachment_command: MagicMock,
    ) -> None:
        valid_json = '{"enable": true}'
        with TemporaryDirectory() as directory:
            mock_client, policy_api, config = self._prepare_policy_file_setup(
                directory, mock_policy_api, mock_catalog_api
            )
            config.with_name("expiry.json").write_text(valid_json, encoding="utf-8")
            with self.assertLogs(
                "apache_polaris.cli.command.setup", level="INFO"
            ) as logs:
                self.mock_execute(
                    mock_client, ["setup", "apply", str(config), "--dry-run"]
                )
            output = "\n".join(logs.output)
            self.assertIn("Would create policy expiry", output)
            self.assertIn("Would attach policy", output)
            policy_api.create_policy.assert_not_called()
            mock_attachment_command.assert_not_called()

            self.mock_execute(mock_client, ["setup", "apply", str(config)])
        policy_api.create_policy.assert_called_once()
        request = policy_api.create_policy.call_args.kwargs["create_policy_request"]
        self.assertEqual(request.content, valid_json)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_dry_run_namespace_detects_existing_namespaces(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        def list_namespaces(
            prefix: str, parent: Optional[str] = None
        ) -> SimpleNamespace:
            if parent is None:
                return SimpleNamespace(namespaces=[["dev_namespace"]])
            return SimpleNamespace(namespaces=[["dev_namespace", "inner_namespace"]])

        mock_catalog_api_class.return_value.list_namespaces.side_effect = (
            list_namespaces
        )
        mock_client = self.build_mock_client()
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            dry_run=True,
        )
        with self.assertLogs("apache_polaris.cli.command.setup", level="INFO") as logs:
            command._create_namespaces(
                mock_client,
                "catalog",
                [{"name": ["dev_namespace", "inner_namespace"]}],
                dry_run=True,
            )

        output = "\n".join(logs.output)
        self.assertIn(
            "Skipping creation for already existing namespace 'dev_namespace'", output
        )
        self.assertIn(
            "Skipping creation for already existing namespace "
            "'dev_namespace.inner_namespace'",
            output,
        )
        self.assertNotIn("Would create namespace", output)
        mock_catalog_api_class.return_value.list_namespaces.assert_called()

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_dry_run_nested_namespace_without_existing_parent_succeeds(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        def list_namespaces(
            prefix: str, parent: Optional[str] = None
        ) -> SimpleNamespace:
            if parent is None:
                return SimpleNamespace(namespaces=[])
            raise NotFoundException()

        list_namespaces_mock = mock_catalog_api_class.return_value.list_namespaces
        list_namespaces_mock.side_effect = list_namespaces
        mock_client = self.build_mock_client()
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            dry_run=True,
        )
        with self.assertLogs("apache_polaris.cli.command.setup", level="INFO") as logs:
            command._create_namespaces(
                mock_client,
                "catalog",
                [{"name": ["dev_namespace", "inner_namespace"]}],
                dry_run=True,
            )

        self.assertEqual(command._failure_count, 0)
        self.assertIn(
            "Would create namespace dev_namespace.inner_namespace",
            "\n".join(logs.output),
        )
        list_namespaces_mock.assert_called_once_with(prefix="catalog")

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_apply_reports_policy_lookup_failure(
        self, mock_policy_api: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_policy_api.return_value.load_policy.side_effect = RuntimeError(
            "listing unavailable"
        )
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            dry_run=False,
        )

        command._create_policies_and_attachments(
            mock_client,
            "catalog",
            {
                "policy": {
                    "namespace": "namespace",
                    "type": "data-compaction",
                    "content": {},
                }
            },
            dry_run=False,
        )

        self.assertEqual(command._failure_count, 1)
        mock_policy_api.return_value.create_policy.assert_not_called()

    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_apply_s3_optional_fields(self, mock_isfile: MagicMock) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        # Sample S3 catalog without role_arn
        setup_yaml = "catalogs:\n  - name: s3-catalog\n    storage_type: s3\n    default_base_location: s3://bucket/path"
        with patch(
            "apache_polaris.cli.command.setup.open", mock_open(read_data=setup_yaml)
        ):
            self.mock_execute(mock_client, ["setup", "apply", "config.yaml"])
        mock_client.create_catalog.assert_called_once()
        call_args = mock_client.create_catalog.call_args[0][0]
        # role_arn should be None, NOT an empty string
        self.assertIsNone(call_args.catalog.storage_config_info.role_arn)
        self.assertEqual(call_args.catalog.name, "s3-catalog")
        mock_client.list_principals.assert_not_called()
        mock_client.list_principal_roles.assert_not_called()
        mock_client.list_catalog_roles.assert_not_called()

    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_apply_reports_missing_external_catalog_connection(
        self, mock_isfile: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        setup_yaml = "catalogs:\n  - name: broken\n    type: external"

        with (
            patch(
                "apache_polaris.cli.command.setup.open",
                mock_open(read_data=setup_yaml),
            ),
            self.assertRaises(CliError) as cm,
        ):
            self.mock_execute(mock_client, ["setup", "apply", "config.yaml"])

        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        self.assertIn("setup errors: 1", str(cm.exception))
        mock_client.create_catalog.assert_not_called()

    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_apply_reports_provisioning_failures(
        self, mock_isfile: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        mock_client.list_principal_roles.side_effect = RuntimeError(
            "listing unavailable"
        )
        mock_client.create_principal_role.side_effect = [
            RuntimeError("backend unavailable"),
            None,
        ]
        setup_yaml = "principal_roles:\n  - failed-role\n  - successful-role"

        with (
            patch(
                "apache_polaris.cli.command.setup.open",
                mock_open(read_data=setup_yaml),
            ),
            self.assertRaises(CliError) as cm,
        ):
            self.mock_execute(mock_client, ["setup", "apply", "config.yaml"])

        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        self.assertIn("setup errors: 2", str(cm.exception))
        self.assertEqual(mock_client.create_principal_role.call_count, 2)

    @patch(
        "apache_polaris.cli.command.setup.open", new_callable=mock_open, read_data="{}"
    )
    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_export(self, mock_isfile: MagicMock, mock_file: MagicMock) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        mock_catalog = MagicMock()
        mock_catalog.name = "my_catalog"
        mock_client.list_catalogs.return_value.catalogs = [mock_catalog]
        mock_client.get_catalog.return_value = PolarisCatalog(
            type="INTERNAL",
            name="my_catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="file:///path",
                additional_properties={},
            ),
            storage_config_info=FileStorageConfigInfo(
                storage_type="FILE",
                allowed_locations=["file:///path"],
            ),
        )
        mock_client.list_catalog_roles.return_value = MagicMock(roles=[])
        with patch(
            "apache_polaris.cli.command.setup.IcebergCatalogAPI"
        ) as mock_catalog_api:
            mock_catalog_api.return_value.list_namespaces.return_value.namespaces = []
            self.mock_execute(mock_client, ["setup", "export"])
        mock_client.list_principals.assert_called()
        mock_client.list_principal_roles.assert_called()
        mock_client.list_catalogs.assert_called()
        mock_client.list_catalog_roles.assert_called_with("my_catalog")
        mock_client.get_catalog.assert_called_with("my_catalog")

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_includes_tables_and_views_only_when_requested(
        self,
        mock_catalog_api_class: MagicMock,
        mock_policy_api_class: MagicMock,
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.list_namespaces.side_effect = lambda prefix, parent=None: (
            SimpleNamespace(namespaces=[["ns1"]] if parent is None else [])
        )
        catalog_api.load_namespace_metadata.return_value = GetNamespaceResponse(
            namespace=["ns1"], properties={}
        )
        catalog_api.list_tables.return_value = SimpleNamespace(identifiers=[])
        catalog_api.list_views.return_value = SimpleNamespace(identifiers=[])
        mock_policy_api_class.return_value.list_policies.return_value = SimpleNamespace(
            identifiers=[]
        )
        mock_client = self.build_mock_client()
        mock_catalog = MagicMock()
        mock_catalog.name = "my_catalog"
        mock_client.list_catalogs.return_value.catalogs = [mock_catalog]
        mock_client.get_catalog.return_value = PolarisCatalog(
            type="INTERNAL",
            name="my_catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="file:///path",
                additional_properties={},
            ),
            storage_config_info=FileStorageConfigInfo(
                storage_type="FILE",
                allowed_locations=["file:///path"],
            ),
        )
        mock_client.list_catalog_roles.return_value = SimpleNamespace(roles=[])

        for args, expect_exported in [
            (["setup", "export"], False),
            (["setup", "export", "--include-tables-and-views"], True),
        ]:
            with self.subTest(args=args):
                catalog_api.list_tables.reset_mock()
                catalog_api.list_views.reset_mock()
                self.mock_execute(mock_client, args)
                self.assertEqual(catalog_api.list_tables.called, expect_exported)
                self.assertEqual(catalog_api.list_views.called, expect_exported)

    def test_setup_export_preserves_external_catalog_connection_locations(self) -> None:
        cases = [
            (
                {
                    "connectionType": "ICEBERG_REST",
                    "uri": "https://example.invalid",
                    "remoteCatalogName": "prod",
                },
                {
                    "type": "iceberg-rest",
                    "uri": "https://example.invalid",
                    "remote_catalog_name": "prod",
                },
            ),
            (
                {
                    "connectionType": "HADOOP",
                    "uri": "file:///warehouse",
                    "warehouse": "/warehouse",
                },
                {
                    "type": "hadoop",
                    "uri": "file:///warehouse",
                    "warehouse": "/warehouse",
                },
            ),
            (
                {
                    "connectionType": "HIVE",
                    "uri": "thrift://example.invalid:9083",
                    "warehouse": "/warehouse",
                },
                {
                    "type": "hive",
                    "uri": "thrift://example.invalid:9083",
                    "warehouse": "/warehouse",
                },
            ),
        ]
        command = SetupCommand(setup_subcommand=Subcommands.EXPORT)

        self.assertEqual(
            [
                command._serialize_connection_info(
                    ConnectionConfigInfo.from_dict(payload)
                )
                for payload, _ in cases
            ],
            [{"connection": expected} for _, expected in cases],
        )

    def test_setup_exported_entity_properties_round_trip_through_apply(self) -> None:
        principal_properties = {"owner": "data-platform"}
        principal_role_properties = {"team": "analytics"}
        catalog_role_properties = {"purpose": "migration"}
        export_client = self.build_mock_client()
        export_client.list_principals.return_value = SimpleNamespace(
            principals=[
                SimpleNamespace(
                    name="service-user",
                    properties=principal_properties,
                )
            ]
        )
        export_client.list_principal_roles_assigned.return_value = SimpleNamespace(
            roles=[]
        )
        export_client.list_principal_roles.return_value = SimpleNamespace(
            roles=[
                SimpleNamespace(
                    name="viewer-role",
                    properties=None,
                ),
                SimpleNamespace(
                    name="analytics-role",
                    properties=principal_role_properties,
                ),
            ]
        )
        export_client.list_catalog_roles.return_value = SimpleNamespace(
            roles=[
                SimpleNamespace(
                    name="catalog-reader",
                    properties=catalog_role_properties,
                )
            ]
        )
        export_client.list_assignee_principal_roles_for_catalog_role.return_value = (
            SimpleNamespace(roles=[])
        )
        export_client.list_grants_for_catalog_role.return_value = SimpleNamespace(
            grants=[]
        )
        export_command = SetupCommand(setup_subcommand=Subcommands.EXPORT)

        exported = {
            "principals": export_command._export_principals(export_client),
            "principal_roles": export_command._export_principal_roles(export_client),
            "catalog_roles": export_command._export_catalog_roles_for_catalog(
                export_client, "catalog"
            ),
        }
        loaded = yaml.safe_load(yaml.safe_dump(exported))

        self.assertEqual(
            loaded["principals"]["service-user"]["properties"],
            principal_properties,
        )
        self.assertEqual(
            loaded["principal_roles"],
            [
                {
                    "name": "analytics-role",
                    "properties": principal_role_properties,
                },
                "viewer-role",
            ],
        )
        self.assertEqual(
            loaded["catalog_roles"]["catalog-reader"]["properties"],
            catalog_role_properties,
        )

        apply_client = self.build_mock_client()
        apply_client.list_principals.return_value = SimpleNamespace(principals=[])
        apply_client.list_principal_roles.return_value = SimpleNamespace(roles=[])
        apply_client.list_catalog_roles.return_value = SimpleNamespace(roles=[])
        apply_client.create_principal.return_value = SimpleNamespace(
            credentials=SimpleNamespace(
                client_id="client-id",
                client_secret=SimpleNamespace(get_secret_value=lambda: "secret"),
            )
        )
        apply_command = SetupCommand(setup_subcommand=Subcommands.APPLY)

        with patch("sys.stdout", new_callable=io.StringIO):
            apply_command._create_principals(apply_client, loaded["principals"])
        apply_command._create_principal_roles(
            apply_client,
            loaded["principal_roles"],
        )
        apply_command._create_catalog_roles(
            apply_client,
            "catalog",
            loaded["catalog_roles"],
        )

        principal_request = apply_client.create_principal.call_args.args[0]
        principal_role_requests = [
            call.args[0] for call in apply_client.create_principal_role.call_args_list
        ]
        catalog_role_request = apply_client.create_catalog_role.call_args.args[1]
        self.assertEqual(
            principal_request.principal.properties,
            principal_properties,
        )
        self.assertEqual(
            principal_role_requests[0].principal_role.properties,
            principal_role_properties,
        )
        self.assertEqual(principal_role_requests[1].principal_role.name, "viewer-role")
        self.assertEqual(principal_role_requests[1].principal_role.properties, {})
        self.assertEqual(
            catalog_role_request.catalog_role.properties,
            catalog_role_properties,
        )

    @patch("apache_polaris.cli.command.setup.os.path.isfile")
    def test_setup_apply_treats_null_type_as_internal(
        self, mock_isfile: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_isfile.return_value = True
        mock_client.list_principals.side_effect = RuntimeError("listing unavailable")
        setup_yaml = (
            "catalogs:\n"
            "  - name: my_catalog\n"
            "    type: null\n"
            "    storage_type: file\n"
            "    default_base_location: file:///path"
        )

        with (
            patch(
                "apache_polaris.cli.command.setup.open",
                mock_open(read_data=setup_yaml),
            ),
        ):
            self.mock_execute(mock_client, ["setup", "apply", "config.yaml"])
        call_args = mock_client.create_catalog.call_args[0][0]
        self.assertEqual(call_args.catalog.type, "INTERNAL")

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_includes_nested_namespaces_and_policies(
        self,
        mock_catalog_api_class: MagicMock,
        mock_policy_api_class: MagicMock,
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value

        def list_namespaces(prefix: str, parent: str | None = None) -> SimpleNamespace:
            self.assertEqual(prefix, "catalog")
            namespaces = {
                None: [["parent"]],
                "parent": [["parent", "child"]],
                f"parent{UNIT_SEPARATOR}child": [],
            }
            return SimpleNamespace(namespaces=namespaces[parent])

        catalog_api.list_namespaces.side_effect = list_namespaces
        catalog_api.load_namespace_metadata.return_value = GetNamespaceResponse(
            namespace=["parent"], properties={}
        )

        policy_api = mock_policy_api_class.return_value
        policy_api.list_policies.side_effect = lambda prefix, namespace: (
            SimpleNamespace(
                identifiers=(
                    [SimpleNamespace(name="child-policy")]
                    if namespace == f"parent{UNIT_SEPARATOR}child"
                    else []
                )
            )
        )
        policy_api.load_policy.return_value = SimpleNamespace(
            policy=SimpleNamespace(
                content='{"max-age": 7}',
                policy_type="data-compaction",
                description=None,
            )
        )

        command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        mock_client = MagicMock()
        mock_client.list_catalogs.return_value = SimpleNamespace(
            catalogs=[SimpleNamespace(name="catalog")]
        )

        mock_client.get_catalog.return_value = PolarisCatalog(
            type="INTERNAL",
            name="catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="file:///path",
                additional_properties={},
            ),
            storage_config_info=FileStorageConfigInfo(
                storage_type="FILE",
                allowed_locations=["file:///path"],
            ),
        )
        mock_client.list_catalog_roles.return_value = SimpleNamespace(roles=[])

        catalog = command._export_catalogs(mock_client)[0]

        self.assertNotIn("storage_name", catalog)
        self.assertEqual(
            catalog["namespaces"],
            [{"name": ["parent"]}, {"name": ["parent", "child"]}],
        )
        self.assertEqual(
            catalog["policies"],
            [
                {
                    "name": "child-policy",
                    "namespace": ["parent", "child"],
                    "type": "data-compaction",
                    "content": '{"max-age":7}',
                }
            ],
        )
        self.assertEqual(
            catalog_api.list_namespaces.call_args_list,
            [
                call(prefix="catalog"),
                call(prefix="catalog", parent="parent"),
                call(
                    prefix="catalog",
                    parent=f"parent{UNIT_SEPARATOR}child",
                ),
            ],
        )
        policy_api.list_policies.assert_has_calls(
            [
                call(prefix="catalog", namespace="parent"),
                call(
                    prefix="catalog",
                    namespace=f"parent{UNIT_SEPARATOR}child",
                ),
            ]
        )

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_export_paginates_policies(
        self, mock_policy_api_class: MagicMock
    ) -> None:
        policy_api = mock_policy_api_class.return_value
        policy_api.list_policies.side_effect = [
            SimpleNamespace(
                identifiers=[SimpleNamespace(name="first")], next_page_token="next"
            ),
            SimpleNamespace(identifiers=[SimpleNamespace(name="second")]),
        ]
        policy_api.load_policy.return_value = SimpleNamespace(
            policy=SimpleNamespace(
                content="{}", policy_type="system.snapshot-expiry", description=None
            )
        )
        command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT, page_size=1, _catalog_api=MagicMock()
        )

        policies = command._export_policies_for_catalog(
            self.build_mock_client(), "catalog", [["parent", "child"]]
        )

        namespace = f"parent{UNIT_SEPARATOR}child"
        self.assertEqual(
            policy_api.list_policies.call_args_list,
            [
                call(prefix="catalog", namespace=namespace, page_size=1, page_token=""),
                call(
                    prefix="catalog",
                    namespace=namespace,
                    page_size=1,
                    page_token="next",
                ),
            ],
        )
        self.assertEqual(
            policy_api.load_policy.call_args_list,
            [
                call(prefix="catalog", namespace=namespace, policy_name="first"),
                call(prefix="catalog", namespace=namespace, policy_name="second"),
            ],
        )
        self.assertEqual([policy["name"] for policy in policies], ["first", "second"])

    @patch("apache_polaris.cli.command.setup.NamespacesCommand")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_exported_dotted_namespace_levels_round_trip_without_colliding(
        self,
        mock_catalog_api_class: MagicMock,
        mock_namespaces_command: MagicMock,
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.load_namespace_metadata.return_value = GetNamespaceResponse(
            namespace=["finance.us"], properties={}
        )
        catalog_api.list_namespaces.return_value = SimpleNamespace(namespaces=[])
        export_command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )

        exported = export_command._export_namespaces_for_catalog(
            MagicMock(), "catalog", [["finance.us"], ["finance", "us"]]
        )
        loaded = yaml.safe_load(yaml.safe_dump({"namespaces": exported}))

        apply_command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        apply_command._create_namespaces(MagicMock(), "catalog", loaded["namespaces"])

        self.assertEqual(
            exported,
            [{"name": ["finance.us"]}, {"name": ["finance", "us"]}],
        )
        self.assertEqual(
            [
                namespace_call.kwargs["namespace"]
                for namespace_call in mock_namespaces_command.call_args_list
            ],
            [["finance"], ["finance", "us"], ["finance.us"]],
        )

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_exported_policy_content_round_trips_through_apply(
        self, mock_policy_api_class: MagicMock
    ) -> None:
        policy_content = '{"version":"2025-02-03","enable":true}'
        policy_api = mock_policy_api_class.return_value
        policy_api.list_policies.return_value = SimpleNamespace(
            identifiers=[SimpleNamespace(name="compaction")]
        )
        policy_api.load_policy.side_effect = [
            SimpleNamespace(
                policy=SimpleNamespace(
                    content=policy_content,
                    policy_type="system.data-compaction",
                    description=None,
                )
            ),
            NotFoundException(),
        ]

        export_command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        exported_policies = export_command._export_policies_for_catalog(
            MagicMock(), "catalog", [["namespace"]]
        )
        loaded_config = yaml.safe_load(yaml.safe_dump({"policies": exported_policies}))

        apply_command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        apply_command._create_policies_and_attachments(
            MagicMock(),
            "catalog",
            loaded_config["policies"],
        )

        request = policy_api.create_policy.call_args.kwargs["create_policy_request"]
        self.assertEqual(request.content, policy_content)

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    def test_setup_export_preserves_policies_across_ambiguous_namespace_names(
        self, mock_policy_api_class: MagicMock
    ) -> None:
        policy_api = mock_policy_api_class.return_value
        policy_api.list_policies.side_effect = lambda prefix, namespace: (
            SimpleNamespace(
                identifiers=(
                    [SimpleNamespace(name="retention")]
                    if namespace in {"finance.us", f"finance{UNIT_SEPARATOR}us"}
                    else []
                )
            )
        )
        policy_api.load_policy.side_effect = [
            SimpleNamespace(
                policy=SimpleNamespace(
                    content='{"max-age":7}',
                    policy_type="system.snapshot-expiry",
                    description=None,
                )
            ),
            SimpleNamespace(
                policy=SimpleNamespace(
                    content='{"max-age":30}',
                    policy_type="system.snapshot-expiry",
                    description=None,
                )
            ),
            NotFoundException(),
            NotFoundException(),
        ]

        export_command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        exported_policies = export_command._export_policies_for_catalog(
            MagicMock(), "catalog", [["finance.us"], ["finance", "us"]]
        )
        loaded_config = yaml.safe_load(yaml.safe_dump({"policies": exported_policies}))

        apply_command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        apply_command._create_policies_and_attachments(
            MagicMock(),
            "catalog",
            loaded_config["policies"],
        )

        self.assertEqual(
            [
                (
                    create_call.kwargs["namespace"],
                    create_call.kwargs["create_policy_request"].name,
                    create_call.kwargs["create_policy_request"].content,
                )
                for create_call in policy_api.create_policy.call_args_list
            ],
            [
                ("finance.us", "retention", '{"max-age":7}'),
                (f"finance{UNIT_SEPARATOR}us", "retention", '{"max-age":30}'),
            ],
        )

    def test_setup_exported_namespace_privileges_round_trip_without_colliding(
        self,
    ) -> None:
        export_client = self.build_mock_client()
        export_client.list_catalog_roles.return_value = SimpleNamespace(
            roles=[SimpleNamespace(name="reader", properties={})]
        )
        export_client.list_assignee_principal_roles_for_catalog_role.return_value = (
            SimpleNamespace(roles=[])
        )
        export_client.list_grants_for_catalog_role.return_value = SimpleNamespace(
            grants=[
                SimpleNamespace(
                    type="namespace",
                    namespace=["finance.us"],
                    privilege=SimpleNamespace(value="TABLE_READ_DATA"),
                ),
                SimpleNamespace(
                    type="namespace",
                    namespace=["finance", "us"],
                    privilege=SimpleNamespace(value="TABLE_WRITE_DATA"),
                ),
            ]
        )
        export_command = SetupCommand(setup_subcommand=Subcommands.EXPORT)

        exported = export_command._export_catalog_roles_for_catalog(
            export_client, "catalog"
        )
        loaded = yaml.safe_load(yaml.safe_dump(exported))

        apply_client = self.build_mock_client()
        apply_client.list_catalog_roles.return_value = SimpleNamespace(
            roles=[SimpleNamespace(name="reader")]
        )
        apply_command = SetupCommand(setup_subcommand=Subcommands.APPLY)
        apply_command._create_catalog_roles(apply_client, "catalog", loaded)

        self.assertEqual(
            exported["reader"]["privileges"]["namespace"],
            [
                {
                    "namespace": ["finance", "us"],
                    "privileges": ["TABLE_WRITE_DATA"],
                },
                {
                    "namespace": ["finance.us"],
                    "privileges": ["TABLE_READ_DATA"],
                },
            ],
        )
        self.assertEqual(
            [
                (
                    grant_call.args[2].grant.namespace,
                    grant_call.args[2].grant.privilege.value,
                )
                for grant_call in apply_client.add_grant_to_catalog_role.call_args_list
            ],
            [
                (["finance", "us"], "TABLE_WRITE_DATA"),
                (["finance.us"], "TABLE_READ_DATA"),
            ],
        )

    def test_setup_apply_accepts_legacy_namespace_privilege_mapping(self) -> None:
        apply_client = self.build_mock_client()
        apply_client.list_catalog_roles.return_value = SimpleNamespace(
            roles=[SimpleNamespace(name="reader")]
        )
        apply_command = SetupCommand(setup_subcommand=Subcommands.APPLY)

        apply_command._create_catalog_roles(
            apply_client,
            "catalog",
            {
                "reader": {
                    "privileges": {"namespace": {"finance.us": ["TABLE_READ_DATA"]}}
                }
            },
        )

        grant = apply_client.add_grant_to_catalog_role.call_args.args[2].grant
        self.assertEqual(grant.namespace, ["finance", "us"])
        self.assertEqual(grant.privilege.value, "TABLE_READ_DATA")

    def test_setup_export_reports_top_level_read_failures(self) -> None:
        for method_name in (
            "list_principals",
            "list_principal_roles",
            "list_catalogs",
        ):
            with self.subTest(method_name=method_name):
                mock_client = self.build_mock_client()
                mock_client.list_principals.return_value.principals = []
                mock_client.list_principal_roles.return_value.roles = []
                mock_client.list_catalogs.return_value.catalogs = []
                getattr(mock_client, method_name).side_effect = RuntimeError(
                    "backend unavailable"
                )
                command = SetupCommand(setup_subcommand=Subcommands.EXPORT)

                with (
                    patch("sys.stdout", new_callable=io.StringIO) as mock_stdout,
                    self.assertRaises(CliError) as cm,
                ):
                    command.execute(mock_client)

                self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
                self.assertIn("export errors: 1", str(cm.exception))
                self.assertEqual(mock_stdout.getvalue(), "")

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_reports_nested_read_failures(
        self, mock_catalog_api: MagicMock
    ) -> None:
        mock_client = self.build_mock_client()
        mock_principal = MagicMock()
        mock_principal.name = "principal"
        mock_client.list_principals.return_value.principals = [mock_principal]
        mock_client.list_principal_roles_assigned.side_effect = RuntimeError(
            "backend unavailable"
        )
        mock_client.list_principal_roles.return_value.roles = []
        mock_catalog = MagicMock()
        mock_catalog.name = "catalog"
        mock_client.list_catalogs.return_value.catalogs = [mock_catalog]
        mock_client.get_catalog.return_value = PolarisCatalog(
            type="INTERNAL",
            name="catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="file:///path",
                additional_properties={},
            ),
            storage_config_info=FileStorageConfigInfo(
                storage_type="FILE",
                allowed_locations=["file:///path"],
            ),
        )
        mock_client.list_catalog_roles.side_effect = RuntimeError("backend unavailable")
        mock_catalog_api.return_value.list_namespaces.side_effect = RuntimeError(
            "backend unavailable"
        )
        command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )

        with (
            patch("sys.stdout", new_callable=io.StringIO) as mock_stdout,
            self.assertRaises(CliError) as cm,
        ):
            command.execute(mock_client)

        self.assertEqual(cm.exception.exit_code, CLI_ERROR_EXIT_CODE)
        self.assertIn("export errors: 3", str(cm.exception))
        self.assertEqual(mock_stdout.getvalue(), "")

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_s3_catalog_round_trips_storage_details(
        self, mock_catalog_api: MagicMock
    ) -> None:
        mock_catalog_api.return_value.list_namespaces.return_value = []
        mock_catalog = MagicMock()
        mock_catalog.name = "my_catalog"
        mock_client = self.build_mock_client()
        mock_client.list_catalogs.return_value.catalogs = [mock_catalog]
        mock_client.get_catalog.return_value = PolarisCatalog(
            type="INTERNAL",
            name="my_catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="s3://bucket/path",
                additional_properties={},
            ),
            storage_config_info=AwsStorageConfigInfo(
                storage_type="S3",
                storage_name="analytics-prod",
                allowed_locations=["s3://bucket/path"],
                role_arn="arn:aws:iam::123456789012:user/QuickstartUser",
                endpoint="https://s3.us-west-2.amazonaws.com",
                endpoint_internal="https://bucket.vpce-1a2b3c4d-5e6f.s3.us-west-2.vpce.amazonaws.com",
                sts_endpoint="https://sts.amazonaws.com",
            ),
        )
        mock_client.list_catalog_roles.return_value = MagicMock(roles=[])

        export_command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        exported = export_command._export_catalogs(mock_client)

        self.assertEqual(len(exported), 1)
        self.assertEqual(exported[0]["storage_name"], "analytics-prod")
        self.assertEqual(
            exported[0]["endpoint_internal"],
            "https://bucket.vpce-1a2b3c4d-5e6f.s3.us-west-2.vpce.amazonaws.com",
        )
        self.assertEqual(exported[0]["sts_endpoint"], "https://sts.amazonaws.com")

        loaded = yaml.safe_load(yaml.safe_dump({"catalogs": exported}))

        apply_client = self.build_mock_client()
        apply_client.list_catalogs.return_value.catalogs = []
        apply_command = SetupCommand(setup_subcommand=Subcommands.APPLY)
        apply_command._create_catalogs(apply_client, loaded["catalogs"])

        apply_client.create_catalog.assert_called_once()
        created = apply_client.create_catalog.call_args[0][0].catalog
        self.assertEqual(created.storage_config_info.storage_name, "analytics-prod")
        self.assertEqual(
            created.storage_config_info.endpoint_internal,
            "https://bucket.vpce-1a2b3c4d-5e6f.s3.us-west-2.vpce.amazonaws.com",
        )
        self.assertEqual(
            created.storage_config_info.sts_endpoint, "https://sts.amazonaws.com"
        )

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_azure_catalog_round_trips_hierarchical(
        self, mock_catalog_api: MagicMock
    ) -> None:
        mock_catalog_api.return_value.list_namespaces.return_value = []
        mock_catalog = MagicMock()
        mock_catalog.name = "my_catalog"
        mock_client = self.build_mock_client()
        mock_client.list_catalogs.return_value.catalogs = [mock_catalog]
        mock_client.get_catalog.return_value = PolarisCatalog(
            type="INTERNAL",
            name="my_catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="abfss://container@storageaccount.blob.core.windows.net/quickstart_catalog/",
                additional_properties={},
            ),
            storage_config_info=AzureStorageConfigInfo(
                storage_type="AZURE",
                allowed_locations=[
                    "abfss://container@storageaccount.blob.core.windows.net/quickstart_catalog/"
                ],
                tenant_id="12345678-1234-1234-1234-123456789abc",
                multi_tenant_app_name="QuickstartAzureApp",
                consent_url="https://login.microsoftonline.com/consent",
                hierarchical=True,
            ),
        )
        mock_client.list_catalog_roles.return_value = MagicMock(roles=[])

        export_command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        exported = export_command._export_catalogs(mock_client)

        self.assertEqual(len(exported), 1)
        self.assertEqual(exported[0]["hierarchical"], True)

        loaded = yaml.safe_load(yaml.safe_dump({"catalogs": exported}))

        apply_client = self.build_mock_client()
        apply_client.list_catalogs.return_value.catalogs = []
        apply_command = SetupCommand(setup_subcommand=Subcommands.APPLY)
        apply_command._create_catalogs(apply_client, loaded["catalogs"])

        apply_client.create_catalog.assert_called_once()
        created = apply_client.create_catalog.call_args[0][0].catalog
        self.assertEqual(created.storage_config_info.hierarchical, True)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_tables_and_views(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value

        def list_tables(prefix: str, namespace: str) -> SimpleNamespace:
            if namespace == f"ns1{UNIT_SEPARATOR}ns1a":
                return SimpleNamespace(
                    identifiers=[
                        SimpleNamespace(namespace=["ns1", "ns1a"], name="my_table_b"),
                        SimpleNamespace(namespace=["ns1", "ns1a"], name="my_table_a"),
                    ]
                )
            if namespace == "ns2":
                return SimpleNamespace(
                    identifiers=[SimpleNamespace(namespace=["ns2"], name="my_table_c")]
                )
            return SimpleNamespace(identifiers=[])

        def load_table(
            prefix: str, namespace: str, table: str, snapshots: str
        ) -> SimpleNamespace:
            self.assertEqual(snapshots, "refs")
            return SimpleNamespace(
                metadata_location=(
                    f"s3://bucket/{namespace}/{table}/metadata/00001-abcd.metadata.json"
                )
            )

        def list_views(prefix: str, namespace: str) -> SimpleNamespace:
            if namespace == f"ns1{UNIT_SEPARATOR}ns1a":
                return SimpleNamespace(
                    identifiers=[
                        SimpleNamespace(namespace=["ns1", "ns1a"], name="my_view")
                    ]
                )
            return SimpleNamespace(identifiers=[])

        def load_view(prefix: str, namespace: str, view: str) -> SimpleNamespace:
            return SimpleNamespace(
                metadata_location=(
                    f"s3://bucket/{namespace}/{view}/metadata/00001-abcd.metadata.json"
                )
            )

        catalog_api.list_tables.side_effect = list_tables
        catalog_api.load_table.side_effect = load_table
        catalog_api.list_views.side_effect = list_views
        catalog_api.load_view.side_effect = load_view

        command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        namespaces = [["ns1", "ns1a"], ["ns2"]]

        tables = command._export_tables_for_catalog(MagicMock(), "catalog", namespaces)
        views = command._export_views_for_catalog(MagicMock(), "catalog", namespaces)

        # Results are sorted
        self.assertEqual(
            tables,
            [
                {
                    "name": "my_table_a",
                    "namespace": ["ns1", "ns1a"],
                    "metadata_location": (
                        f"s3://bucket/ns1{UNIT_SEPARATOR}ns1a/my_table_a/"
                        "metadata/00001-abcd.metadata.json"
                    ),
                },
                {
                    "name": "my_table_b",
                    "namespace": ["ns1", "ns1a"],
                    "metadata_location": (
                        f"s3://bucket/ns1{UNIT_SEPARATOR}ns1a/my_table_b/"
                        "metadata/00001-abcd.metadata.json"
                    ),
                },
                {
                    "name": "my_table_c",
                    "namespace": ["ns2"],
                    "metadata_location": (
                        "s3://bucket/ns2/my_table_c/metadata/00001-abcd.metadata.json"
                    ),
                },
            ],
        )
        self.assertEqual(
            views,
            [
                {
                    "name": "my_view",
                    "namespace": ["ns1", "ns1a"],
                    "metadata_location": (
                        f"s3://bucket/ns1{UNIT_SEPARATOR}ns1a/my_view/"
                        "metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )
        self.assertEqual(command._failure_count, 0)

    @patch("apache_polaris.cli.command.setup.PolicyAPI")
    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_catalogs_routes_tables_and_views_by_catalog_type(
        self,
        mock_catalog_api_class: MagicMock,
        mock_policy_api_class: MagicMock,
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.list_namespaces.side_effect = lambda prefix, parent=None: (
            SimpleNamespace(namespaces=[["ns1"]] if parent is None else [])
        )
        catalog_api.load_namespace_metadata.return_value = GetNamespaceResponse(
            namespace=["ns1"], properties={}
        )
        catalog_api.list_tables.return_value = SimpleNamespace(
            identifiers=[SimpleNamespace(namespace=["ns1"], name="my_table")]
        )
        catalog_api.load_table.return_value = SimpleNamespace(
            metadata_location=(
                "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json"
            )
        )
        catalog_api.list_views.return_value = SimpleNamespace(
            identifiers=[SimpleNamespace(namespace=["ns1"], name="my_view")]
        )
        catalog_api.load_view.return_value = SimpleNamespace(
            metadata_location=(
                "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json"
            )
        )
        mock_policy_api_class.return_value.list_policies.return_value = SimpleNamespace(
            identifiers=[]
        )

        internal_catalog = PolarisCatalog(
            type="INTERNAL",
            name="internal_catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="file:///tmp/warehouse/internal",
                additional_properties={},
            ),
            storage_config_info=FileStorageConfigInfo(
                storage_type="FILE",
                allowed_locations=["file:///tmp/warehouse/internal"],
            ),
        )
        external_catalog = ExternalCatalog(
            type="EXTERNAL",
            name="external_catalog",
            entity_version=1,
            properties=CatalogProperties(
                default_base_location="file:///tmp/warehouse/external",
                additional_properties={},
            ),
            storage_config_info=FileStorageConfigInfo(
                storage_type="FILE",
                allowed_locations=["file:///tmp/warehouse/external"],
            ),
            connection_config_info=ConnectionConfigInfo.from_dict(
                {
                    "connectionType": "ICEBERG_REST",
                    "uri": "http://example.come:8181/api/catalog",
                    "remoteCatalogName": "test-catalog-local",
                }
            ),
        )
        catalogs_by_name = {
            "external_catalog": external_catalog,
            "internal_catalog": internal_catalog,
        }
        mock_client = self.build_mock_client()
        mock_client.list_catalogs.return_value.catalogs = [
            SimpleNamespace(name=name) for name in catalogs_by_name
        ]
        mock_client.get_catalog.side_effect = catalogs_by_name.__getitem__
        mock_client.list_catalog_roles.return_value = SimpleNamespace(roles=[])

        command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            include_tables_and_views=True,
            _catalog_api=MagicMock(),
        )
        exported = {
            catalog["name"]: catalog
            for catalog in command._export_catalogs(mock_client)
        }

        self.assertEqual(command._failure_count, 0)
        self.assertEqual(sorted(exported), ["external_catalog", "internal_catalog"])
        self.assertEqual(
            exported["internal_catalog"]["tables"],
            [
                {
                    "name": "my_table",
                    "namespace": ["ns1"],
                    "metadata_location": (
                        "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )
        self.assertEqual(
            exported["internal_catalog"]["views"],
            [
                {
                    "name": "my_view",
                    "namespace": ["ns1"],
                    "metadata_location": (
                        "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )
        self.assertNotIn("tables", exported["external_catalog"])
        self.assertNotIn("views", exported["external_catalog"])
        for list_call in list(catalog_api.list_tables.call_args_list) + list(
            catalog_api.list_views.call_args_list
        ):
            self.assertEqual(list_call.kwargs["prefix"], "internal_catalog")

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_export_skips_tables_with_no_metadata_location(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.list_tables.return_value = SimpleNamespace(
            identifiers=[SimpleNamespace(namespace=["ns1"], name="my_table")]
        )
        catalog_api.load_table.return_value = SimpleNamespace(metadata_location=None)

        command = SetupCommand(
            setup_subcommand=Subcommands.EXPORT,
            _catalog_api=MagicMock(),
        )
        with self.assertLogs(
            "apache_polaris.cli.command.setup", level="WARNING"
        ) as logs:
            tables = command._export_tables_for_catalog(
                MagicMock(), "catalog", [["ns1"]]
            )
        self.assertEqual(tables, [])
        self.assertIn("no metadata_location", logs.output[0])
        self.assertEqual(command._failure_count, 0)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_apply_registers_tables_and_views(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.table_exists.side_effect = NotFoundException()
        catalog_api.view_exists.side_effect = NotFoundException()

        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        command._register_tables(
            MagicMock(),
            "catalog",
            [
                {
                    "name": "my_table",
                    "namespace": ["ns1"],
                    "metadata_location": (
                        "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )
        command._register_views(
            MagicMock(),
            "catalog",
            [
                {
                    "name": "my_view",
                    "namespace": ["ns1"],
                    "metadata_location": (
                        "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )

        catalog_api.register_table.assert_called_once()
        table_req = catalog_api.register_table.call_args.kwargs[
            "register_table_request"
        ]
        self.assertEqual(table_req.name, "my_table")
        self.assertEqual(
            table_req.metadata_location,
            "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json",
        )
        self.assertFalse(table_req.overwrite)

        catalog_api.register_view.assert_called_once()
        view_req = catalog_api.register_view.call_args.kwargs["register_view_request"]
        self.assertEqual(view_req.name, "my_view")
        self.assertEqual(
            view_req.metadata_location,
            "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json",
        )
        self.assertEqual(command._failure_count, 0)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_apply_skips_existing_tables_and_views(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.table_exists.return_value = None
        catalog_api.view_exists.return_value = None

        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        with self.assertLogs("apache_polaris.cli.command.setup", level="INFO") as logs:
            command._register_tables(
                MagicMock(),
                "catalog",
                [
                    {
                        "name": "my_table",
                        "namespace": ["ns1"],
                        "metadata_location": (
                            "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json"
                        ),
                    }
                ],
            )
            command._register_views(
                MagicMock(),
                "catalog",
                [
                    {
                        "name": "my_view",
                        "namespace": ["ns1"],
                        "metadata_location": (
                            "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json"
                        ),
                    }
                ],
            )
        catalog_api.register_table.assert_not_called()
        catalog_api.register_view.assert_not_called()
        joined = "\n".join(logs.output)
        self.assertIn("Skipping registration for already existing table", joined)
        self.assertIn("Skipping registration for already existing view", joined)
        self.assertEqual(command._failure_count, 0)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_apply_dry_run_reports_table_and_view_registration(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.table_exists.side_effect = NotFoundException()
        catalog_api.view_exists.side_effect = NotFoundException()

        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            dry_run=True,
            _catalog_api=MagicMock(),
        )
        with self.assertLogs("apache_polaris.cli.command.setup", level="INFO") as logs:
            command._register_tables(
                MagicMock(),
                "catalog",
                [
                    {
                        "name": "my_table",
                        "namespace": ["ns1"],
                        "metadata_location": (
                            "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json"
                        ),
                    }
                ],
                dry_run=True,
            )
            command._register_views(
                MagicMock(),
                "catalog",
                [
                    {
                        "name": "my_view",
                        "namespace": ["ns1"],
                        "metadata_location": (
                            "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json"
                        ),
                    }
                ],
                dry_run=True,
            )
        catalog_api.register_table.assert_not_called()
        catalog_api.register_view.assert_not_called()
        joined = "\n".join(logs.output)
        self.assertIn("DRY-RUN: Would register table ns1.my_table", joined)
        self.assertIn("DRY-RUN: Would register view ns1.my_view", joined)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_apply_with_existence_check_fails(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        catalog_api.table_exists.side_effect = RuntimeError("Unknown error")
        catalog_api.view_exists.side_effect = RuntimeError("Unknown error")

        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        command._register_tables(
            MagicMock(),
            "catalog",
            [
                {
                    "name": "my_table",
                    "namespace": ["ns1"],
                    "metadata_location": (
                        "s3://bucket/ns1/my_table/metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )
        command._register_views(
            MagicMock(),
            "catalog",
            [
                {
                    "name": "my_view",
                    "namespace": ["ns1"],
                    "metadata_location": (
                        "s3://bucket/ns1/my_view/metadata/00001-abcd.metadata.json"
                    ),
                }
            ],
        )
        catalog_api.register_table.assert_not_called()
        catalog_api.register_view.assert_not_called()
        self.assertEqual(command._failure_count, 2)

    @patch("apache_polaris.cli.command.setup.IcebergCatalogAPI")
    def test_setup_apply_records_failure_on_empty_metadata_location(
        self, mock_catalog_api_class: MagicMock
    ) -> None:
        catalog_api = mock_catalog_api_class.return_value
        command = SetupCommand(
            setup_subcommand=Subcommands.APPLY,
            _catalog_api=MagicMock(),
        )
        command._register_tables(
            MagicMock(),
            "catalog",
            [
                {
                    "name": "my_table",
                    "namespace": ["ns1"],
                    "metadata_location": " ",
                }
            ],
        )
        catalog_api.table_exists.assert_not_called()
        catalog_api.register_table.assert_not_called()
        self.assertEqual(command._failure_count, 1)
