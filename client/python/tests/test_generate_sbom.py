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
import hashlib
import json
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any

import pytest
from cyclonedx.schema import SchemaVersion
from cyclonedx.validation.json import JsonStrictValidator

SCRIPT = Path(__file__).parent.parent / "generate_sbom.py"


def build_wheel(directory: Path, requires: list[str]) -> Path:
    """Write a minimal apache-polaris wheel that declares the given requirements."""
    wheel = directory / "apache_polaris-1.2.3-py3-none-any.whl"
    metadata = "\n".join(
        [
            "Metadata-Version: 2.4",
            "Name: apache-polaris",
            "Version: 1.2.3",
            "License-Expression: Apache-2.0",
            *(f"Requires-Dist: {r}" for r in requires),
        ]
    )
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("apache_polaris/__init__.py", "")
        archive.writestr("apache_polaris-1.2.3.dist-info/METADATA", metadata + "\n")
    return wheel


def run(wheel: Path) -> subprocess.CompletedProcess[str]:
    """Run generate_sbom.py on the wheel, as the release build does."""
    return subprocess.run(
        [sys.executable, str(SCRIPT), str(wheel)], capture_output=True, text=True
    )


def generate(tmp_path: Path, requires: list[str]) -> tuple[Path, dict[str, Any]]:
    """Build a wheel, generate its SBOM and validate it against CycloneDX 1.6.

    Returns the wheel and the parsed SBOM.
    """
    wheel = build_wheel(tmp_path, requires)
    result = run(wheel)
    assert result.returncode == 0, result.stderr
    document = (tmp_path / (wheel.name + ".cdx.json")).read_text(encoding="utf-8")
    assert JsonStrictValidator(SchemaVersion.V1_6).validate_str(document) is None
    return wheel, json.loads(document)


def test_describes_wheel_bytes_and_declared_dependencies(tmp_path: Path) -> None:
    """The root is the wheel with its hash and license; requirements are components."""
    wheel, sbom = generate(tmp_path, ["urllib3<3.0.0,>=1.25.3", "PyYAML>=6.0.3"])

    root = sbom["metadata"]["component"]
    assert "timestamp" not in sbom["metadata"]
    assert root["purl"] == "pkg:pypi/apache-polaris@1.2.3"
    assert root["licenses"] == [{"expression": "Apache-2.0"}]
    assert root["hashes"] == [
        {"alg": "SHA-256", "content": hashlib.sha256(wheel.read_bytes()).hexdigest()}
    ]
    assert root["externalReferences"] == [
        {"type": "vcs", "url": "https://github.com/apache/polaris"}
    ]
    assert {"name": "distribution:subject:filename", "value": wheel.name} in root[
        "properties"
    ]

    assert [(c["name"], c["purl"], "version" in c) for c in sbom["components"]] == [
        ("pyyaml", "pkg:pypi/pyyaml", False),
        ("urllib3", "pkg:pypi/urllib3", False),
    ]
    assert sbom["dependencies"] == [
        {
            "ref": root["bom-ref"],
            "dependsOn": [
                "urn:polaris:wheel:requires:pyyaml",
                "urn:polaris:wheel:requires:urllib3",
            ],
        }
    ]


@pytest.mark.parametrize(
    "requires,scope",
    [
        ("typing-extensions", "required"),
        ("pydantic<3,>=2.12.0", "required"),
        ('tomli>=2; python_version < "3.11"', "required"),
        ('boto3>=1; extra == "aws"', "optional"),
    ],
)
def test_keeps_declared_requirement(tmp_path: Path, requires: str, scope: str) -> None:
    """Each requirement keeps its declared form; only extras make it optional."""
    _, sbom = generate(tmp_path, [requires])

    component = sbom["components"][0]
    assert component["scope"] == scope
    assert component["properties"] == [
        {"name": "python:requires-dist", "value": requires}
    ]
