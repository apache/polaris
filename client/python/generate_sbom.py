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
"""Write the CycloneDX artifact SBOM of a built apache-polaris wheel.

The SBOM describes the wheel as published: its bytes and the runtime
dependencies it declares. Dependencies are not bundled in the wheel; installers
resolve them, so they are components without a version, with the declared
requirement as a property. CycloneDX 1.7 can express them as external components
with a version range (isExternal, versionRange); 1.6 cannot.
"""

import argparse
import hashlib
import json
import zipfile
from email.parser import HeaderParser
from pathlib import Path
from typing import Any

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

# Keep in sync with the CycloneDX version of the Java distribution SBOMs.
SPEC_VERSION = "1.6"
VCS_URL = "https://github.com/apache/polaris"


def dependency_component(requirement: Requirement) -> dict[str, Any]:
    """Return the component for one Requires-Dist requirement of the wheel.

    The component is unversioned and keeps the requirement as declared. It is
    optional when the requirement only applies to an extra.
    """
    name = canonicalize_name(requirement.name)
    in_extra = requirement.marker is not None and "extra" in str(requirement.marker)
    return {
        "type": "library",
        "bom-ref": f"urn:polaris:wheel:requires:{name}",
        "name": name,
        "purl": f"pkg:pypi/{name}",
        # Version constraints and environment markers are kept in the Requires-Dist property.
        "scope": "optional" if in_extra else "required",
        "properties": [{"name": "python:requires-dist", "value": str(requirement)}],
    }


def wheel_sbom(wheel: Path) -> dict[str, Any]:
    """Return the CycloneDX SBOM of the given wheel.

    The root component is the wheel, identified by its SHA-256. Its components
    are the requirements declared in the wheel's .dist-info/METADATA.
    """
    with zipfile.ZipFile(wheel) as archive:
        metadata_files = [
            n for n in archive.namelist() if n.endswith(".dist-info/METADATA")
        ]
        if len(metadata_files) != 1:
            raise ValueError(f"Expected one .dist-info/METADATA in {wheel.name}")
        metadata = HeaderParser().parsestr(
            archive.read(metadata_files[0]).decode("utf-8")
        )

    name = canonicalize_name(metadata["Name"])
    version = metadata["Version"]
    purl = f"pkg:pypi/{name}@{version}"
    requirements = [Requirement(r) for r in metadata.get_all("Requires-Dist") or []]
    dependencies = sorted(
        (dependency_component(r) for r in requirements), key=lambda c: c["bom-ref"]
    )
    if len({c["bom-ref"] for c in dependencies}) != len(dependencies):
        raise ValueError(f"Duplicate Requires-Dist names in {wheel.name}")

    root: dict[str, Any] = {
        "type": "library",
        "bom-ref": purl,
        "name": name,
        "version": version,
        "purl": purl,
        "hashes": [
            {
                "alg": "SHA-256",
                "content": hashlib.sha256(wheel.read_bytes()).hexdigest(),
            }
        ],
        "externalReferences": [{"type": "vcs", "url": VCS_URL}],
        "properties": [
            {"name": "distribution:subject:filename", "value": wheel.name},
            {
                "name": "distribution:subject:digest-kind",
                "value": "final wheel SHA-256",
            },
        ],
    }
    if metadata["License-Expression"]:
        root["licenses"] = [{"expression": metadata["License-Expression"]}]

    return {
        "bomFormat": "CycloneDX",
        "specVersion": SPEC_VERSION,
        "version": 1,
        # No timestamp: published artifacts must be reproducible.
        "metadata": {"component": root},
        "components": dependencies,
        "dependencies": [
            {"ref": purl, "dependsOn": [c["bom-ref"] for c in dependencies]}
        ],
        "compositions": [
            # The wheel's own files are not enumerated.
            {"aggregate": "unknown", "assemblies": [purl]},
            # Requires-Dist is the complete list of direct dependencies.
            {"aggregate": "complete", "dependencies": [purl]},
        ],
    }


def main() -> None:
    """Write the SBOM of the wheel given on the command line next to it."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "wheel", type=Path, help="the built wheel, gets <wheel>.cdx.json next to it"
    )
    args = parser.parse_args()
    args.wheel.with_name(args.wheel.name + ".cdx.json").write_text(
        json.dumps(wheel_sbom(args.wheel), indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
