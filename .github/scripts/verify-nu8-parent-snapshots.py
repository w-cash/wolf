#!/usr/bin/env python3
"""Verify NU8-only dependency routing and isolation from historical parsers."""

import argparse
import hashlib
import importlib.util
import json
from pathlib import Path
import tomllib


def verify_sources(root):
    directory = root / "vendor/nu8-compat"
    entries = json.loads((directory / "SNAPSHOTS.json").read_text())
    assert {entry["name"] for entry in entries} == {
        "zebra-chain", "zcash_address", "equihash", "halo2_gadgets",
        "halo2_poseidon", "halo2_proofs", "incrementalmerkletree", "orchard",
        "pasta_curves", "reddsa", "redjubjub", "sapling-crypto", "sinsemilla",
        "zcash_primitives",
    }
    checked = []
    for entry in entries:
        package = directory / entry["name"]
        extra = entry.get("supplemental_upstream_files", {})
        expected_files = set(entry["files"]) | set(extra)
        assert {str(path.relative_to(package)) for path in package.rglob("*") if path.is_file()} == expected_files
        for relative, expected_hash in entry["files"].items():
            data = (package / relative).read_bytes()
            if relative == "Cargo.toml":
                for header, lines in entry["manifest_insertions"].items():
                    fields = tomllib.loads(lines)
                    if set(fields) == {"path"}:
                        target = (package / fields["path"]).resolve()
                        assert target in {
                            *((directory / item["name"]).resolve() for item in entries),
                            (root / "vendor/nu7-compat/f4jumble").resolve(),
                        }
                    else:
                        assert fields == {
                            "git": "https://github.com/ZcashFoundation/zebra",
                            "rev": "ffb797028f9559fe330ee87f40d23068174cd834",
                        }
                        assert entry["name"] == "zebra-chain" and header == "[dependencies.zebra-test]"
                    inserted = (header + "\n" + lines).encode()
                    assert data.count(inserted) == 1
                    data = data.replace(inserted, (header + "\n").encode())
            assert hashlib.sha256(data).hexdigest() == expected_hash, (entry["name"], relative)
        for relative, provenance in extra.items():
            assert hashlib.sha256((package / relative).read_bytes()).hexdigest() == provenance["sha256"]
        checked.append(f'{entry["name"]}@{entry["version"]}')
    return checked


def verify_graph(root, metadata_path):
    module_path = root / ".github/scripts/verify-nu7-parent-snapshots.py"
    spec = importlib.util.spec_from_file_location("nu7_snapshot_checks", module_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    historical = module.verify_graph(root, metadata_path)
    metadata = json.loads(metadata_path.read_text())
    packages = {package["id"]: package for package in metadata["packages"]}
    nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}
    modern_root = (root / "vendor/nu8-compat").resolve()
    old_parent = [key for key, value in packages.items() if value["name"] == "wcash-zec-parent"]
    assert len(old_parent) == 1
    visited, pending = set(), old_parent.copy()
    while pending:
        key = pending.pop()
        if key in visited:
            continue
        visited.add(key)
        assert not Path(packages[key]["manifest_path"]).resolve().is_relative_to(modern_root)
        assert not (packages[key]["name"] == "zebra-chain" and packages[key]["version"] == "20.0.0")
        pending.extend(nodes[key]["dependencies"])
    for name, version in [("zebra-chain", "20.0.0"), ("zcash_address", "0.15.0")]:
        matches = [value for value in packages.values() if value["name"] == name and value["version"] == version]
        assert len(matches) == 1
        assert Path(matches[0]["manifest_path"]).resolve().is_relative_to(modern_root)
    for name, old_version, modern_version in [
        ("equihash", "0.3.0", "0.3.1"),
        ("halo2_proofs", "0.4.0", "0.4.2"),
        ("incrementalmerkletree", "0.9.0", "0.9.2"),
        ("pasta_curves", "0.6.1", "0.6.4"),
        ("sinsemilla", "0.2.0", "0.2.1"),
    ]:
        old = [key for key, value in packages.items() if value["name"] == name and value["version"] == old_version]
        modern = [key for key, value in packages.items() if value["name"] == name and value["version"] == modern_version]
        assert len(old) == len(modern) == 1, name
        assert packages[old[0]]["source"].startswith("registry+"), name
        assert Path(packages[modern[0]]["manifest_path"]).resolve().is_relative_to(modern_root), name
        if name == "equihash":
            assert "unsafe-verifier" not in nodes[old[0]]["features"]
    return historical + ["existing NU7 parser excludes NU8 adapter closure"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metadata", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[2]
    result = {"nu8_snapshots_verified": verify_sources(root)}
    if args.metadata:
        result["historical_dependency_isolation_verified"] = verify_graph(root, args.metadata)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
