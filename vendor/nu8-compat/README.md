# Isolated NU8 source snapshots

These authenticated crates.io archives preserve the historical Wcash and
NU7 parent parsers while the new NU8 parent types use their required address
decoding dependency. `SNAPSHOTS.json` records each registry archive checksum and
every original published file hash. The archive checksums were checked against
the HTTPS crates.io sparse registry index before extraction.

All 240 published Zebra-chain Rust files were compared byte-for-byte with
official Zebra 8.0.1 commit `ffb797028f9559fe330ee87f40d23068174cd834`.
The published package omits the repository's two root license files, so exact
copies of those upstream files are included with their provenance and hashes.
The Zcash-address archive retains its published source and both license files.

Only normalized Cargo-manifest dependency routing changes. New parent packages
point to their isolated upstream dependencies so the existing Equihash, Halo2,
incremental Merkle tree, Pasta and Sinsemilla package versions remain present.
In particular, the NU8 Equihash feature set cannot enable the new unsafe verifier
feature on Wcash's existing Equihash package. The optional Zebra test helper
points to the same official Zebra revision.

F4Jumble uses the already authenticated released 0.1.2 snapshot. This avoids
upgrading historical Wcash F4Jumble 0.1.1 to a different accepted address-length
range. The existing NU7 snapshot's effective `std` feature remains enabled;
the new closure additionally selects its `default` alias for `std`. Its Rust
source does not test the `default` feature separately. Bip32 likewise reuses
the existing released 0.6.0 snapshot, leaving Wcash's exact registry prerelease
unchanged. No cryptographic Rust implementation is edited.

Check source hashes and dependency isolation from the workspace root:

```sh
cargo metadata --locked --format-version 1 > /tmp/wcash-nu8-metadata.json
python3 .github/scripts/verify-nu7-parent-snapshots.py --metadata /tmp/wcash-nu8-metadata.json
python3 .github/scripts/verify-nu8-parent-snapshots.py --metadata /tmp/wcash-nu8-metadata.json
```

These checks establish source and dependency boundaries, not full consensus or
deployment qualification. The NU8 Wcash activation remains disabled.
