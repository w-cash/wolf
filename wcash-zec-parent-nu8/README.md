# Isolated NU8 parent adapter

This crate pins official Zebra 8.0.1 commit
`ffb797028f9559fe330ee87f40d23068174cd834` independently of the existing Wcash
and NU7 parent parsers. It exposes canonical upstream parent types for the
separate native Zcash lane and a bounded `canonical_nu8_coinbase` adapter for
NU8 v5/v6 coinbases carried by Wcash AuxPoW v2.

The adapter requires the exact NU8 branch `0x42e13092`, structural coinbase
identification, complete input consumption and a byte-for-byte canonical round
trip. V7 coinbases have a different miner-data carrier and are rejected by this
adapter. Upstream parent types still support v7 non-coinbase transactions.

Parsing does not establish a valid reward, parent-chain inclusion, proof of
work or authorization by a Wcash candidate's parent policy. The new Wcash
policy has a proposed fixed Mainnet boundary at child height 91,922, pending
a coordinated activation release. See the [design](../docs/nu8-parent-policy-design.md).

The [codec vectors](test-vectors/nu8-coinbase.json) use independently constructed
v5/v6 wire bytes and Python standard-library digest calculations. They are
unsolved, zero-value parser fixtures, not valid parent rewards or mining proofs.
Regenerate them with `python3 test-vectors/generate.py`; normal Rust tests only
read and verify stored bytes. No normal test runs a proof-of-work solver.
