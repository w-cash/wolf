# Dormant NU8 parent-proof compatibility

Status: design for review, not an activated Mainnet release.

The operator's 19 December 2026 request to restore ZecWec mining provides the
scope for this repair. Implementation starts from Wolf
`0b3ff1fd7bfa77ae959c55d4ea57d212c4de0cfa`. No public NU8 activation height is
selected. No production service, funds, accounting data or wallet is changed.

## Failure and upstream contract

Zcash NU8 uses branch `0x42e13092` from parent height 3,685,000. The deployed
Zebra 7 parent nodes cannot follow it. Zebra 8.0.1 is the pinned replacement
baseline, with the existing private parent RPC extensions ported separately.
See the [release](https://github.com/ZcashFoundation/zebra/releases/tag/v8.0.1),
[branch definitions](https://github.com/ZcashFoundation/zebra/blob/v8.0.1/zebra-chain/src/parameters/network_upgrade.rs)
and [transaction checks](https://github.com/ZcashFoundation/zebra/blob/v8.0.1/zebra-consensus/src/transaction/check.rs).

Wolf currently admits only frozen legacy domains and explicit NU7 v5/v6
coinbases. NU8 transactions need the NU8 branch even in the v5/v6 formats.
NU8 also adds v7 coinbases, whose metadata carrier differs from the existing
AuxPoW v2 adapter. This repair initially supports a canonical **NU8 v5/v6
coinbase** supplied by the private parent template. The parent node still
validates the complete selected transaction set, including v7 transactions.
It must validate the exact assembled parent proposal under ordinary NU8 rules.
No version, branch, proof-of-work, payout or parent-context check is bypassed.

## Consensus isolation

1. Preserve `Legacy` and `LegacyAndNu7`, their old parser dependencies and their
   exact accepted encodings. The existing NU7 Mainnet boundary 51,350 remains
   unchanged. A failed old-format parse is never retried with a newer parser.
2. Add `LegacyAndNu7AndNu8` as a separate policy. It adds only the official NU8
   branch with v5/v6 coinbases through a new isolated canonical NU8 adapter.
   It rejects v7 coinbases, unknown branches and experimental placeholders.
3. Add a selector taking independent optional NU7 and NU8 candidate-child-height
   boundaries. Preserve the old selector's behavior. A missing NU8 boundary
   retains the current acceptance set at every height. Node and backend derive
   their policies from the same deterministic Wcash network/candidate context.
   Do not use the live Zcash tip, clock or a production runtime override.
4. Leave the shipped NU8 boundary disabled on every network in this development
   change. Exercise synthetic child heights only through tests. A later reviewed
   release needs a fixed coordinated Mainnet boundary and operator adoption.
5. Preserve existing job IDs for existing policies. Bind the new policy into new
   jobs with its own versioned job-policy domain. Retained jobs retain their
   original rules and historical candidate height through replay and reorgs.
6. Leave AuxPoW v2 framing and all Wcash transaction, identity, monetary, wallet,
   journal, PostgreSQL and node-state formats unchanged.

The new adapter pins the official Zebra 8.0.1 source revision. It returns bounded
canonical coinbase metadata and digests, not public proof-validation authority.
No modern dependency may replace the old Wcash or NU7 parsing closure silently.
Any necessary source isolation changes only dependency routing and retains
authenticated upstream Rust sources and licenses byte-for-byte.

## Validation before promotion

- Exhaustively retain the frozen legacy branch set and existing NU7 tests.
- Test no NU8 activation, synthetic height minus one/at/plus one, and reorgs back
  across the boundary. Test invalid activation ordering fail closed.
- Use independent exact NU8 v5/v6 coinbase bytes and expected transaction/auth
  digests; reject wrong branches, v7 coinbases, malformed/noncanonical encodings,
  trailing bytes, missing miner data and oversized input. Preserve old fixtures.
- Check that parser or policy capability alone never produces a valid winning
  proof: the complete existing commitment, Merkle, target and Equihash checks
  remain mandatory. Normal tests verify stored proofs and never run a solver.
- Before any activated release, qualify genuine stored WEC-only and dual-chain
  proofs, exact parent context and rewards, template/proposal validation,
  notifications, durable winner replay, receipts, canonical confirmation and
  restart recovery against the matching parent-node/backend artifacts.
- Run formatting and relevant local checks off the pool VPS. Record unexecuted
  build, lint, full-workspace and release checks explicitly; partial tests do not
  establish production readiness.

## Deployment gate

Parent-node state backups must precede the separate Zebra v29-to-v30 migration.
Do not select a Mainnet NU8 activation from the stale local WEC height 91,921.
Verify network state, agree on the boundary and coordinate validating operators
before an activation release. Updating this pool alone can create rejected WEC
blocks. No dormant parser test or upgraded Zcash binary closes that rollout gate.
