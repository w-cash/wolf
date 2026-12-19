# Wcash NU8 parent recovery design

Scope: the maintainer's direct December 19 request to restore ZecWec mining and
payout services authorizes this Wcash-maintained fork integration. This work
does not propose a change to upstream Zebra consensus or an upstream Zebra PR.

Base: official Zebra 8.0.1, `ffb797028f9559fe330ee87f40d23068174cd834`.
Private contract reference: Wcash's `zec-parent-v7.0.0` release,
`2bfe85c7cb1d47e076a1400b738554f280ee439d`.

## Design

Preserve upstream NU8 validation, networking, authentication, state migration
and end-of-support boundaries. Port the bounded private merged-template,
payout-commitment, exact predecessor-context and block-status RPC contracts.
Ordinary templates retain upstream behavior.

The initial private-template strategy is a NU8-domain V5/V6 coinbase using the
established authorizing-data carrier. Upstream permits those transaction
versions under NU8; full-block proposal validation remains the acceptance gate.
V7 coinbase data contributes to its transaction identifier, so moving the old
carrier into a V7 coinbase is not an equivalent port. Selected ordinary V7
transactions remain supported by upstream parsing and validation.

The parent context retains version 1, exact predecessor hash, candidate height
and predecessor NSM atomic balance. Every independent validator must report the
same context before accepting the exact prepared proposal. No live-tip sample
or guessed reserve replaces it. Historical replay retains exact serialized
proofs and transaction identities.

WEC's NU8 parent-domain activation is a separate coordinated child-consensus
decision. This branch does not select a WEC activation height or authorize a
production rollout. It does not change PostgreSQL, wallet data or payout
reservations.

## Validation plan

1. Run formatting and source-diff checks before compilation. Keep all
   consensus/EOS changes absent from the parent diff.
2. Test the helper's existing fixed carrier vectors and new RPC shape/context
   cases. Verify ordinary NU8 templates keep V7 while private templates use an
   upstream-valid legacy-format coinbase with the actual NU8 branch.
3. Check exact canonical round trips, preserved transaction identifier,
   recomputed authorizing/block commitments and unchanged configured recipient.
   Include NSM, fee, two-lockbox, positive-fee and disbursement boundaries.
4. Test independent exact proposal validation, block-status membership across
   reorgs, retained submission retries and old proof replay. Genuine solved
   merged-stack and migration/restore qualification are separate release gates.
5. Build and qualify off the pool VPS only. Before any production v30 startup,
   preserve complete stopped v29 caches and establish rollback capacity.

Unexecuted checks remain unexecuted; a source patch or passing parser fixture
does not establish production readiness.


## Initial implementation evidence

The local patch preserves upstream consensus/EOS source and ordinary V7
construction. Private requests select V6 through upstream `BuildConfig::Coinbase`
and an isolated coinbase cache; recipient/data overrides detach both caches.
The private request's exact carrier is budgeted before selection and rechecked
against final block bytes and sigops. Existing exact context/status and retained
local-write delivery contracts are carried forward from the pinned Wcash parent
release.

Formatting, manifest metadata and whitespace checks passed with explicitly
selected Rust 1.97.1. A standalone copy of the exact helper source with pinned
parent dependency versions passed all seven helper tests. This is limited helper
coverage: parent RPC/state/network compilation, the new NU8 coinbase tests,
independent full-block proposals and migration/release checks have not run.
The dedicated Linux workflow uses the upstream-pinned Rust 1.100.0 and runs
changed-crate lint and focused RPC/template/context/gossip tests off production.

Two additional RPC regressions now exercise the actual boundary rather than
only constructing templates. Alternating ordinary/private requests, in both
orders and with the ordinary precomputed cache enabled or disabled, must keep
ordinary V7 coinbase bytes unchanged while private V6 commitments remain child
isolated. An actual private NU8 RPC template is also serialized as a complete
unsolved proposal and passed through the real semantic block and transaction
verifiers. A correctly recomputed proposal with the wrong coinbase expiry must
reach those verifiers and fail before the contextual fixture accepts it.

Those tests use a fixed predecessor-state fixture, no selected transactions and
a transparent recipient. The fixture independently checks exact predecessor,
NSM pools, subsidy, implicit lockbox deposits, miner fees and value-pool changes;
it does not substitute for real-state synchronization, selected-V7 integration,
shielded private payouts or solved-winner qualification. They require the Linux
execution gate; no full Mac build was run to add them.
