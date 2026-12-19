# NU8 native backend recovery

The operator's 19 December request authorizes restoring the existing ZecWec
mining and payout services. This integration starts from Wolf
`0b3ff1fd7bfa77ae959c55d4ea57d212c4de0cfa`, including the deployed proposal-race
and candidate-stall fixes. It is developed and tested off the pool VPS.

## Boundaries

Use the independently pinned official Zebra 8.0.1 types only for the native
Zcash runtime, current templates, parent observation and exact retained Zcash
block decoding. Keep the historical Wcash transaction codec and existing
legacy/NU7 AuxPoW decoding closures unchanged. The shared new NU8 adapter is
`wcash-zec-parent-nu8` in the separate parent-policy change.

Zebra 8 decodes selected NU8 v7 transactions. Private merged templates retain
a canonical NU8 v5/v6 coinbase, preserving the established AuxPoW v2 carrier.
Reject v7 coinbases for this carrier. Ordinary parent-node v7 templates remain
unchanged. Parent proposal validation must use the exact prepared bytes and
independently agreed predecessor context.

Every current template must have the branch required at its Zcash height and
be authorized by the candidate Wcash child policy. The recovery candidate
proposes Mainnet child height 91,922, with Testnet and Regtest disabled;
promotion still requires coordinated validating-operator adoption. Never infer
authorization from parser support or the live parent tip alone. Preserve existing historical
job identifiers; new-policy jobs use the separate policy identifier.

Use upstream 8 subsidy, miner-fee, NSM and funding-stream calculations with
the existing exact predecessor NSM context. Both deferred lockbox receivers
have no transparent output. All actual mandatory funding and disbursement
outputs must still match exactly; remaining outputs must pay the configured
recipient. Address and note-recovery types stay in the same versioned parent
dependency closure.

Journal formats, accounting, recipient configuration, winner receipts and
retry semantics remain unchanged. Retained blocks must round-trip byte for
byte, match their recorded identity/height/target, and pass the existing
proof checks. Updating a parser never authorizes an unsolved block.

## Checks

Retain existing native NU7 vectors, recipient and fee tests, late-winner replay,
canonical block metadata binding and independent submission checks. Add NU8
v5/v6 template and selected-v7 cases, both lockboxes, private-carrier rejection,
wrong-domain/policy rejection and exact retained historical byte comparisons.
Use synthetic unsolved template fixtures and stored proofs; no production
test blocks or solver load on the pool server.

Compilation and passing unit fixtures alone do not establish Mainnet recovery.
Promotion additionally requires matching parent-node proposal checks, a
coordinated WEC activation release, synchronized validating nodes and verified
real Stratum/accounting/payout operation. Record every unexecuted gate.
