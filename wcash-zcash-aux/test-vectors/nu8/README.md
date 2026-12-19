# Genuine synthetic NU8 V6 AuxPoW vectors

Both cases contain a genuine standard Equihash (200,9) solution, generated
off-production by the unchanged `equihash 0.3.0` Tromp solver. The dual case meets
both encoded targets; the WEC-only case meets the child target and fails the
advertised parent target. No verifier, hash or proof-of-work check is skipped.

`job::nu8_vectors::stored_nu8_v6_vectors_verify_without_solving` verifies these
bytes during ordinary merge-miner library tests. Generation is a separately
ignored test, requires a fresh `WCASH_NU8_VECTOR_OUTPUT_DIR`, permits at most eight
nonce runs per case and has a 120-second total watchdog. Never run a generator
on a production node or submit these fixtures to a network.

The December 19 generation completed both cases in 2.48 seconds of test runtime,
with approximately 158 MiB observed process-group RSS. The dual case needed four
nonce runs and the WEC-only case one. Logs and the resource receipt are retained
outside the build target. These measurements are evidence for that run, not a
guarantee for another machine or input.

The verifier checks canonical proof/coinbase encoding, exact NU8 branch, V6
transaction and authorizing-data digests, child commitment, both target
classifications, wrong-child/header rejection and Mainnet's candidate policy
selection at 91,921/91,922/91,923, including a return below activation. Historical
NU7 stored vectors are replayed separately without a solver.

These are **synthetic proof fixtures, not valid Mainnet blocks**. The source child
is the existing height-1 fixture with an easy synthetic target; the policy heights
are independently tested rule contexts, not a claim that it is a height-91,922
block. The NU8 coinbase comes from the canonical codec fixture and does not claim
a consensus-valid parent reward. These vectors establish actual AuxPoW validity;
parent reward, real-state context, canonical-chain inclusion and production
deployment remain separate qualifications.
