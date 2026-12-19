//! Bounded offline NU8 V6 AuxPoW fixtures using the unchanged existing solver.
//! These synthetic proofs do not assert parent rewards or canonical-chain inclusion.

use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};

use serde_json::{json, Value};
use wcash_zcash_aux::{miner_data_commitment, AuxPowError};
use wcash_zec_parent_nu8::{canonical_nu8_coinbase, NU8_BRANCH_ID};
use zebra_chain::{
    block::Block,
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    work::difficulty::CompactDifficulty,
};

use super::*;

type Result<T> = std::result::Result<T, String>;
const CHILD_BITS: u32 = 0x203f_ffff;
const HISTORY: [u8; 32] = [0x22; 32];
const LIMIT: Duration = Duration::from_secs(120);
const NONCES: u64 = 8;
const CASES: [(&str, u32, bool); 2] = [
    ("nu8-v6-dual", 0x207f_ffff, true),
    ("nu8-v6-wec-only", 0x1f00_ffff, false),
];
const QUALIFICATION: &str = "genuine solved synthetic NU8 AuxPoW only; not a valid parent reward, canonical chain inclusion or full-state block acceptance";
const SOURCE_CHILD: &str = include_str!("../vectors/wcash-valid-auxpow-block-nonzero-prev.txt");
const SOURCE_COINBASE: &str =
    include_str!("../../../wcash-zec-parent-nu8/test-vectors/nu8-v6-coinbase.hex");

fn target(bits: u32) -> Result<Target> {
    let compact = CompactDifficulty::from_bytes_in_display_order(&bits.to_be_bytes())
        .map_err(|e| e.to_string())?;
    let expanded = compact.to_expanded().ok_or("invalid target")?;
    assert_eq!(expanded.to_compact(), compact);
    let value: U256 = expanded.into();
    Target::from_le_bytes(value.to_little_endian()).map_err(|e| e.to_string())
}

fn child() -> Result<Block> {
    let bytes = hex::decode(SOURCE_CHILD.trim()).map_err(|e| e.to_string())?;
    let mut child: Block = bytes
        .as_slice()
        .zcash_deserialize_into()
        .map_err(|e| e.to_string())?;
    let header = Arc::make_mut(&mut child.header);
    header.difficulty_threshold =
        CompactDifficulty::from_bytes_in_display_order(&CHILD_BITS.to_be_bytes())
            .map_err(|e| e.to_string())?;
    header.solution = Solution::for_wcash(vec![]).map_err(|e| e.to_string())?;
    Ok(child)
}

fn prepared(child: &Block, parent_bits: u32) -> Result<PreparedJob> {
    let mut bytes = hex::decode(SOURCE_COINBASE.trim()).map_err(|e| e.to_string())?;
    let original = canonical_nu8_coinbase(&bytes).map_err(|e| e.to_string())?;
    assert_eq!(original.version(), 6);
    assert_eq!(u32::from(original.consensus_branch_id()), NU8_BRANCH_ID);
    let old_auth = original.auth_digest().unwrap();
    let old_id = original.hash();
    let input = original.inputs().remove(0);
    let script = input.coinbase_script().ok_or("missing coinbase script")?;
    let script_start = 20 + 1 + 36 + 1;
    assert_eq!(bytes[script_start - 1], u8::try_from(script.len()).unwrap());
    assert_eq!(
        &bytes[script_start..script_start + script.len()],
        script.as_slice()
    );
    let carrier = miner_data_commitment(child.hash().0, &[], 0, 7).map_err(|e| e.to_string())?;
    let end = script_start + script.len();
    assert_eq!(
        &bytes[end - 44..end - 40],
        &wcash_zcash_aux::MERGED_MINING_MARKER
    );
    bytes[end - carrier.len()..end].copy_from_slice(&carrier);
    let updated = canonical_nu8_coinbase(&bytes).map_err(|e| e.to_string())?;
    assert_eq!(updated.hash(), old_id);
    assert_ne!(updated.auth_digest().unwrap(), old_auth);
    let mut header = [0; HEADER_INPUT_BYTES];
    header[..4].copy_from_slice(&4u32.to_le_bytes());
    header[4..36].copy_from_slice(&[0x55; 32]);
    header[36..68].copy_from_slice(&updated.hash().0);
    header[68..100].copy_from_slice(&block_commitments_hash(
        HISTORY,
        updated.auth_digest().unwrap().0,
    ));
    header[100..104].copy_from_slice(&1u32.to_le_bytes());
    header[104..108].copy_from_slice(&parent_bits.to_le_bytes());
    PreparedJob::from_live_template_with_parent_rules(
        child.hash().0,
        target(CHILD_BITS)?,
        bytes,
        header,
        vec![],
        vec![],
        HISTORY,
        7,
        ParentCoinbaseRules::LegacyAndNu7AndNu8,
    )
    .map_err(|e| e.to_string())
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| e.to_string())?;
    file.write_all(bytes).map_err(|e| e.to_string())?;
    file.sync_all().map_err(|e| e.to_string())
}

fn verify(bytes: &[u8], metadata: &Value) -> Result<()> {
    let proof = AuxPowProof::decode(bytes).map_err(|e| e.to_string())?;
    assert_eq!(proof.encode().map_err(|e| e.to_string())?, bytes);
    let child = child()?;
    assert_eq!(metadata["qualification"], QUALIFICATION);
    assert_eq!(metadata["proof_sha256"], hex::encode(Sha256::digest(bytes)));
    assert_eq!(metadata["child_hash_le"], hex::encode(child.hash().0));
    assert_eq!(
        metadata["source_child_sha256"],
        hex::encode(Sha256::digest(
            hex::decode(SOURCE_CHILD.trim()).map_err(|e| e.to_string())?
        ))
    );
    assert_eq!(
        metadata["source_coinbase_sha256"],
        hex::encode(Sha256::digest(
            hex::decode(SOURCE_COINBASE.trim()).map_err(|e| e.to_string())?
        ))
    );
    let attempts = metadata["attempted_nonces"]
        .as_u64()
        .ok_or("missing attempt count")?;
    assert!((1..=NONCES).contains(&attempts));
    let (_, expected_bits, expected_dual) = CASES
        .iter()
        .find(|(name, _, _)| metadata["name"] == *name)
        .ok_or("unknown fixture name")?;
    let child_bytes = hex::decode(
        metadata["child_block_hex"]
            .as_str()
            .ok_or("missing exact child block")?,
    )
    .map_err(|e| e.to_string())?;
    let attached: Block = child_bytes
        .as_slice()
        .zcash_deserialize_into()
        .map_err(|e| e.to_string())?;
    assert_eq!(
        attached
            .zcash_serialize_to_vec()
            .map_err(|e| e.to_string())?,
        child_bytes
    );
    assert_eq!(attached.hash(), child.hash());
    assert_eq!(attached.transactions, child.transactions);
    assert_eq!(
        attached
            .header
            .solution
            .as_wcash()
            .ok_or("missing exact witness")?
            .as_bytes(),
        bytes
    );
    let coinbase = canonical_nu8_coinbase(proof.coinbase_bytes()).map_err(|e| e.to_string())?;
    assert_eq!(coinbase.version(), 6);
    assert_eq!(u32::from(coinbase.consensus_branch_id()), NU8_BRANCH_ID);
    assert_eq!(metadata["coinbase_txid_le"], hex::encode(coinbase.hash().0));
    assert_eq!(
        metadata["coinbase_auth_digest_le"],
        hex::encode(coinbase.auth_digest().unwrap().0)
    );
    let network =
        zebra_chain::parameters::Network::try_new_wcash_mainnet().map_err(|e| e.to_string())?;
    for height in [91_921, 91_922, 91_923, 91_921] {
        let policy = ParentCoinbaseRules::for_candidate_height_with_nu8(
            height,
            network.wcash_nu7_parent_activation_height().map(u32::from),
            network.wcash_nu8_parent_activation_height().map(u32::from),
        )
        .map_err(|e| e.to_string())?;
        let checked = proof.validate_with_parent_rules(child.hash().0, target(CHILD_BITS)?, policy);
        if height < 91_922 {
            assert!(matches!(
                checked,
                Err(AuxPowError::UnsupportedParentCoinbaseBranch(NU8_BRANCH_ID))
            ));
        } else {
            checked.map_err(|e| e.to_string())?;
        }
    }
    let parent_bits = u32::try_from(
        metadata["parent_bits"]
            .as_u64()
            .ok_or("missing parent bits")?,
    )
    .map_err(|e| e.to_string())?;
    assert_eq!(proof.parent_header().advertised_n_bits(), parent_bits);
    let dual = metadata["dual_target_winner"]
        .as_bool()
        .ok_or("missing winner classification")?;
    assert_eq!(parent_bits, *expected_bits);
    assert_eq!(dual, *expected_dual);
    let parent_result = proof.parent_header().validate_work(target(parent_bits)?);
    assert_eq!(parent_result.is_ok(), dual);
    assert_eq!(
        metadata["parent_hash_le"],
        hex::encode(proof.parent_header().block_hash().into_le_bytes())
    );
    let mut wrong_child = child.hash().0;
    wrong_child[0] ^= 1;
    assert!(proof
        .validate_with_parent_rules(
            wrong_child,
            target(CHILD_BITS)?,
            ParentCoinbaseRules::LegacyAndNu7AndNu8
        )
        .is_err());
    let mut wrong_header = *proof.parent_header().as_bytes();
    wrong_header[4] ^= 1;
    assert!(ParentHeader::decode(&wrong_header)
        .map_err(|e| e.to_string())?
        .validate_work(Target::MAX)
        .is_err());
    Ok(())
}

#[test]
#[ignore = "manual offline standard solver; fresh WCASH_NU8_VECTOR_OUTPUT_DIR required; run alone"]
fn generate_nu8_v6_vectors_offline() -> Result<()> {
    let directory = std::env::var_os("WCASH_NU8_VECTOR_OUTPUT_DIR")
        .map(std::path::PathBuf::from)
        .ok_or("missing output directory")?;
    assert!(directory.is_absolute() && directory.is_dir() && !directory.is_symlink());
    assert!(fs::read_dir(&directory)
        .map_err(|e| e.to_string())?
        .next()
        .is_none());
    let started = Instant::now();
    let (stop, stopped) = mpsc::channel();
    let failure_dir = directory.clone();
    let watcher = thread::spawn(move || {
        if matches!(
            stopped.recv_timeout(LIMIT),
            Err(mpsc::RecvTimeoutError::Timeout)
        ) {
            let _ = write_new(
                &failure_dir.join("generator-timeout.json"),
                b"{\"failure\":\"120 second total solver watchdog\"}\n",
            );
            std::process::exit(124);
        }
    });
    let result = (|| {
        let child = child()?;
        let mut completed = Vec::new();
        for (name, parent_bits, dual) in CASES {
            let job = prepared(&child, parent_bits)?;
            let mut winner = None;
            let mut attempts = 0;
            for nonce in 0..NONCES {
                if started.elapsed() >= LIMIT {
                    break;
                }
                attempts += 1;
                match job.solve_with_cancel(nonce, 1, || started.elapsed() >= LIMIT) {
                    Ok(solved)
                        if target(parent_bits)?
                            .is_met_by_le_hash(solved.parent_block_hash_le())
                            == dual =>
                    {
                        winner = Some(solved);
                        break;
                    }
                    Ok(_) | Err(MinerError::SolverExhausted { .. }) => {}
                    Err(error) => return Err(error.to_string()),
                }
            }
            let Some(solved) = winner else {
                write_new(&directory.join(format!("{name}-exhausted.json")), &serde_json::to_vec(&json!({"attempts":attempts,"elapsed_seconds":started.elapsed().as_secs_f64()})).map_err(|e| e.to_string())?)?;
                if completed.is_empty() {
                    return Err("first mandatory dual case exhausted its bounded budget".into());
                }
                break;
            };
            let coinbase = canonical_nu8_coinbase(solved.proof().coinbase_bytes())
                .map_err(|e| e.to_string())?;
            let mut attached = child.clone();
            attached.header = Arc::new(
                job.attach_to_header(child.header.as_ref().clone(), &solved)
                    .map_err(|e| e.to_string())?,
            );
            let metadata = json!({"name":name,"qualification":QUALIFICATION,"version":1,"parent_coinbase_version":6,"parent_branch_id":NU8_BRANCH_ID,
                "attempted_nonces":attempts,"elapsed_seconds":started.elapsed().as_secs_f64(),"parent_bits":parent_bits,"child_bits":CHILD_BITS,"dual_target_winner":dual,
                "child_hash_le":hex::encode(child.hash().0),"fixture_child_height":child.coinbase_height().map(u32::from),
                "policy_candidate_heights_tested":[91921,91922,91923],"parent_hash_le":hex::encode(solved.parent_block_hash_le()),
                "child_block_hex":hex::encode(attached.zcash_serialize_to_vec().map_err(|e| e.to_string())?),
                "coinbase_txid_le":hex::encode(coinbase.hash().0),"coinbase_auth_digest_le":hex::encode(coinbase.auth_digest().unwrap().0),
                "proof_sha256":hex::encode(Sha256::digest(solved.encoded_proof())),"source_child_sha256":hex::encode(Sha256::digest(hex::decode(SOURCE_CHILD.trim()).map_err(|e| e.to_string())?)),
                "source_coinbase_sha256":hex::encode(Sha256::digest(hex::decode(SOURCE_COINBASE.trim()).map_err(|e| e.to_string())?))});
            verify(solved.encoded_proof(), &metadata)?;
            write_new(
                &directory.join(format!("{name}.proof.hex")),
                format!("{}\n", hex::encode(solved.encoded_proof())).as_bytes(),
            )?;
            write_new(
                &directory.join(format!("{name}.json")),
                &serde_json::to_vec_pretty(&metadata).map_err(|e| e.to_string())?,
            )?;
            completed.push(name);
        }
        let manifest = json!({"complete":true,"cases":completed,"qualification":QUALIFICATION,
            "max_nonces_per_case":NONCES,"global_wall_clock_seconds":120,
            "solver":"unchanged equihash0.3.0 Tromp200,9 single-thread implementation",
            "all_requested_cases_completed":completed.len()==CASES.len()});
        write_new(
            &directory.join("manifest.json"),
            &serde_json::to_vec_pretty(&manifest).map_err(|e| e.to_string())?,
        )?;
        Ok::<(), String>(())
    })();
    let _ = stop.send(());
    let _ = watcher.join();
    match result {
        Ok(()) => {
            // All files are written once; the final manifest authorizes only verified cases.
            Ok(())
        }
        Err(error) => {
            let _ = write_new(
                &directory.join("generator-failure.json"),
                &serde_json::to_vec(&json!({"failure":error,"qualification":QUALIFICATION}))
                    .unwrap(),
            );
            Err(error)
        }
    }
}

#[test]
fn stored_nu8_v6_vectors_verify_without_solving() -> Result<()> {
    let directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../wcash-zcash-aux/test-vectors/nu8");
    let manifest: Value = serde_json::from_slice(
        &fs::read(directory.join("manifest.json")).map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    assert_eq!(manifest["complete"], true);
    let cases = manifest["cases"].as_array().ok_or("missing cases")?;
    assert!(!cases.is_empty() && cases.iter().any(|name| name == "nu8-v6-dual"));
    let names = cases
        .iter()
        .map(|name| name.as_str().ok_or_else(|| "invalid case".to_string()))
        .collect::<Result<std::collections::BTreeSet<_>>>()?;
    assert_eq!(names.len(), cases.len());
    assert_eq!(
        manifest["all_requested_cases_completed"],
        cases.len() == CASES.len()
    );
    for name in cases {
        let name = name.as_str().ok_or("invalid case")?;
        assert!(CASES.iter().any(|(expected, _, _)| *expected == name));
        let proof = hex::decode(
            fs::read_to_string(directory.join(format!("{name}.proof.hex")))
                .map_err(|e| e.to_string())?
                .trim(),
        )
        .map_err(|e| e.to_string())?;
        let metadata: Value = serde_json::from_slice(
            &fs::read(directory.join(format!("{name}.json"))).map_err(|e| e.to_string())?,
        )
        .map_err(|e| e.to_string())?;
        assert_eq!(metadata["name"], name);
        verify(&proof, &metadata)?;
    }
    Ok(())
}
