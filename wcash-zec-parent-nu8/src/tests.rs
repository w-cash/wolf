use super::*;
use chain::serialization::{ZcashDeserialize, ZcashSerialize};

fn fixtures() -> impl Iterator<Item = (Vec<u8>, serde_json::Value)> {
    let metadata: Vec<serde_json::Value> =
        serde_json::from_str(include_str!("../test-vectors/nu8-coinbase.json")).unwrap();
    [
        include_str!("../test-vectors/nu8-v5-coinbase.hex"),
        include_str!("../test-vectors/nu8-v6-coinbase.hex"),
    ]
    .into_iter()
    .zip(metadata)
    .map(|(encoded, info)| (hex::decode(encoded.trim()).unwrap(), info))
}

#[test]
fn exact_nu8_v5_v6_coinbases_match_independent_digest_vectors() {
    // These wire-grammar/hashlib vectors establish codec interoperability, not
    // genuine rewards, chain inclusion or solved proof-of-work validity.
    for (bytes, info) in fixtures() {
        let tx = canonical_nu8_coinbase(&bytes).unwrap();
        assert_eq!(u64::from(tx.version()), info["version"].as_u64().unwrap());
        assert_eq!(u32::from(tx.consensus_branch_id()), NU8_BRANCH_ID);
        assert_eq!(
            hex::encode(tx.hash().0),
            info["transaction_id_raw"].as_str().unwrap()
        );
        assert_eq!(
            hex::encode(tx.auth_digest().unwrap().0),
            info["authorizing_data_digest_raw"].as_str().unwrap()
        );
        assert_eq!(tx.coinbase_height(), Some(chain::block::Height(3_685_000)));
        assert_eq!(
            hex::encode(tx.inputs()[0].miner_data().unwrap()),
            info["miner_data"].as_str().unwrap()
        );
        assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
    }
}

#[test]
fn bounded_adapter_rejects_wrong_domain_noncanonical_and_noncoinbase_bytes() {
    for (bytes, _) in fixtures() {
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(matches!(
            canonical_nu8_coinbase(&trailing),
            Err(ParentError::NonCanonicalCoinbase)
        ));
        let mut old_branch = bytes.clone();
        old_branch[8..12].copy_from_slice(&0x7719_0ad9u32.to_le_bytes());
        assert!(matches!(
            canonical_nu8_coinbase(&old_branch),
            Err(ParentError::UnsupportedBranch(0x7719_0ad9))
        ));
        let mut not_coinbase = bytes.clone();
        not_coinbase[21] = 1;
        assert!(matches!(
            canonical_nu8_coinbase(&not_coinbase),
            Err(ParentError::NotCoinbase)
        ));
        let mut bad_height = bytes.clone();
        bad_height[58] = 0;
        assert!(canonical_nu8_coinbase(&bad_height).is_err());
        let mut oversized_count = bytes[..20].to_vec();
        oversized_count.push(0xff);
        oversized_count.extend_from_slice(&u64::MAX.to_le_bytes());
        assert!(canonical_nu8_coinbase(&oversized_count).is_err());
        for length in [0, 8, 12, 20, 58, bytes.len() - 1] {
            assert!(canonical_nu8_coinbase(&bytes[..length]).is_err());
        }
    }
    assert!(matches!(
        canonical_nu8_coinbase(&vec![0; MAX_PARENT_COINBASE_BYTES + 1]),
        Err(ParentError::CoinbaseTooLarge)
    ));
}

#[test]
fn unsupported_v7_carrier_is_rejected_before_its_new_bundle_language() {
    // A version-prefix rejection test; this is not labeled a valid V7 coinbase.
    assert!(matches!(
        canonical_nu8_coinbase(&0x8000_0007u32.to_le_bytes()),
        Err(ParentError::UnsupportedVersion(7))
    ));
}

#[test]
fn upstream_eight_retains_stored_nu7_coinbase_bytes_and_digests() {
    let metadata: Vec<serde_json::Value> = serde_json::from_str(include_str!(
        "../../wcash-zec-parent/test-vectors/nu7-coinbase.json"
    ))
    .unwrap();
    for (encoded, info) in [
        include_str!("../../wcash-zec-parent/test-vectors/nu7-v5-coinbase.hex"),
        include_str!("../../wcash-zec-parent/test-vectors/nu7-v6-coinbase.hex"),
    ]
    .into_iter()
    .zip(metadata)
    {
        let bytes = hex::decode(encoded.trim()).unwrap();
        let tx = chain::transaction::Transaction::zcash_deserialize(bytes.as_slice()).unwrap();
        assert_eq!(tx.zcash_serialize_to_vec().unwrap(), bytes);
        assert_eq!(
            hex::encode(tx.hash().0),
            info["transaction_id_raw"].as_str().unwrap()
        );
        assert_eq!(
            hex::encode(tx.auth_digest().unwrap().0),
            info["authorizing_data_digest_raw"].as_str().unwrap()
        );
        assert!(matches!(
            canonical_nu8_coinbase(&bytes),
            Err(ParentError::UnsupportedBranch(0x7719_0ad9))
        ));
    }
}
