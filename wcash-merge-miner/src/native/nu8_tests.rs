//! Unsolved NU8 template fixtures; these do not establish parent-block acceptance.

use hex::ToHex;
use wcash_zec_parent_nu8::chain::{
    amount::Amount,
    parameters::subsidy::{funding_stream_values, lockbox_id},
    transaction::LockTime,
    transparent::{Input, OutPoint, Output, Script},
};

use super::{
    nu7_tests::{fixture, prepare, tx_template},
    *,
};

const NU8_HEIGHT: u32 = 3_685_000;

#[test]
fn mainnet_child_boundary_authorizes_current_nu8_work_and_reorgs_back() {
    let mainnet = zebra_chain::parameters::Network::try_new_wcash_mainnet().unwrap();
    for (child_height, authorized) in [
        (91_921, false),
        (91_922, true),
        (91_923, true),
        (91_921, false),
    ] {
        let rules = ParentCoinbaseRules::for_candidate_height_with_nu8(
            child_height,
            mainnet.wcash_nu7_parent_activation_height().map(u32::from),
            mainnet.wcash_nu8_parent_activation_height().map(u32::from),
        )
        .unwrap();
        for version in [5, 6] {
            let (template, address) = fixture(NU8_HEIGHT + 1, 3_000_000_000, &[], version);
            let result = prepare(template, &address, rules);
            assert_eq!(
                result.is_ok(),
                authorized,
                "candidate child height {child_height}, parent v{version}"
            );
            if !authorized {
                assert!(
                    matches!(result, Err(MinerError::InvalidParentTemplate(reason)) if reason.contains("NU8 parent work is not authorized"))
                );
            }
        }
    }
}

#[test]
fn nu8_private_templates_require_explicit_child_policy_and_keep_v5_v6_carrier() {
    for height in [NU8_HEIGHT, NU8_HEIGHT + 1] {
        for version in [5, 6] {
            let (template, address) = fixture(height, 3_000_000_000, &[10_000, 10_001], version);
            for forbidden in [
                ParentCoinbaseRules::Legacy,
                ParentCoinbaseRules::LegacyAndNu7,
            ] {
                assert!(matches!(
                    prepare(template.clone(), &address, forbidden),
                    Err(MinerError::InvalidParentTemplate(reason)) if reason.contains("NU8 parent work")
                ));
            }
            let prepared =
                prepare(template, &address, ParentCoinbaseRules::LegacyAndNu7AndNu8).unwrap();
            let coinbase = &prepared.parent_proposal.transactions[0];
            assert_eq!(coinbase.version(), version);
            assert_eq!(coinbase.network_upgrade(), Some(NetworkUpgrade::Nu8));
            assert_eq!(
                u32::from(coinbase.consensus_branch_id()),
                wcash_zec_parent_nu8::NU8_BRANCH_ID
            );
            let parsed: Block = prepared
                .proposal_bytes
                .as_slice()
                .zcash_deserialize_into()
                .unwrap();
            assert_eq!(
                parsed.zcash_serialize_to_vec().unwrap(),
                prepared.proposal_bytes
            );
            assert_eq!(
                prepared.job.parent_coinbase_rules(),
                ParentCoinbaseRules::LegacyAndNu7AndNu8
            );
        }
    }
}

#[test]
fn nu8_implicit_lockboxes_are_not_invented_as_transparent_funding_outputs() {
    let reserve = 3_000_000_000;
    let height = Height(NU8_HEIGHT + 1);
    let (template, address) = fixture(height.0, reserve, &[], 6);
    let subsidy = block_subsidy_with_parent_nsm_value_balance(
        height,
        &Network::Mainnet,
        Amount::try_from(reserve).unwrap(),
    )
    .unwrap();
    let allocations = funding_stream_values(height, &Network::Mainnet, subsidy).unwrap();
    let lockboxes = allocations
        .keys()
        .filter_map(|receiver| lockbox_id(*receiver))
        .collect::<HashSet<_>>();
    assert_eq!(lockboxes, HashSet::from([0, 1]));
    prepare(
        template.clone(),
        &address,
        ParentCoinbaseRules::LegacyAndNu7AndNu8,
    )
    .unwrap();
    let mut wrong_recipient = template;
    let mut coinbase = decode_template_coinbase(&wrong_recipient.coinbase_txn).unwrap();
    let mut outputs = coinbase.outputs();
    outputs.push(Output::new(Amount::zero(), Script::new(&[0x51])));
    coinbase = Transaction::test_v6(
        NetworkUpgrade::Nu8,
        coinbase.inputs(),
        outputs,
        LockTime::unlocked(),
        height,
    );
    wrong_recipient.coinbase_txn = tx_template(coinbase, 0);
    assert!(prepare(
        wrong_recipient,
        &address,
        ParentCoinbaseRules::LegacyAndNu7AndNu8
    )
    .is_err());
}

#[test]
fn normal_v7_coinbase_is_rejected_from_the_private_merged_carrier() {
    let coinbase =
        Transaction::smallest_v7_coinbase(&Network::Mainnet, Height(NU8_HEIGHT)).unwrap();
    let template = tx_template(coinbase, 0);
    assert!(matches!(
        decode_template_coinbase(&template),
        Err(MinerError::InvalidParentTemplate(reason)) if reason.contains("v5/v6 coinbase carrier")
    ));
}

#[test]
fn nu8_selected_v7_transaction_keeps_its_exact_template_bytes_and_roots() {
    let (mut template, address) = fixture(NU8_HEIGHT + 1, 3_000_000_000, &[10_000], 6);
    let transaction = Transaction::test_v7(
        vec![Input::PrevOut {
            outpoint: OutPoint {
                hash: TransactionHash([0x77; 32]),
                index: 0,
            },
            unlock_script: Script::new(&[]),
            sequence: u32::MAX,
        }],
        vec![Output::new(Amount::zero(), Script::new(&[0x51]))],
        Vec::new(),
        Vec::new(),
        LockTime::unlocked(),
        Height(template.height),
    );
    let selected_bytes = transaction.zcash_serialize_to_vec().unwrap();
    template.transactions[0] = tx_template(transaction.clone(), 10_000);
    let coinbase = decode_template_coinbase(&template.coinbase_txn).unwrap();
    let transactions = [Arc::new(coinbase), Arc::new(transaction)];
    let merkle: block::merkle::Root = transactions.iter().collect();
    let auth: AuthDataRoot = transactions.iter().collect();
    let history: ChainHistoryMmrRootHash =
        parse_template_hex(&template.default_roots.chain_history_root, "history").unwrap();
    let commitments = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(&history, &auth);
    template.default_roots.merkle_root = merkle.encode_hex::<String>();
    template.default_roots.auth_data_root = auth.encode_hex::<String>();
    template.default_roots.block_commitments_hash = commitments.encode_hex::<String>();
    template.block_commitments_hash = commitments.encode_hex::<String>();
    let prepared = prepare(template, &address, ParentCoinbaseRules::LegacyAndNu7AndNu8).unwrap();
    assert_eq!(prepared.parent_proposal.transactions[1].version(), 7);
    assert_eq!(
        prepared.parent_proposal.transactions[1]
            .zcash_serialize_to_vec()
            .unwrap(),
        selected_bytes
    );
    let parsed: Block = prepared
        .proposal_bytes
        .as_slice()
        .zcash_deserialize_into()
        .unwrap();
    assert_eq!(
        parsed.zcash_serialize_to_vec().unwrap(),
        prepared.proposal_bytes
    );
}

#[test]
fn native_v8_codec_preserves_frozen_nu7_coinbase_bytes_and_both_digests() {
    for encoded in [
        include_str!("../../../wcash-zec-parent/test-vectors/nu7-v5-coinbase.hex"),
        include_str!("../../../wcash-zec-parent/test-vectors/nu7-v6-coinbase.hex"),
    ] {
        let bytes = hex::decode(encoded.trim()).unwrap();
        let old = wcash_zec_parent::canonical_nu7_coinbase(&bytes).unwrap();
        let current: Transaction = bytes.as_slice().zcash_deserialize_into().unwrap();
        assert_eq!(current.zcash_serialize_to_vec().unwrap(), bytes);
        assert_eq!(current.hash().0, old.hash().0);
        assert_eq!(
            current.auth_digest().unwrap().0,
            old.auth_digest().unwrap().0
        );
    }
}
