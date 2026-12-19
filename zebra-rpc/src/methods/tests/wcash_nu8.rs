//! Actual private NU8 RPC requests through the real semantic/transaction verifiers.
//!
//! Only predecessor state is a fixture. No solved header, production state or
//! relaxed transaction verifier is used; proposal mode intentionally skips PoW.

use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use tower::{service_fn, ServiceExt};
use zcash_address::{ToAddress, ZcashAddress};
use zcash_protocol::consensus::NetworkType;
use zebra_chain::{
    amount::{Amount, NonNegative},
    block::{self, Height},
    chain_sync_status::MockSyncStatus,
    chain_tip::mock::MockChainTip,
    parameters::{
        subsidy::{block_subsidy_with_parent_pools, miner_fees_are_valid, subsidy_is_valid},
        Network, NetworkUpgrade,
    },
    serialization::{DateTime32, ZcashDeserializeInto, ZcashSerialize},
    transaction::{LockTime, Transaction},
    value_balance::ValueBalance,
    work::difficulty::{CompactDifficulty, ExpandedDifficulty, U256},
};
use zebra_consensus::{router, BoxError};
use zebra_network::address_book_peers::MockAddressBookPeers;
use zebra_node_services::mempool;
use zebra_state::{GetBlockTemplateChainInfo, ReadRequest, ReadResponse};
use zebra_test::mock_service::MockService;

use crate::{
    config::mining,
    methods::{
        hex_data::HexData,
        tests::utils::fake_history_tree,
        types::{
            get_block_template::{
                proposal::proposal_block_from_template, BlockProposalResponse,
                BlockTemplateResponse, GetBlockTemplateParameters, GetBlockTemplateRequestMode,
                GetBlockTemplateResponse, WcashAuxRequest,
            },
            long_poll::LongPollInput,
        },
        RpcImpl, RpcServer,
    },
};

#[derive(Clone, Default)]
struct Checks {
    proposals: Arc<AtomicUsize>,
    contextual: Arc<AtomicUsize>,
}

async fn fixture(precomputed: bool) -> (impl RpcServer + Clone, Checks, GetBlockTemplateChainInfo) {
    let network = Network::Mainnet;
    let height = NetworkUpgrade::Nu8.activation_height(&network).unwrap();
    let mut pools = ValueBalance::<NonNegative>::zero();
    pools.set_nsm_amount(2_000_000_000_000u64.try_into().unwrap());
    let now = DateTime32::now();
    let chain_info = GetBlockTemplateChainInfo {
        tip_height: height.previous().unwrap(),
        tip_hash: block::Hash([0xab; 32]),
        expected_difficulty: CompactDifficulty::from(ExpandedDifficulty::from(U256::one())),
        cur_time: now,
        min_time: now,
        max_time: DateTime32::from(now.timestamp() + 600),
        chain_history_root: fake_history_tree(&network).hash(),
        chain_value_pools: pools,
    };
    let checks = Checks::default();
    let state_checks = checks.clone();
    let parent = chain_info.clone();
    let state = service_fn(move |request| {
        let parent = parent.clone();
        let checks = state_checks.clone();
        async move {
            Ok::<_, BoxError>(match request {
                zebra_state::Request::Tip => {
                    zebra_state::Response::Tip(Some((parent.tip_height, parent.tip_hash)))
                }
                // The synthetic predecessor is not an archived checkpoint. The
                // production router still initializes its unchanged checkpoint verifier.
                zebra_state::Request::BestChainBlockHash(_) => {
                    zebra_state::Response::BlockHash(None)
                }
                zebra_state::Request::KnownBlock(_) => zebra_state::Response::KnownBlock(None),
                zebra_state::Request::CheckBlockProposalValidity(prepared) => {
                    assert_eq!(prepared.block.header.previous_block_hash, parent.tip_hash);
                    assert_eq!(prepared.height, parent.tip_height.next().unwrap());
                    let subsidy = block_subsidy_with_parent_pools(
                        prepared.height,
                        &Network::Mainnet,
                        parent.chain_value_pools,
                    )?;
                    let deposits = subsidy_is_valid(&prepared.block, &Network::Mainnet, subsidy)?;
                    miner_fees_are_valid(
                        &prepared.block.transactions[0],
                        prepared.height,
                        Amount::zero(),
                        subsidy,
                        deposits,
                        &Network::Mainnet,
                    )?;
                    let contextual =
                        zebra_state::ContextuallyVerifiedBlock::with_block_and_spent_utxos(
                            prepared,
                            HashMap::new(),
                            deposits,
                            &Network::Mainnet,
                            parent.chain_value_pools,
                        )?;
                    checks.contextual.fetch_add(1, Ordering::SeqCst);
                    zebra_state::Response::ValidBlockProposal(Box::new(contextual))
                }
                other => {
                    panic!("private template must not commit or access unknown state: {other:?}")
                }
            })
        }
    });
    // Use the existing public test entrypoint to the unchanged production router,
    // including its real SemanticBlockVerifier and BlockTxVerifier. Test-only
    // checkpoint routing starts full semantic verification before this NU8 fixture;
    // no transaction, proposal, or contextual check is disabled.
    let (router, _mempool_verifier, _background, max_checkpoint) = router::init_test(
        zebra_consensus::Config {
            checkpoint_sync: false,
            ..Default::default()
        },
        &network,
        state,
    )
    .await;
    assert!(
        max_checkpoint < height,
        "the proposal must use full semantic verification"
    );
    let proposal_checks = checks.proposals.clone();
    let verifier = service_fn(move |request| {
        assert!(
            matches!(request, zebra_consensus::Request::CheckProposal(_)),
            "the test must never commit an unsolved proposal"
        );
        proposal_checks.fetch_add(1, Ordering::SeqCst);
        router.clone().oneshot(request)
    });
    let parent = chain_info.clone();
    let read_state = service_fn(move |request| {
        let parent = parent.clone();
        async move {
            Ok::<_, BoxError>(match request {
                ReadRequest::ChainInfo => ReadResponse::ChainInfo(parent),
                ReadRequest::Tip => ReadResponse::Tip(Some((parent.tip_height, parent.tip_hash))),
                other => panic!("unexpected template read: {other:?}"),
            })
        }
    });
    let tip_hash = chain_info.tip_hash;
    let mempool = service_fn(move |request| async move {
        assert!(matches!(request, mempool::Request::FullTransactions));
        Ok::<_, BoxError>(mempool::Response::FullTransactions {
            transactions: vec![],
            transaction_dependencies: Default::default(),
            last_seen_tip_hash: tip_hash,
        })
    });
    let (tip, sender) = MockChainTip::new();
    sender.send_best_tip_height(chain_info.tip_height);
    sender.send_best_tip_hash(chain_info.tip_hash);
    sender.send_best_tip_block_time(chrono::Utc::now());
    let mut sync = MockSyncStatus::default();
    sync.set_is_close_to_tip(true);
    let (_tx, rx) = tokio::sync::watch::channel(None);
    let (rpc, _) = RpcImpl::new(
        network.clone(),
        mining::Config {
            miner_address: Some(ZcashAddress::from_transparent_p2pkh(
                NetworkType::Main,
                [0x7e; 20],
            )),
            ..Default::default()
        },
        false,
        "0.0.1",
        "private NU8 fixture",
        mempool,
        MockService::build().for_unit_tests(),
        read_state,
        verifier,
        sync,
        tip,
        MockAddressBookPeers::default(),
        rx,
        None,
    );
    if precomputed {
        let template = BlockTemplateResponse::new_internal(
            &network,
            &rpc.gbt.coinbase_cache(),
            rpc.gbt.miner_params().unwrap(),
            &chain_info,
            LongPollInput::new(
                chain_info.tip_height,
                chain_info.tip_hash,
                chain_info.max_time,
                std::iter::empty(),
            )
            .generate_id(),
            vec![],
            None,
        )
        .unwrap();
        rpc.gbt.template_cache().unwrap().publish(template);
    }
    (rpc, checks, chain_info)
}

async fn template(rpc: &impl RpcServer, child: Option<u8>) -> BlockTemplateResponse {
    let response = rpc
        .get_block_template(Some(GetBlockTemplateParameters {
            wcash_aux: child.map(|child| WcashAuxRequest::new(block::Hash([child; 32]), 7)),
            ..Default::default()
        }))
        .await
        .unwrap();
    let GetBlockTemplateResponse::TemplateMode(template) = response else {
        panic!("template mode must return a template")
    };
    *template
}

#[tokio::test]
async fn alternating_nu8_private_and_ordinary_rpc_templates_keep_both_caches_isolated() {
    let _init_guard = zebra_test::init();
    tokio::time::timeout(Duration::from_secs(30), async {
        for precomputed in [false, true] {
            for private_first in [false, true] {
                let (rpc, checks, _) = fixture(precomputed).await;
                if private_first {
                    assert_eq!(
                        template(&rpc, Some(0x42)).await.coinbase_txn.data.as_ref()[..4],
                        0x8000_0006u32.to_le_bytes()
                    );
                }
                let ordinary = template(&rpc, None).await;
                let ordinary_tx: Transaction = ordinary
                    .coinbase_txn
                    .data
                    .as_ref()
                    .zcash_deserialize_into()
                    .unwrap();
                assert_eq!(ordinary_tx.version(), 7);
                let first = template(&rpc, Some(0x42)).await;
                let second = template(&rpc, Some(0x43)).await;
                assert_eq!(first.coinbase_txn.hash, second.coinbase_txn.hash);
                assert_ne!(
                    first.coinbase_txn.auth_digest,
                    second.coinbase_txn.auth_digest
                );
                for private in [&first, &second] {
                    let transaction: Transaction = private
                        .coinbase_txn
                        .data
                        .as_ref()
                        .zcash_deserialize_into()
                        .unwrap();
                    assert_eq!(transaction.version(), 6);
                    assert_eq!(transaction.network_upgrade(), Some(NetworkUpgrade::Nu8));
                    let unchanged = template(&rpc, None).await;
                    assert_eq!(
                        unchanged.coinbase_txn.data.as_ref(),
                        ordinary.coinbase_txn.data.as_ref()
                    );
                    assert_eq!(
                        unchanged.default_roots.auth_data_root,
                        ordinary.default_roots.auth_data_root
                    );
                }
                assert_eq!(
                    template(&rpc, Some(0x42)).await.coinbase_txn.data.as_ref(),
                    first.coinbase_txn.data.as_ref()
                );
                assert_eq!(checks.proposals.load(Ordering::SeqCst), 0);
            }
        }
    })
    .await
    .expect("alternating template requests must remain bounded");
}

#[tokio::test]
async fn private_nu8_rpc_template_passes_real_semantic_proposal_and_rejects_invalid_expiry() {
    let _init_guard = zebra_test::init();
    tokio::time::timeout(Duration::from_secs(30), async {
        let (rpc, checks, chain_info) = fixture(false).await;
        let template = template(&rpc, Some(0x42)).await;
        let proposal = proposal_block_from_template(&template, None, &Network::Mainnet).unwrap();
        let response = rpc
            .get_block_template(Some(GetBlockTemplateParameters {
                mode: GetBlockTemplateRequestMode::Proposal,
                data: Some(HexData(proposal.zcash_serialize_to_vec().unwrap())),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert_eq!(
            response,
            GetBlockTemplateResponse::ProposalMode(BlockProposalResponse::Valid)
        );
        assert_eq!(checks.proposals.load(Ordering::SeqCst), 1);
        assert_eq!(checks.contextual.load(Ordering::SeqCst), 1);

        // A well-formed, correctly committed body must still use the real
        // transaction verifier: moving only expiry past the coinbase height fails.
        let coinbase = proposal.transactions[0].clone();
        let mut invalid = proposal;
        invalid.transactions[0] = Arc::new(Transaction::test_v6(
            NetworkUpgrade::Nu8,
            coinbase.inputs(),
            coinbase.outputs(),
            LockTime::unlocked(),
            Height(template.height + 1),
        ));
        let header = Arc::make_mut(&mut invalid.header);
        header.merkle_root = invalid.transactions.iter().map(|tx| tx.hash()).collect();
        let auth_root: block::merkle::AuthDataRoot = invalid.transactions.iter().collect();
        let commitment_bytes: [u8; 32] =
            block::ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
                &chain_info.chain_history_root.unwrap(),
                &auth_root,
            )
            .into();
        header.commitment_bytes = commitment_bytes.into();
        let rejected = rpc
            .get_block_template(Some(GetBlockTemplateParameters {
                mode: GetBlockTemplateRequestMode::Proposal,
                data: Some(HexData(invalid.zcash_serialize_to_vec().unwrap())),
                ..Default::default()
            }))
            .await
            .unwrap();
        assert!(matches!(
            rejected,
            GetBlockTemplateResponse::ProposalMode(BlockProposalResponse::Rejected(_))
        ));
        let GetBlockTemplateResponse::ProposalMode(BlockProposalResponse::Rejected(reason)) =
            rejected
        else {
            unreachable!("invalid expiry must be rejected")
        };
        assert!(
            reason.contains("coinbaseexpiryblockheight"),
            "wrong rejection: {reason}"
        );
        assert_eq!(checks.proposals.load(Ordering::SeqCst), 2);
        assert_eq!(checks.contextual.load(Ordering::SeqCst), 1);
    })
    .await
    .expect("real private proposal verification must remain bounded");
}
