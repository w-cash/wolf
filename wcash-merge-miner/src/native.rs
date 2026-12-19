//! Native Zcash template preparation, proposal validation, and dual submission.
//!
//! This backend talks only to operator-controlled Zebra nodes. It does not
//! proxy or reinterpret jobs from a third-party pool. Every job is assembled
//! from a genuine Zcash `getblocktemplate`, checked locally, and submitted in
//! proposal mode to every configured validation node before miners can see it.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use hex::FromHex;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use wcash_zcash_aux::{
    parent_payout_address_commitment, sha256d_merkle_root, validate_miner_data_commitment,
    ParentBlockHash, ParentCoinbaseRules, Target, MAX_COINBASE_BYTES,
};
use wcash_zec_parent_nu8::address::unified::Receiver;
use wcash_zec_parent_nu8::chain::transparent;
use wcash_zec_parent_nu8::chain::{
    block::{
        self,
        merkle::{AuthDataRoot, AUTH_DIGEST_PLACEHOLDER},
        Block, ChainHistoryBlockTxAuthCommitmentHash, ChainHistoryMmrRootHash, Header, Height,
    },
    parameters::{
        subsidy::{
            block_subsidy, block_subsidy_with_parent_nsm_value_balance, miner_subsidy,
            nsm_fee_contribution,
        },
        testnet::{ConfiguredActivationHeights, RegtestParameters},
        Network, NetworkUpgrade,
    },
    serialization::{BytesInDisplayOrder, DateTime32, ZcashDeserializeInto, ZcashSerialize},
    transaction::{AuthDigest, Hash as TransactionHash, Transaction},
    work::{
        difficulty::{CompactDifficulty, ExpandedDifficulty},
        equihash::Solution,
    },
};
use wcash_zec_parent_nu8::{NetworkType, ZcashAddress};

use crate::{
    diagnostics::{ZecRecipientRole, ZecRecipientTiming, ZecWinnerAttempt},
    rpc::{RpcEndpoint, ZebraRpcClient, DEFAULT_RPC_TIMEOUT},
    MinerError, NativePreparationTiming, PreparationPhase, PreparedJob, SolvedAuxPow,
    EQUIHASH_SOLUTION_BYTES, NATIVE_COINBASE_MATURITY_CONFIRMATIONS,
    NATIVE_JOB_MAX_AGE_MILLISECONDS,
};

const HEADER_INPUT_BYTES: usize = 108;
const PARENT_BLOCK_LIMIT: usize = 2_000_000;
const MAX_OBSERVER_RELAY_BLOCKS: u32 = 32;
const MAX_OBSERVER_RELAY_BYTES: usize = 8 * 1024 * 1024;
const OBSERVER_RELAY_TIMEOUT: Duration = Duration::from_secs(10);
const OBSERVED_PARENT_REDELIVERY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_OBSERVED_PARENT_REDELIVERY_COOLDOWNS: usize = 128;
const SAME_HEIGHT_OBSERVER_RELAY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_SAME_HEIGHT_OBSERVER_RELAYS: usize = 128;

struct ObserverRelayBudget {
    deadline: Instant,
    remaining_bytes: usize,
    remaining_blocks: u32,
}

struct ObserverRelayBlock {
    height: u32,
    hash: block::Hash,
    bytes: Vec<u8>,
}

impl ObserverRelayBudget {
    fn new() -> Self {
        Self {
            deadline: Instant::now() + OBSERVER_RELAY_TIMEOUT,
            remaining_bytes: MAX_OBSERVER_RELAY_BYTES,
            remaining_blocks: MAX_OBSERVER_RELAY_BLOCKS,
        }
    }

    fn check_deadline(&self) -> Result<(), MinerError> {
        if Instant::now() >= self.deadline {
            return Err(MinerError::StaleNativeJob(
                "observer relay attempt deadline elapsed".to_string(),
            ));
        }
        Ok(())
    }

    fn decode_block(
        &mut self,
        raw_hex: &str,
        expected_hash: &str,
        height: u32,
        predecessor: Option<block::Hash>,
    ) -> Result<ObserverRelayBlock, MinerError> {
        self.check_deadline()?;
        if self.remaining_blocks == 0 {
            return Err(MinerError::StaleNativeJob(
                "observer relay block budget exhausted".to_string(),
            ));
        }
        // Check both limits before allocating the decoded block. The transport
        // separately bounds every raw JSON response, including its hex string.
        if raw_hex.len() > self.remaining_bytes.saturating_mul(2) {
            return Err(MinerError::StaleNativeJob(
                "observer relay byte budget exhausted".to_string(),
            ));
        }
        let bytes = decode_template_bytes(
            raw_hex,
            "observer canonical parent block",
            PARENT_BLOCK_LIMIT.min(self.remaining_bytes),
        )?;
        let block: Block = bytes.as_slice().zcash_deserialize_into().map_err(|error| {
            MinerError::RpcProtocol(format!(
                "observer returned an invalid canonical parent block: {error}"
            ))
        })?;
        let hash: block::Hash = parse_template_hex(expected_hash, "observer canonical block hash")?;
        if block.zcash_serialize_to_vec()? != bytes
            || block.hash() != hash
            || block.coinbase_height() != Some(Height(height))
            || predecessor.is_some_and(|previous| block.header.previous_block_hash != previous)
        {
            return Err(MinerError::RpcProtocol(
                "observer canonical block bytes do not match their hash, height and predecessor"
                    .to_string(),
            ));
        }
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(bytes.len())
            .expect("the decoded block was bounded by the remaining relay bytes");
        self.remaining_blocks -= 1;
        self.check_deadline()?;
        Ok(ObserverRelayBlock {
            height,
            hash,
            bytes,
        })
    }
}

#[cfg(test)]
#[path = "native/catchup_tests.rs"]
mod catchup_tests;
#[cfg(test)]
#[path = "native/nu7_tests.rs"]
mod nu7_tests;
#[cfg(test)]
#[path = "native/nu8_tests.rs"]
mod nu8_tests;
#[cfg(test)]
#[path = "native/observability_tests.rs"]
mod observability_tests;

/// Strict local projection of the parent fields used to build an exact job.
///
/// Keeping this wire DTO local prevents the standalone pool from sharing Rust
/// implementation types with the node. Unknown standard GBT extension fields
/// remain forward-compatible, while every security-relevant field is required
/// and independently decoded below.
#[derive(Clone, Debug, serde::Deserialize)]
struct BlockTemplateResponse {
    version: u32,
    #[serde(rename = "previousblockhash")]
    previous_block_hash: String,
    #[serde(rename = "blockcommitmentshash")]
    block_commitments_hash: String,
    #[serde(rename = "defaultroots")]
    default_roots: TemplateRoots,
    transactions: Vec<TransactionTemplate>,
    #[serde(rename = "coinbasetxn")]
    coinbase_txn: TransactionTemplate,
    target: String,
    #[serde(rename = "curtime")]
    cur_time: u32,
    bits: String,
    height: u32,
    #[serde(rename = "longpollid", default)]
    long_poll_id: Option<String>,
    #[serde(rename = "wcashparentpayoutcommitment")]
    parent_payout_commitment: Option<String>,
    #[serde(rename = "wcashparentcontext")]
    parent_context: Option<ParentMiningContext>,
}

#[derive(Clone, Debug, serde::Deserialize)]
struct TemplateRoots {
    #[serde(rename = "merkleroot")]
    merkle_root: String,
    #[serde(rename = "chainhistoryroot")]
    chain_history_root: String,
    #[serde(rename = "authdataroot")]
    auth_data_root: String,
    #[serde(rename = "blockcommitmentshash")]
    block_commitments_hash: String,
}

#[derive(Clone, Debug, serde::Deserialize)]
struct TransactionTemplate {
    data: String,
    hash: String,
    #[serde(rename = "authdigest")]
    auth_digest: String,
    fee: i64,
}

/// Exact parent-state context retained by the same snapshot that built the template.
#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ParentMiningContext {
    version: u32,
    #[serde(rename = "previousblockhash")]
    previous_block_hash: String,
    height: u32,
    #[serde(rename = "parentnsmvaluebalance")]
    parent_nsm_value_balance: u64,
}

/// Minimal standard `getblockheader(hash, true)` response used to bind
/// confirmation depth to the exact parent winner rather than sampling a
/// potentially different block at the same height.
#[derive(Debug, serde::Deserialize)]
struct ParentBlockHeaderStatus {
    hash: String,
    confirmations: i64,
    height: u32,
}

/// Exact committed membership supplied by the pinned native Zcash nodes.
/// An unknown/pending hash is deliberately distinct from a valid side chain.
#[derive(Debug, serde::Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum ParentBlockStatus {
    BestChain {
        hash: String,
        height: u32,
        confirmations: u32,
    },
    SideChain {
        hash: String,
        height: u32,
    },
    Unknown {},
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ParentCommittedMembership {
    BestChain,
    SideChain,
    Unknown,
}

/// Standard Zcash parent-network profiles supported by native merged mining.
///
/// Restricting this selection prevents a custom Testnet schedule from being used to calculate a
/// weaker miner-subsidy floor than the parent nodes actually enforce.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeZcashNetwork {
    /// Zcash Mainnet.
    Mainnet,
    /// The public Zcash Testnet.
    Testnet,
    /// The repository's local Zcash Regtest profile, with NU6.3 active from height 1.
    Regtest,
}

impl NativeZcashNetwork {
    fn consensus_parameters(self) -> Network {
        match self {
            Self::Mainnet => Network::Mainnet,
            Self::Testnet => Network::new_default_testnet(),
            Self::Regtest => Network::new_regtest(RegtestParameters {
                activation_heights: ConfiguredActivationHeights {
                    nu6_3: Some(1),
                    ..Default::default()
                },
                ..Default::default()
            }),
        }
    }
}

impl fmt::Display for NativeZcashNetwork {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Mainnet => "mainnet",
            Self::Testnet => "testnet",
            Self::Regtest => "regtest",
        })
    }
}

/// Configuration for the independent native-Zcash work source.
#[derive(Clone)]
pub struct NativeZcashConfig {
    /// Node that creates commitment-aware Zcash block templates.
    template_node: RpcEndpoint,
    /// Independent nodes that must all accept the exact proposal.
    proposal_validators: Vec<RpcEndpoint>,
    /// Standard Zebra nodes used to broadcast solved blocks to an independent
    /// public peer set and gate new work on exact best-tip convergence. They
    /// never supply templates or proposal-validation votes.
    broadcast_nodes: Vec<RpcEndpoint>,
    /// Read-only standard Zebra nodes that follow public peers but never
    /// receive locally solved blocks. They fence work and accounting against
    /// a locally self-confirming private fork.
    observer_nodes: Vec<RpcEndpoint>,
    /// Exact standard Zcash network whose subsidy schedule is enforced locally.
    expected_parent_network: NativeZcashNetwork,
    /// Expected parent genesis hash in conventional RPC display order.
    expected_genesis_hash: String,
    /// Domain-separated commitment to the expected parent payout address.
    expected_parent_payout_commitment: [u8; 32],
    /// Parsed expected parent payout address, omitted from diagnostics.
    expected_parent_payout_address: ZcashAddress,
    /// Deadline applied independently to each RPC request.
    rpc_timeout: Duration,
    /// Testnet-only liveness policy that permits an independent validator to
    /// trail the template node while retaining strict local and template-node
    /// proposal validation.
    allow_lagging_proposal_validators: bool,
}

impl fmt::Debug for NativeZcashConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NativeZcashConfig")
            .field("template_node", &self.template_node)
            .field("proposal_validators", &self.proposal_validators)
            .field("broadcast_nodes", &self.broadcast_nodes)
            .field("observer_nodes", &self.observer_nodes)
            .field("expected_parent_network", &self.expected_parent_network)
            .field("expected_genesis_hash", &self.expected_genesis_hash)
            .field("expected_parent_payout_commitment", &"[REDACTED]")
            .field("expected_parent_payout_address", &"[REDACTED]")
            .field("rpc_timeout", &self.rpc_timeout)
            .field(
                "allow_lagging_proposal_validators",
                &self.allow_lagging_proposal_validators,
            )
            .finish()
    }
}

impl NativeZcashConfig {
    pub(crate) fn recovery_observation_provider(
        &self,
    ) -> Result<(NativeZcashProvider, [u8; 32]), MinerError> {
        let mut config = self.clone();
        // Only the independent metadata lane uses this shorter deadline.
        config.rpc_timeout = Duration::from_secs(1);
        let genesis = config
            .expected_parent_network
            .consensus_parameters()
            .genesis_hash()
            .0;
        Ok((NativeZcashProvider::connect(config)?, genesis))
    }

    /// Creates a configuration that fails closed without a proposal validator.
    pub fn new(
        template_node: RpcEndpoint,
        proposal_validators: Vec<RpcEndpoint>,
        expected_parent_network: NativeZcashNetwork,
        expected_genesis_hash: String,
        expected_parent_payout_address: zcash_address::ZcashAddress,
    ) -> Result<Self, MinerError> {
        Self::from_encoded_payout(
            template_node,
            proposal_validators,
            expected_parent_network,
            expected_genesis_hash,
            expected_parent_payout_address,
        )
    }

    fn from_encoded_payout(
        template_node: RpcEndpoint,
        proposal_validators: Vec<RpcEndpoint>,
        expected_parent_network: NativeZcashNetwork,
        expected_genesis_hash: String,
        expected_parent_payout_address: impl ToString,
    ) -> Result<Self, MinerError> {
        let encoded_payout = expected_parent_payout_address.to_string();
        let expected_parent_payout_address: ZcashAddress =
            encoded_payout.parse().map_err(|_| {
                MinerError::RpcConfiguration(
                    "invalid standard Zcash parent payout address".to_string(),
                )
            })?;
        let expected_parent_payout_commitment = parent_payout_address_commitment(&encoded_payout);
        let config = Self {
            template_node,
            proposal_validators,
            broadcast_nodes: Vec::new(),
            observer_nodes: Vec::new(),
            expected_parent_network,
            expected_genesis_hash,
            expected_parent_payout_commitment,
            expected_parent_payout_address,
            rpc_timeout: DEFAULT_RPC_TIMEOUT,
            allow_lagging_proposal_validators: false,
        };
        config.validate()?;
        Ok(config)
    }

    /// Adds standard `submitblock` broadcast endpoints. These endpoints are
    /// deliberately excluded from template construction and proposal quorum,
    /// but must converge before the next generation can be admitted.
    pub fn with_broadcast_nodes(
        mut self,
        broadcast_nodes: Vec<RpcEndpoint>,
    ) -> Result<Self, MinerError> {
        self.broadcast_nodes = broadcast_nodes;
        self.validate()?;
        Ok(self)
    }

    /// Adds read-only public-chain observers. Observers participate in exact
    /// tip and confirmation fences, but solved bytes are never submitted to
    /// them, preserving an uncontaminated view of the public peer network.
    pub fn with_observer_nodes(
        mut self,
        observer_nodes: Vec<RpcEndpoint>,
    ) -> Result<Self, MinerError> {
        self.observer_nodes = observer_nodes;
        self.validate()?;
        Ok(self)
    }

    /// Allows Testnet work to remain live while an independent proposal
    /// validator is still converging on the template node's chain.
    ///
    /// The template node must still be on the exact job tip and must accept the
    /// exact proposal. A validator on the same tip must also accept it. A
    /// lower validator or an equal-height competing Testnet tip is skipped
    /// until it converges, while a validator ahead of the template still
    /// invalidates the job immediately.
    pub fn allow_lagging_proposal_validators_on_testnet(mut self) -> Result<Self, MinerError> {
        if self.expected_parent_network != NativeZcashNetwork::Testnet {
            return Err(MinerError::RpcConfiguration(
                "lagging proposal validators may be tolerated only on Zcash Testnet".to_string(),
            ));
        }
        self.allow_lagging_proposal_validators = true;
        self.validate()?;
        Ok(self)
    }

    fn validate(&self) -> Result<(), MinerError> {
        if !self.template_node.is_loopback() {
            return Err(MinerError::RpcConfiguration(
                "the Zcash template node must be loopback: it chooses the parent coinbase recipient"
                    .to_string(),
            ));
        }
        if self.proposal_validators.is_empty() {
            return Err(MinerError::RpcConfiguration(
                "at least one proposal-validation node is required".to_string(),
            ));
        }
        if self.allow_lagging_proposal_validators
            && self.expected_parent_network != NativeZcashNetwork::Testnet
        {
            return Err(MinerError::RpcConfiguration(
                "lagging proposal validators may be tolerated only on Zcash Testnet".to_string(),
            ));
        }
        let mut endpoints = HashSet::with_capacity(
            self.proposal_validators.len()
                + self.broadcast_nodes.len()
                + self.observer_nodes.len()
                + 1,
        );
        endpoints.insert(self.template_node.label().to_string());
        for validator in &self.proposal_validators {
            if !endpoints.insert(validator.label().to_string()) {
                return Err(MinerError::RpcConfiguration(format!(
                    "template and proposal-validation endpoints must be unique; duplicate {}",
                    validator.label()
                )));
            }
        }
        for broadcaster in &self.broadcast_nodes {
            if !endpoints.insert(broadcaster.label().to_string()) {
                return Err(MinerError::RpcConfiguration(format!(
                    "template, proposal-validation, and broadcast endpoints must be unique; duplicate {}",
                    broadcaster.label()
                )));
            }
        }
        for observer in &self.observer_nodes {
            if !endpoints.insert(observer.label().to_string()) {
                return Err(MinerError::RpcConfiguration(format!(
                    "template, proposal-validation, broadcast, and observer endpoints must be unique; duplicate {}",
                    observer.label()
                )));
            }
        }
        validate_display_hash(&self.expected_genesis_hash, "expected Zcash genesis hash")?;
        let expected_parent_network = self.expected_parent_network.consensus_parameters();
        let network_genesis = expected_parent_network.genesis_hash().to_string();
        if !self
            .expected_genesis_hash
            .eq_ignore_ascii_case(&network_genesis)
        {
            return Err(MinerError::RpcConfiguration(format!(
                "the expected Zcash genesis hash does not match the configured {} network",
                self.expected_parent_network
            )));
        }
        let expected_address_network = NetworkType::from(expected_parent_network.kind());
        self.expected_parent_payout_address
            .clone()
            .convert_if_network::<wcash_zec_parent_nu8::chain::primitives::Address>(
                expected_address_network,
            )
            .map_err(|_| {
                MinerError::RpcConfiguration(format!(
                    "the configured Zcash payout address does not belong to the {} network",
                    self.expected_parent_network
                ))
            })?;
        Ok(())
    }

    /// Returns the operator-pinned parent genesis hash.
    pub(crate) fn expected_genesis_hash(&self) -> &str {
        &self.expected_genesis_hash
    }

    /// Returns the domain-separated commitment to the configured parent
    /// block-reward recipient.
    pub const fn expected_parent_payout_commitment(&self) -> [u8; 32] {
        self.expected_parent_payout_commitment
    }
}

/// Native pool backend backed by a template node and an explicit validation quorum.
#[derive(Clone, Debug)]
pub struct NativeZcashProvider {
    template_node: ZebraRpcClient,
    proposal_validators: Vec<ZebraRpcClient>,
    broadcast_nodes: Vec<ZebraRpcClient>,
    observer_nodes: Vec<ZebraRpcClient>,
    parent_network: NativeZcashNetwork,
    expected_parent_network: Network,
    expected_parent_payout_commitment: [u8; 32],
    expected_parent_payout_address: ZcashAddress,
    allow_lagging_proposal_validators: bool,
    observed_parent_redelivery: Arc<Mutex<HashMap<[u8; 32], Instant>>>,
    same_height_observer_relays: Arc<Mutex<HashMap<(String, [u8; 32]), Instant>>>,
}

/// Exact chain tip sampled from one or more pinned consensus nodes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct NativeChainTip {
    pub(crate) block_hash_le: [u8; 32],
    pub(crate) height: u32,
}

#[derive(Clone, Copy)]
struct PoolParentReplayPolicy {
    canonical_depth_limit: Option<u32>,
}

#[derive(Debug, serde::Deserialize)]
struct BlockchainInfoTip {
    blocks: u32,
    #[serde(rename = "bestblockhash")]
    best_block_hash: String,
}

impl NativeZcashProvider {
    pub(crate) fn uses_lagging_validator_policy(&self) -> bool {
        self.allow_lagging_proposal_validators
    }

    /// Connects the configured native parent-node set.
    pub fn new(config: NativeZcashConfig) -> Result<Self, MinerError> {
        let expected_genesis_hash = config.expected_genesis_hash.clone();
        let provider = Self::connect(config)?;
        provider.require_network_identity(&expected_genesis_hash)?;
        Ok(provider)
    }

    /// Builds RPC clients without issuing network requests. This is used by
    /// durable outbox recovery so one chain can be replayed even when the
    /// other chain is temporarily unavailable.
    pub(crate) fn connect(config: NativeZcashConfig) -> Result<Self, MinerError> {
        config.validate()?;
        let parent_network = config.expected_parent_network;
        let expected_parent_network = config.expected_parent_network.consensus_parameters();
        let expected_parent_payout_commitment = config.expected_parent_payout_commitment;
        let expected_parent_payout_address = config.expected_parent_payout_address;
        let allow_lagging_proposal_validators = config.allow_lagging_proposal_validators;
        let template_node = ZebraRpcClient::new(config.template_node, config.rpc_timeout)?;
        let proposal_validators = config
            .proposal_validators
            .into_iter()
            .map(|endpoint| ZebraRpcClient::new(endpoint, config.rpc_timeout))
            .collect::<Result<Vec<_>, _>>()?;
        let broadcast_nodes = config
            .broadcast_nodes
            .into_iter()
            .map(|endpoint| ZebraRpcClient::new(endpoint, config.rpc_timeout))
            .collect::<Result<Vec<_>, _>>()?;
        let observer_nodes = config
            .observer_nodes
            .into_iter()
            .map(|endpoint| ZebraRpcClient::new(endpoint, config.rpc_timeout))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            template_node,
            proposal_validators,
            broadcast_nodes,
            observer_nodes,
            parent_network,
            expected_parent_network,
            expected_parent_payout_commitment,
            expected_parent_payout_address,
            allow_lagging_proposal_validators,
            observed_parent_redelivery: Arc::default(),
            same_height_observer_relays: Arc::default(),
        })
    }

    /// Paces background re-admission only; initial winner submission never waits
    /// for this optional in-memory schedule. Durable bytes and lifecycle, rather
    /// than this cooldown, recreate the obligation after a process restart.
    pub(crate) fn claim_observed_parent_redelivery(&self, hash_le: [u8; 32], now: Instant) -> bool {
        let Ok(mut recent) = self.observed_parent_redelivery.try_lock() else {
            return false;
        };
        recent.retain(|_, last| {
            now.saturating_duration_since(*last) < OBSERVED_PARENT_REDELIVERY_INTERVAL
        });
        if recent.contains_key(&hash_le) || recent.len() >= MAX_OBSERVED_PARENT_REDELIVERY_COOLDOWNS
        {
            return false;
        }
        recent.insert(hash_le, now);
        true
    }

    /// Builds and independently proposal-validates one exact parent job.
    pub fn prepare_job(
        &self,
        child_block_hash: [u8; 32],
        child_target: Target,
        auxiliary_nonce: u32,
    ) -> Result<NativePreparedJob, MinerError> {
        self.prepare_job_timed(
            child_block_hash,
            child_target,
            auxiliary_nonce,
            &mut NativePreparationTiming::new(),
        )
    }

    pub(crate) fn prepare_job_timed(
        &self,
        child_block_hash: [u8; 32],
        child_target: Target,
        auxiliary_nonce: u32,
        timing: &mut NativePreparationTiming,
    ) -> Result<NativePreparedJob, MinerError> {
        self.prepare_job_timed_with_parent_rules(
            child_block_hash,
            child_target,
            auxiliary_nonce,
            timing,
            ParentCoinbaseRules::Legacy,
        )
    }

    /// Builds a job under immutable parent rules selected from the Wcash candidate height.
    pub fn prepare_with_parent_rules(
        &self,
        child_block_hash: [u8; 32],
        child_target: Target,
        auxiliary_nonce: u32,
        parent_rules: ParentCoinbaseRules,
    ) -> Result<NativePreparedJob, MinerError> {
        self.prepare_job_timed_with_parent_rules(
            child_block_hash,
            child_target,
            auxiliary_nonce,
            &mut NativePreparationTiming::new(),
            parent_rules,
        )
    }

    pub(crate) fn prepare_job_timed_with_parent_rules(
        &self,
        child_block_hash: [u8; 32],
        child_target: Target,
        auxiliary_nonce: u32,
        timing: &mut NativePreparationTiming,
        parent_rules: ParentCoinbaseRules,
    ) -> Result<NativePreparedJob, MinerError> {
        let child_display = display_hex(child_block_hash);
        timing.enter(PreparationPhase::ZcashTemplate);
        let template: BlockTemplateResponse = self.template_node.call(
            "getblocktemplate",
            json!([{
                "mode": "template",
                "capabilities": ["coinbasetxn", "proposal"],
                "wcashaux": {
                    "blockhash": child_display,
                    "nonce": auxiliary_nonce,
                }
            }]),
        )?;

        timing.set_zcash_height(template.height);
        timing.enter(PreparationPhase::ZcashDecode);
        let actual_parent_payout_commitment: [u8; 32] = parse_template_hex(
            template
                .parent_payout_commitment
                .as_deref()
                .ok_or_else(|| {
                    MinerError::InvalidParentTemplate(
                        "wcashaux template omitted its parent payout commitment".to_string(),
                    )
                })?,
            "wcashparentpayoutcommitment",
        )?;
        if actual_parent_payout_commitment != self.expected_parent_payout_commitment {
            return Err(MinerError::InvalidParentTemplate(
                "parent template payout commitment differs from ZCASH_PAYOUT_ADDRESS".to_string(),
            ));
        }

        let template_prewarm = (template.height, template.long_poll_id.clone());

        let prepared = NativePreparedJob::from_template(
            child_block_hash,
            child_target,
            auxiliary_nonce,
            template,
            &self.expected_parent_payout_address,
            self.parent_network,
            &self.expected_parent_network,
            parent_rules,
        )?;

        // Check the same predecessor before proposal validation. The explicit
        // Testnet liveness policy still validates the exact proposal on the
        // authoritative template node, and skips independent validators that
        // have not converged on that predecessor yet.
        timing.enter(PreparationPhase::CurrentnessFences);
        self.require_tip(&self.template_node, &prepared)?;
        if self.allow_lagging_proposal_validators {
            timing.enter(PreparationPhase::ZcashProposal);
            self.validate_parent_proposal(&self.template_node, &prepared)?;
        }
        for validator in &self.proposal_validators {
            timing.enter(PreparationPhase::CurrentnessFences);
            if !self.proposal_validator_matches_or_lags(validator, &prepared)? {
                continue;
            }
            self.validate_independent_parent_context(validator, &prepared)?;
            // Local decoding above proves that the exact coinbase pays the
            // configured recipient and at least the consensus miner subsidy.
            // The independent node then checks that exact block in proposal
            // mode, including the subsidy, fees, and mandatory funding outputs.
            // Asking it to build a second shielded coinbase would duplicate the
            // expensive proof and delay the next ASIC job without adding a new
            // payout or consensus invariant.
            timing.enter(PreparationPhase::ZcashProposal);
            self.validate_parent_proposal(validator, &prepared)?;
        }

        // Close the race where a tip changed while the proposal checks ran.
        timing.enter(PreparationPhase::CurrentnessFences);
        self.assert_current(&prepared)?;

        // Keep one ordinary long poll open on each parent node. Zebra proves the
        // next height's shielded coinbase while it waits for a tip change, so a
        // winning share can rotate directly onto cached, proof-complete work.
        timing.enter(PreparationPhase::Other);
        self.start_coinbase_prewarm(
            0,
            self.template_node.clone(),
            template_prewarm.0,
            template_prewarm.1,
        );

        Ok(prepared)
    }

    pub(crate) fn preparation_failure_context(
        &self,
        error: &MinerError,
    ) -> crate::preparation_timing::PreparationFailureContext {
        use crate::preparation_timing::{
            public_tip, PreparationFailureContext, PreparationNodeRole,
        };

        let mut context = PreparationFailureContext::default();
        let endpoint = match error {
            MinerError::ParentTipMismatch {
                expected,
                endpoint,
                actual,
            } => {
                if let Some((hash, height)) = public_tip(expected) {
                    context.expected_hash = Some(hash);
                    context.expected_height = height;
                }
                if let Some((hash, height)) = public_tip(actual) {
                    context.actual_hash = Some(hash);
                    context.actual_height = height;
                }
                endpoint
            }
            MinerError::RpcError { endpoint, .. } => endpoint,
            _ => return context,
        };
        let nodes = std::iter::once((PreparationNodeRole::Template, 0, &self.template_node))
            .chain(
                self.proposal_validators
                    .iter()
                    .enumerate()
                    .map(|(index, node)| (PreparationNodeRole::Validator, index, node)),
            )
            .chain(
                self.observer_nodes
                    .iter()
                    .enumerate()
                    .map(|(index, node)| (PreparationNodeRole::Observer, index, node)),
            );
        let mut found = None;
        for (role, index, node) in nodes {
            if node.label() == endpoint.as_str() {
                if found.is_some() {
                    // Aliased configured roles cannot identify a unique failing role.
                    return context;
                }
                found = Some((role, index));
            }
        }
        if let Some((role, index)) = found {
            context.role = Some(role);
            context.index = Some(index);
        }
        context
    }

    /// Relays already-validated public blocks from the read-only observer to
    /// the local work nodes before a new mining generation is prepared.
    ///
    /// Zebra deliberately delays ordinary peer gossip. That delay is useful on
    /// the public network, but it would leave an ASIC hashing stale work while
    /// the observer already knows the canonical tip. The observer remains
    /// read-only: blocks flow out of it and are submitted only to the local
    /// template and proposal-validation nodes, which independently perform all
    /// normal consensus checks.
    pub fn relay_observer_blocks_to_work_nodes(&self) -> Result<(), MinerError> {
        let Some(observer) = self.observer_nodes.first() else {
            return Ok(());
        };
        let mut budget = ObserverRelayBudget::new();
        let observer = observer.with_deadline(budget.deadline);
        let observer_tip = native_chain_tip_on_node(&observer)?;
        for other in self.observer_nodes.iter().skip(1) {
            let other = other.with_deadline(budget.deadline);
            let actual = native_chain_tip_on_node(&other)?;
            if actual != observer_tip {
                return Err(parent_tip_mismatch(observer_tip, &other, actual));
            }
        }

        let mut work_nodes = Vec::with_capacity(self.proposal_validators.len() + 1);
        work_nodes.push(&self.template_node);
        work_nodes.extend(self.proposal_validators.iter());

        for node in work_nodes {
            let node = node.with_deadline(budget.deadline);
            self.relay_observer_blocks_to_node_with_budget(
                &observer,
                observer_tip,
                &node,
                &mut budget,
            )?;
        }
        budget.check_deadline()
    }

    #[cfg(test)]
    fn relay_observer_blocks_to_node(
        &self,
        observer: &ZebraRpcClient,
        observer_tip: NativeChainTip,
        node: &ZebraRpcClient,
    ) -> Result<(), MinerError> {
        let mut budget = ObserverRelayBudget::new();
        self.relay_observer_blocks_to_node_with_budget(
            &observer.with_deadline(budget.deadline),
            observer_tip,
            &node.with_deadline(budget.deadline),
            &mut budget,
        )
    }

    fn relay_observer_blocks_to_node_with_budget(
        &self,
        observer: &ZebraRpcClient,
        observer_tip: NativeChainTip,
        node: &ZebraRpcClient,
        budget: &mut ObserverRelayBudget,
    ) -> Result<(), MinerError> {
        budget.check_deadline()?;
        let observer = observer.with_deadline(budget.deadline);
        let node = node.with_deadline(budget.deadline);
        let observer = &observer;
        let node = &node;
        let node_tip = native_chain_tip_on_node(node)?;
        if node_tip == observer_tip {
            return Ok(());
        }
        if node_tip.height > observer_tip.height {
            return Err(parent_tip_mismatch(observer_tip, node, node_tip));
        }
        if node_tip.height == observer_tip.height {
            return self.relay_equal_height_observer_block(
                observer,
                observer_tip,
                node,
                node_tip,
                budget,
            );
        }

        let relay_count = observer_tip.height - node_tip.height;
        if relay_count > MAX_OBSERVER_RELAY_BLOCKS {
            return Err(MinerError::ParentTipMismatch {
                expected: format!(
                    "{} at height {}",
                    display_hex(observer_tip.block_hash_le),
                    observer_tip.height
                ),
                endpoint: node.label().to_string(),
                actual: format!(
                    "{} at height {}; observer relay gap {relay_count} exceeds {MAX_OBSERVER_RELAY_BLOCKS}",
                    display_hex(node_tip.block_hash_le),
                    node_tip.height
                ),
            });
        }

        // Prove the local node is on the observer's canonical prefix before
        // relaying a bounded sequence of missing blocks.
        let observer_prefix: String = observer
            .call("getblockhash", json!([node_tip.height]))
            .map_err(|error| reclassify_observer_lookup_tip_race(observer, observer_tip, error))?;
        if !observer_prefix.eq_ignore_ascii_case(&display_hex(node_tip.block_hash_le)) {
            return self.relay_observer_fork_to_node(
                observer,
                observer_tip,
                node,
                node_tip,
                budget,
            );
        }

        let mut predecessor = block::Hash(node_tip.block_hash_le);
        for height in (node_tip.height + 1)..=observer_tip.height {
            let expected_hash: String =
                observer
                    .call("getblockhash", json!([height]))
                    .map_err(|error| {
                        reclassify_observer_lookup_tip_race(observer, observer_tip, error)
                    })?;
            let raw_hex: String = observer
                .call("getblock", json!([expected_hash, 0]))
                .map_err(|error| {
                    reclassify_observer_lookup_tip_race(observer, observer_tip, error)
                })?;
            let block = budget.decode_block(&raw_hex, &expected_hash, height, Some(predecessor))?;
            predecessor = block.hash;

            // The exact response text is advisory; authoritative acceptance is
            // proved below by querying the block hash at this height.
            let duplicate_admission_limited = match node.call_value("submitblock", json!([raw_hex])) {
                // A P2P commit can race this relay. Only this known admission
                // reply can defer to the authoritative canonical checks below.
                Err(MinerError::RpcError {
                    code: Some(-32603),
                    message,
                    ..
                }) if message == "duplicate gossip admission limited; retry the same submission after one second" => true,
                Err(error) => return Err(error),
                Ok(_) => false,
            };
            let mut accepted = false;
            for _ in 0..20 {
                match node.call::<String>("getblockhash", json!([height])) {
                    Ok(accepted_hash) => {
                        if !accepted_hash.eq_ignore_ascii_case(&expected_hash) {
                            let actual = native_chain_tip_on_node(node)?;
                            return Err(parent_tip_mismatch(observer_tip, node, actual));
                        }
                        accepted = true;
                        break;
                    }
                    Err(MinerError::RpcError { code: Some(-1), .. }) => {
                        thread::sleep(Duration::from_millis(25));
                    }
                    Err(MinerError::RpcError {
                        code: Some(code),
                        message,
                        ..
                    }) if duplicate_admission_limited
                        && matches!(
                            (code, message.as_str()),
                            (-8, "Block not found")
                                | (-32602, "Provided index is greater than the current tip")
                        ) =>
                    {
                        let actual = native_chain_tip_on_node(node)?;
                        return Err(parent_tip_mismatch(observer_tip, node, actual));
                    }
                    Err(error) => return Err(error),
                }
            }
            if !accepted {
                let actual = native_chain_tip_on_node(node)?;
                return Err(parent_tip_mismatch(observer_tip, node, actual));
            }
        }

        let actual = native_chain_tip_on_node(node)?;
        if actual != observer_tip {
            return Err(parent_tip_mismatch(observer_tip, node, actual));
        }
        budget.check_deadline()
    }

    /// Supplies a recent observer fork through ordinary consensus admission.
    /// Intermediate blocks can be committed side chains until a descendant
    /// wins normal fork choice; only exact final convergence releases work.
    fn relay_observer_fork_to_node(
        &self,
        observer: &ZebraRpcClient,
        observer_tip: NativeChainTip,
        node: &ZebraRpcClient,
        node_tip: NativeChainTip,
        budget: &mut ObserverRelayBudget,
    ) -> Result<(), MinerError> {
        if self.same_height_observer_relay_is_recent(
            node,
            observer_tip.block_hash_le,
            Instant::now(),
        ) {
            return Err(parent_tip_mismatch(observer_tip, node, node_tip));
        }

        // This is one total descendant span, not separate backward and forward
        // allowances. Never search below the oldest branch we could relay.
        let lowest = observer_tip.height.saturating_sub(budget.remaining_blocks);
        let mut ancestor_height = node_tip.height;
        let ancestor = loop {
            ancestor_height = ancestor_height
                .checked_sub(1)
                .filter(|height| *height >= lowest)
                .ok_or_else(|| parent_tip_mismatch(observer_tip, node, node_tip))?;
            let observer_hash: String = observer
                .call("getblockhash", json!([ancestor_height]))
                .map_err(|error| {
                    reclassify_observer_lookup_tip_race(observer, observer_tip, error)
                })?;
            let node_hash: String = node
                .call("getblockhash", json!([ancestor_height]))
                .map_err(|error| {
                    if is_relay_snapshot_lookup_race(&error) {
                        MinerError::StaleNativeJob(
                            "work node ancestor lookup raced its tip snapshot".to_string(),
                        )
                    } else {
                        error
                    }
                })?;
            let observer_hash: block::Hash =
                parse_template_hex(&observer_hash, "observer ancestor hash")?;
            let node_hash: block::Hash = parse_template_hex(&node_hash, "work node ancestor hash")?;
            if observer_hash == node_hash {
                break observer_hash;
            }
        };

        // Validate the entire bounded canonical branch before the first write.
        let mut blocks = Vec::new();
        let mut predecessor = ancestor;
        for height in (ancestor_height + 1)..=observer_tip.height {
            let hash: String = observer
                .call("getblockhash", json!([height]))
                .map_err(|error| {
                    reclassify_observer_lookup_tip_race(observer, observer_tip, error)
                })?;
            let raw: String = observer
                .call("getblock", json!([hash, 0]))
                .map_err(|error| {
                    reclassify_observer_lookup_tip_race(observer, observer_tip, error)
                })?;
            let block = budget
                .decode_block(&raw, &hash, height, Some(predecessor))
                .map_err(|error| match native_chain_tip_on_node(observer) {
                    Ok(actual) if actual != observer_tip => {
                        parent_tip_mismatch(observer_tip, observer, actual)
                    }
                    _ => error,
                })?;
            predecessor = block.hash;
            blocks.push(block);
        }
        let actual_observer = native_chain_tip_on_node(observer)?;
        if actual_observer != observer_tip {
            return Err(parent_tip_mismatch(observer_tip, observer, actual_observer));
        }
        if predecessor.0 != observer_tip.block_hash_le {
            return Err(MinerError::RpcProtocol(
                "observer canonical branch does not reach its sampled tip".to_string(),
            ));
        }
        let actual_node = native_chain_tip_on_node(node)?;
        if actual_node == observer_tip {
            return self.require_observer_relay_convergence(observer, observer_tip, node);
        }
        if actual_node != node_tip {
            return Err(parent_tip_mismatch(observer_tip, node, actual_node));
        }

        for block in blocks {
            budget.check_deadline()?;
            let actual_observer = native_chain_tip_on_node(observer)?;
            if actual_observer != observer_tip {
                return Err(parent_tip_mismatch(observer_tip, observer, actual_observer));
            }
            let hash = display_hex(block.hash.0);
            let membership = validate_parent_block_status(
                node.call("getblockstatus", json!([hash]))?,
                block.height,
                &hash,
            )?;
            if membership != ParentCommittedMembership::Unknown {
                // An already retained tip can still be a non-winning side
                // chain. Pace another full attempt without forcing it best.
                if block.hash.0 == observer_tip.block_hash_le
                    && !self.claim_same_height_observer_relay(node, block.hash.0, Instant::now())
                {
                    return Err(parent_tip_mismatch(observer_tip, node, actual_node));
                }
                continue;
            }
            // Each exact hash is paced immediately before its own write,
            // including a tip reached after slow intermediate submissions.
            if !self.claim_same_height_observer_relay(node, block.hash.0, Instant::now()) {
                return Err(MinerError::StaleNativeJob(
                    "observer fork block relay is waiting for its retry interval".to_string(),
                ));
            }
            if let Err(error) = node.call_value("submitblock", json!([hex::encode(&block.bytes)])) {
                // An ambiguous write is reconciled by exact membership on a
                // later paced attempt, never retried in this attempt.
                if is_transient_parent_rpc_failure(&error)
                    || matches!(
                        error,
                        MinerError::RpcError {
                            code: Some(0 | -32603),
                            ..
                        }
                    )
                {
                    return Err(MinerError::StaleNativeJob(
                        "observer fork relay submission outcome is ambiguous".to_string(),
                    ));
                }
                return Err(error);
            }
            if validate_parent_block_status(
                node.call("getblockstatus", json!([hash]))?,
                block.height,
                &hash,
            )? == ParentCommittedMembership::Unknown
            {
                return Err(MinerError::StaleNativeJob(
                    "observer fork relay is waiting for exact committed membership".to_string(),
                ));
            }
        }
        self.require_observer_relay_convergence(observer, observer_tip, node)?;
        budget.check_deadline()
    }

    /// Offers one unknown sibling through ordinary consensus validation. A known
    /// side chain never becomes a forced tip or a repeated gossip obligation.
    fn relay_equal_height_observer_block(
        &self,
        observer: &ZebraRpcClient,
        observer_tip: NativeChainTip,
        node: &ZebraRpcClient,
        node_tip: NativeChainTip,
        budget: &mut ObserverRelayBudget,
    ) -> Result<(), MinerError> {
        let Some(parent_height) = observer_tip.height.checked_sub(1) else {
            return Err(parent_tip_mismatch(observer_tip, node, node_tip));
        };
        let expected_hash = display_hex(observer_tip.block_hash_le);
        let membership = validate_parent_block_status(
            node.call("getblockstatus", json!([expected_hash]))?,
            observer_tip.height,
            &expected_hash,
        )?;
        match membership {
            ParentCommittedMembership::BestChain => {
                return self.require_observer_relay_convergence(observer, observer_tip, node);
            }
            ParentCommittedMembership::SideChain => {
                return Err(parent_tip_mismatch(observer_tip, node, node_tip));
            }
            ParentCommittedMembership::Unknown => {}
        }
        if self.same_height_observer_relay_is_recent(
            node,
            observer_tip.block_hash_le,
            Instant::now(),
        ) {
            return Err(parent_tip_mismatch(observer_tip, node, node_tip));
        }

        let node_parent: String = node.call("getblockhash", json!([parent_height]))?;
        let observer_parent: String = observer
            .call("getblockhash", json!([parent_height]))
            .map_err(|error| reclassify_observer_lookup_tip_race(observer, observer_tip, error))?;
        let parent_hash: block::Hash =
            parse_template_hex(&observer_parent, "observer common predecessor")?;
        if !node_parent.eq_ignore_ascii_case(&observer_parent) {
            return Err(parent_tip_mismatch(observer_tip, node, node_tip));
        }
        let observer_canonical: String = observer
            .call("getblockhash", json!([observer_tip.height]))
            .map_err(|error| reclassify_observer_lookup_tip_race(observer, observer_tip, error))?;
        if !observer_canonical.eq_ignore_ascii_case(&expected_hash) {
            let actual = native_chain_tip_on_node(observer)?;
            return Err(parent_tip_mismatch(observer_tip, observer, actual));
        }
        let raw_hex: String = observer
            .call("getblock", json!([expected_hash, 0]))
            .map_err(|error| reclassify_observer_lookup_tip_race(observer, observer_tip, error))?;
        budget.decode_block(
            &raw_hex,
            &expected_hash,
            observer_tip.height,
            Some(parent_hash),
        )?;

        let actual_observer = native_chain_tip_on_node(observer)?;
        if actual_observer != observer_tip {
            return Err(parent_tip_mismatch(observer_tip, observer, actual_observer));
        }
        let actual_node = native_chain_tip_on_node(node)?;
        if actual_node == observer_tip {
            return Ok(());
        }
        if actual_node != node_tip {
            return Err(parent_tip_mismatch(observer_tip, node, actual_node));
        }
        if !self.claim_same_height_observer_relay(node, observer_tip.block_hash_le, Instant::now())
        {
            return Err(parent_tip_mismatch(observer_tip, node, actual_node));
        }
        // A successful RPC response alone never releases work. The recipient
        // chooses its own best chain; ambiguous writes retain only a paced
        // catch-up retry and never acquire the winner-delivery lock.
        if let Err(error) = node.call_value("submitblock", json!([raw_hex])) {
            // Queue admission can fail after consensus commit, and a P2P race
            // can make this a throttled canonical duplicate. Do not terminate
            // the mining backend for these ambiguous application results.
            if !is_transient_parent_rpc_failure(&error)
                && !matches!(
                    error,
                    MinerError::RpcError {
                        code: Some(0 | -32603),
                        ..
                    }
                )
            {
                return Err(error);
            }
        }
        self.require_observer_relay_convergence(observer, observer_tip, node)
    }

    fn same_height_observer_relay_is_recent(
        &self,
        node: &ZebraRpcClient,
        hash_le: [u8; 32],
        now: Instant,
    ) -> bool {
        let Ok(recent) = self.same_height_observer_relays.try_lock() else {
            return true;
        };
        recent
            .get(&(node.label().to_owned(), hash_le))
            .is_some_and(|last| {
                now.saturating_duration_since(*last) < SAME_HEIGHT_OBSERVER_RELAY_INTERVAL
            })
    }

    fn require_observer_relay_convergence(
        &self,
        observer: &ZebraRpcClient,
        observer_tip: NativeChainTip,
        node: &ZebraRpcClient,
    ) -> Result<(), MinerError> {
        let actual_node = native_chain_tip_on_node(node)?;
        let actual_observer = native_chain_tip_on_node(observer)?;
        if actual_observer != observer_tip {
            return Err(parent_tip_mismatch(observer_tip, observer, actual_observer));
        }
        if actual_node != observer_tip {
            return Err(parent_tip_mismatch(observer_tip, node, actual_node));
        }
        Ok(())
    }

    fn claim_same_height_observer_relay(
        &self,
        node: &ZebraRpcClient,
        hash_le: [u8; 32],
        now: Instant,
    ) -> bool {
        let Ok(mut recent) = self.same_height_observer_relays.try_lock() else {
            return false;
        };
        recent.retain(|_, last| {
            now.saturating_duration_since(*last) < SAME_HEIGHT_OBSERVER_RELAY_INTERVAL
        });
        let key = (node.label().to_owned(), hash_le);
        if recent.contains_key(&key) || recent.len() >= MAX_SAME_HEIGHT_OBSERVER_RELAYS {
            return false;
        }
        recent.insert(key, now);
        true
    }

    fn validate_independent_parent_context(
        &self,
        validator: &ZebraRpcClient,
        prepared: &NativePreparedJob,
    ) -> Result<(), MinerError> {
        let Some(expected) = &prepared.parent_context else {
            return Ok(());
        };
        let actual: ParentMiningContext = validator.call(
            "getwcashparentcontext",
            json!([expected.previous_block_hash, expected.height]),
        )?;
        validate_parent_context(
            &actual,
            prepared.parent_proposal.header.previous_block_hash,
            prepared.parent_height,
        )?;
        if &actual != expected {
            return Err(MinerError::InvalidParentTemplate(format!(
                "independent parent context from {} differs from the template snapshot",
                validator.label()
            )));
        }
        Ok(())
    }

    fn validate_parent_proposal(
        &self,
        validator: &ZebraRpcClient,
        prepared: &NativePreparedJob,
    ) -> Result<(), MinerError> {
        let result = validator.call_value(
            "getblocktemplate",
            json!([{
                "mode": "proposal",
                "data": hex::encode(prepared.proposal_bytes()),
            }]),
        )?;
        match result {
            Value::Null => Ok(()),
            Value::String(reason) => {
                Err(self.recheck_parent_proposal_rejection(validator, prepared, reason))
            }
            other => Err(MinerError::RpcProtocol(format!(
                "{} returned non-null, non-string proposal result {other}",
                validator.label()
            ))),
        }
    }

    /// Returns `false` only when the explicit Testnet policy permits this
    /// validator to converge asynchronously. Lower tips and equal-height
    /// competing tips are skipped. Validators ahead of the work source remain
    /// hard failures because they prove the template node is behind.
    fn proposal_validator_matches_or_lags(
        &self,
        validator: &ZebraRpcClient,
        prepared: &NativePreparedJob,
    ) -> Result<bool, MinerError> {
        self.proposal_validator_matches_or_lags_tip(validator, prepared.predecessor_tip()?)
    }

    fn proposal_validator_matches_or_lags_tip(
        &self,
        validator: &ZebraRpcClient,
        expected: NativeChainTip,
    ) -> Result<bool, MinerError> {
        let actual = native_chain_tip_on_node(validator)?;
        if actual == expected {
            return Ok(true);
        }
        if self.allow_lagging_proposal_validators && actual.height <= expected.height {
            return Ok(false);
        }
        Err(parent_tip_mismatch(expected, validator, actual))
    }

    fn start_coinbase_prewarm(
        &self,
        index: usize,
        client: ZebraRpcClient,
        template_height: u32,
        long_poll_id: Option<String>,
    ) {
        // One bounded prewarm is started for every admitted generation. Brief
        // overlap is intentional so a replacement generation never races a
        // shared in-flight gate after a tip change.
        client.prewarm_next_coinbase(index, template_height, long_poll_id);
    }

    #[cfg(test)]
    fn validate_current_independent_payout_template(
        &self,
        validator: &ZebraRpcClient,
        prepared: &NativePreparedJob,
        template: &BlockTemplateResponse,
    ) -> Result<(), MinerError> {
        // The independent template may have advanced after its preceding tip
        // check. Establish that race before interpreting a changed predecessor
        // or height as invalid template content.
        self.require_atomic_tip(validator, prepared)?;
        validate_independent_parent_payout_template(
            prepared,
            template,
            &self.expected_parent_payout_address,
            &self.expected_parent_network,
            validator.label(),
        )
    }

    fn recheck_parent_proposal_rejection(
        &self,
        validator: &ZebraRpcClient,
        prepared: &NativePreparedJob,
        reason: String,
    ) -> MinerError {
        // A proposal can lose its predecessor while the validator checks it.
        // Only a fresh, strictly decoded snapshot proves that retry is safe.
        // Failed rechecks and unchanged tips retain the original rejection.
        if let Err(error @ MinerError::ParentTipMismatch { .. }) =
            self.require_atomic_tip(validator, prepared)
        {
            return error;
        }
        MinerError::ParentProposalRejected {
            endpoint: validator.label().to_string(),
            reason,
        }
    }

    fn require_atomic_tip(
        &self,
        node: &ZebraRpcClient,
        job: &NativePreparedJob,
    ) -> Result<(), MinerError> {
        let expected_height = job.parent_height().checked_sub(1).ok_or_else(|| {
            MinerError::InvalidParentTemplate("parent height must be positive".to_string())
        })?;
        let actual = native_chain_tip_on_node(node)?;
        if actual.height != expected_height
            || actual.block_hash_le != job.parent_proposal.header.previous_block_hash.0
        {
            return Err(MinerError::ParentTipMismatch {
                expected: format!("{} at height {expected_height}", job.parent_tip_display()),
                endpoint: node.label().to_string(),
                actual: format!(
                    "{} at height {}",
                    display_hex(actual.block_hash_le),
                    actual.height
                ),
            });
        }
        Ok(())
    }

    /// Submits a parent-target winner byte-for-byte to every configured node.
    ///
    /// Success requires at least one node to both accept the submission and
    /// report the exact block at the expected height. Every endpoint is tried,
    /// so one unavailable node does not suppress a valid parent winner.
    pub fn submit_parent(
        &self,
        job: &NativePreparedJob,
        share: &ValidatedNativeShare,
    ) -> Result<ParentSubmissionReport, MinerError> {
        let block_bytes = share.parent_block().ok_or_else(|| {
            MinerError::InvalidParentTemplate(
                "share does not meet the Zcash parent target".to_string(),
            )
        })?;
        let expected_hash = display_hex(share.parent_block_hash().into_le_bytes());
        self.submit_parent_bytes(block_bytes, job.parent_height(), &expected_hash)
    }

    /// Replays exact parent block bytes from the durable winner outbox.
    pub(crate) fn submit_parent_bytes(
        &self,
        block_bytes: &[u8],
        height: u32,
        expected_hash: &str,
    ) -> Result<ParentSubmissionReport, MinerError> {
        let report = self.replay_parent_bytes(block_bytes, height, expected_hash)?;
        if !report.is_confirmed() {
            return Err(MinerError::InvalidParentTemplate(
                "no parent node confirmed the submitted block on its best chain".to_string(),
            ));
        }
        if !report.delivery_admitted() || !report.relays_succeeded() {
            return Err(MinerError::WinnerSubmissionDeferred { chain: "Zcash" });
        }
        Ok(report)
    }

    /// Validates and idempotently replays exact retained parent bytes to every
    /// pinned node, even when none confirms the block during this attempt.
    pub(crate) fn replay_parent_bytes(
        &self,
        block_bytes: &[u8],
        height: u32,
        expected_hash: &str,
    ) -> Result<ParentSubmissionReport, MinerError> {
        self.replay_parent_bytes_with_policy(block_bytes, height, expected_hash, None, None)
    }

    /// Delivers one pool winner independently to each identity-bound writable
    /// recipient. An absent depth limit permits the exact predecessor or our
    /// canonical winner; a depth limit permits only our young canonical winner.
    /// Read-only observers never participate in delivery. Their identity and
    /// status remain mandatory for the caller's later accounting observation.
    pub(crate) fn replay_pool_parent_bytes(
        &self,
        block_bytes: &[u8],
        height: u32,
        expected_hash: &str,
        canonical_depth_limit: Option<u32>,
        timing: ZecWinnerAttempt,
    ) -> Result<ParentSubmissionReport, MinerError> {
        self.replay_parent_bytes_with_policy(
            block_bytes,
            height,
            expected_hash,
            Some(PoolParentReplayPolicy {
                canonical_depth_limit,
            }),
            Some(timing),
        )
    }

    fn replay_parent_bytes_with_policy(
        &self,
        block_bytes: &[u8],
        height: u32,
        expected_hash: &str,
        pool_policy: Option<PoolParentReplayPolicy>,
        timing: Option<ZecWinnerAttempt>,
    ) -> Result<ParentSubmissionReport, MinerError> {
        if block_bytes.len() > PARENT_BLOCK_LIMIT {
            return Err(MinerError::InvalidParentTemplate(
                "solved parent block exceeds the consensus size limit".to_string(),
            ));
        }
        let expected: block::Hash = parse_template_hex(expected_hash, "winner parent hash")?;
        let persisted: Block = block_bytes.zcash_deserialize_into().map_err(|error| {
            MinerError::InvalidParentTemplate(format!(
                "durable parent winner is not a canonical Zcash block: {error}"
            ))
        })?;
        if persisted.hash() != expected {
            return Err(MinerError::InvalidParentTemplate(
                "durable parent winner bytes do not match their recorded block hash".to_string(),
            ));
        }
        if persisted.coinbase_height().map(u32::from) != Some(height) {
            return Err(MinerError::InvalidParentTemplate(
                "durable parent winner height does not match its coinbase".to_string(),
            ));
        }
        let previous_hash_le = persisted.header.previous_block_hash.0;
        let expected_genesis_hash = self.expected_parent_network.genesis_hash().to_string();

        let mut nodes = Vec::with_capacity(self.proposal_validators.len() + 1);
        nodes.push(&self.template_node);
        nodes.extend(self.proposal_validators.iter());

        let mut seen = HashSet::new();
        let nodes = nodes
            .into_iter()
            .filter(|node| seen.insert(node.label().to_string()))
            .collect::<Vec<_>>();
        let (outcomes, relay_outcomes, pinned_delivery_admitted) = thread::scope(|scope| {
            let authoritative = nodes
                .into_iter()
                .enumerate()
                .map(|(index, node)| {
                    let expected_genesis_hash = &expected_genesis_hash;
                    let timing = timing.clone();
                    scope.spawn(move || {
                        let mut recipient_timing = timing.map(|attempt| {
                            let (role, index) = if index == 0 {
                                (ZecRecipientRole::Template, 0)
                            } else {
                                (ZecRecipientRole::Validator, index - 1)
                            };
                            attempt.recipient(role, index)
                        });
                        if let Some(policy) = pool_policy {
                            let eligibility = self
                                .require_node_genesis(node, expected_genesis_hash)
                                .and_then(|()| {
                                    pool_parent_recipient_is_eligible(
                                        node,
                                        height,
                                        expected.0,
                                        previous_hash_le,
                                        policy.canonical_depth_limit,
                                    )
                                });
                            match eligibility {
                                Ok(true) => {}
                                Ok(false) => {
                                    if let Some(timing) = recipient_timing {
                                        timing.completed("not_eligible");
                                    }
                                    return (
                                        ParentNodeOutcome::Unavailable {
                                            endpoint: node.label().to_string(),
                                            reason: "recipient has neither the exact predecessor nor an eligible canonical winner".to_string(),
                                        },
                                        false,
                                    );
                                }
                                Err(error) => {
                                    let outcome = parent_recipient_error(node, error);
                                    if let Some(timing) = recipient_timing {
                                        timing.completed(parent_outcome_class(&outcome));
                                    }
                                    return (outcome, false);
                                }
                            }
                        }
                        if let Some(timing) = recipient_timing.as_mut() {
                            timing.preflight_finished();
                        }
                        submit_parent_to_node(node, block_bytes, height, expected_hash, recipient_timing)
                    })
                })
                .collect::<Vec<_>>();
            let relays = self
                .broadcast_nodes
                .iter()
                .enumerate()
                .map(|(index, node)| {
                    let expected_genesis_hash = &expected_genesis_hash;
                    let timing = timing.clone();
                    scope.spawn(move || {
                        let mut recipient_timing = timing.map(|attempt| {
                            attempt.recipient(ZecRecipientRole::Relay, index)
                        });
                        if let Some(policy) = pool_policy {
                            let eligibility = self
                                .require_standard_node_genesis(node, expected_genesis_hash)
                                .and_then(|()| {
                                    pool_parent_recipient_is_eligible(
                                        node,
                                        height,
                                        expected.0,
                                        previous_hash_le,
                                        policy.canonical_depth_limit,
                                    )
                                });
                            match eligibility {
                                Ok(true) => {}
                                Ok(false) => {
                                    if let Some(timing) = recipient_timing {
                                        timing.completed("not_eligible");
                                    }
                                    return ParentRelayOutcome::Unavailable {
                                        endpoint: node.label().to_string(),
                                        reason: "recipient has neither the exact predecessor nor an eligible canonical winner".to_string(),
                                    };
                                }
                                Err(error) => {
                                    let outcome = match parent_recipient_error(node, error) {
                                        ParentNodeOutcome::Unavailable { endpoint, reason } => {
                                            ParentRelayOutcome::Unavailable { endpoint, reason }
                                        }
                                        _ => ParentRelayOutcome::InvalidResponse {
                                            endpoint: node.label().to_string(),
                                        },
                                    };
                                    if let Some(timing) = recipient_timing {
                                        timing.completed(parent_relay_outcome_class(&outcome));
                                    }
                                    return outcome;
                                }
                            }
                        }
                        if let Some(timing) = recipient_timing.as_mut() {
                            timing.preflight_finished();
                        }
                        submit_parent_to_broadcast_node(node, block_bytes, height, expected_hash, recipient_timing)
                    })
                })
                .collect::<Vec<_>>();
            let mut pinned_delivery_admitted = false;
            let outcomes = authoritative
                .into_iter()
                .map(|handle| match handle.join() {
                    Ok((outcome, admitted)) => {
                        pinned_delivery_admitted |= admitted;
                        outcome
                    }
                    Err(_) => ParentNodeOutcome::Unavailable {
                        endpoint: "parent submission worker".to_string(),
                        reason: "submission worker panicked".to_string(),
                    },
                })
                .collect::<Vec<_>>();
            let relay_outcomes = relays
                .into_iter()
                .map(|handle| match handle.join() {
                    Ok(outcome) => outcome,
                    Err(_) => ParentRelayOutcome::Unavailable {
                        endpoint: "parent relay worker".to_string(),
                        reason: "submission worker panicked".to_string(),
                    },
                })
                .collect::<Vec<_>>();
            (outcomes, relay_outcomes, pinned_delivery_admitted)
        });
        Ok(ParentSubmissionReport {
            outcomes,
            relay_outcomes,
            pinned_delivery_admitted,
        })
    }

    /// Returns the conservative best-chain confirmation depth reported for an
    /// exact parent block. An empty result means at least one pinned node
    /// answered authoritatively that the block is not on its best chain.
    pub(crate) fn parent_confirmation_depth(
        &self,
        height: u32,
        expected_hash: &str,
    ) -> Result<Option<u32>, MinerError> {
        conservative_parent_confirmation_depth(
            self.parent_confirmation_checks(height, expected_hash),
        )
    }

    /// Side-chain evidence and monitoring require responses from every pinned
    /// node. An absent proof at one node cannot hide another node's RPC error.
    pub(crate) fn parent_confirmation_depth_strict(
        &self,
        height: u32,
        expected_hash: &str,
    ) -> Result<Option<u32>, MinerError> {
        strict_parent_confirmation_depth(self.parent_confirmation_checks(height, expected_hash))
    }

    fn parent_confirmation_checks(
        &self,
        height: u32,
        expected_hash: &str,
    ) -> Vec<Result<Option<u32>, MinerError>> {
        let mut nodes = Vec::with_capacity(
            self.proposal_validators.len()
                + self.broadcast_nodes.len()
                + self.observer_nodes.len()
                + 1,
        );
        nodes.push(&self.template_node);
        nodes.extend(self.proposal_validators.iter());
        nodes.extend(self.broadcast_nodes.iter());
        let observer_start = nodes.len();
        nodes.extend(self.observer_nodes.iter());
        thread::scope(|scope| {
            nodes
                .into_iter()
                .enumerate()
                .map(|(index, node)| {
                    scope.spawn(move || {
                        let result = parent_confirmation_depth_on_node(node, height, expected_hash);
                        if index >= observer_start {
                            crate::diagnostics::observer_header_result(
                                height,
                                expected_hash,
                                &result,
                            );
                        }
                        result
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|worker| {
                    worker.join().unwrap_or_else(|_| {
                        Err(MinerError::RpcProtocol(
                            "parent confirmation worker panicked".to_string(),
                        ))
                    })
                })
                .collect::<Vec<_>>()
        })
    }

    /// Authenticates every configured role and requires an exact shared tip.
    /// Recovery is strict even for Testnet callers opting into lagging validators.
    pub(crate) fn recovery_chain_tip(&self) -> Result<NativeChainTip, MinerError> {
        let genesis = self.expected_parent_network.genesis_hash().to_string();
        let mut nodes = Vec::with_capacity(
            1 + self.proposal_validators.len()
                + self.broadcast_nodes.len()
                + self.observer_nodes.len(),
        );
        nodes.push((&self.template_node, true));
        nodes.extend(self.proposal_validators.iter().map(|node| (node, true)));
        nodes.extend(self.broadcast_nodes.iter().map(|node| (node, false)));
        nodes.extend(self.observer_nodes.iter().map(|node| (node, false)));
        let tips = thread::scope(|scope| {
            nodes
                .iter()
                .copied()
                .map(|(node, work_node)| {
                    let genesis = &genesis;
                    scope.spawn(move || {
                        if work_node {
                            self.require_node_genesis(node, genesis)?;
                        } else {
                            self.require_standard_node_genesis(node, genesis)?;
                        }
                        native_chain_tip_on_node(node)
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|worker| {
                    worker.join().unwrap_or_else(|_| {
                        Err(MinerError::RpcProtocol(
                            "Zcash recovery identity/tip worker panicked".to_string(),
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })?;
        let expected = tips.first().copied().ok_or_else(|| {
            MinerError::RpcProtocol("no configured Zcash recovery node".to_string())
        })?;
        if let Some(((node, _), actual)) = nodes
            .iter()
            .zip(&tips)
            .find(|(_, actual)| **actual != expected)
        {
            return Err(parent_tip_mismatch(expected, node, *actual));
        }
        Ok(expected)
    }

    /// Returns the shared work-node/observer tip used by existing accounting reads.
    pub(crate) fn consistent_chain_tip(&self) -> Result<NativeChainTip, MinerError> {
        let mut nodes =
            Vec::with_capacity(self.proposal_validators.len() + self.observer_nodes.len() + 1);
        nodes.push(&self.template_node);
        nodes.extend(self.proposal_validators.iter());
        nodes.extend(self.observer_nodes.iter());
        let tips = thread::scope(|scope| {
            nodes
                .into_iter()
                .map(|node| scope.spawn(move || native_chain_tip_on_node(node)))
                .collect::<Vec<_>>()
                .into_iter()
                .map(|worker| {
                    worker.join().unwrap_or_else(|_| {
                        Err(MinerError::RpcProtocol(
                            "parent tip-snapshot worker panicked".to_string(),
                        ))
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })?;
        let Some(expected) = tips.first().copied() else {
            return Err(MinerError::RpcProtocol(
                "no pinned parent node reported a chain tip".to_string(),
            ));
        };
        if tips.iter().any(|tip| *tip != expected) {
            return Err(MinerError::ParentTipMismatch {
                expected: format!(
                    "{} at height {}",
                    display_hex(expected.block_hash_le),
                    expected.height
                ),
                endpoint: "pinned parent node set".to_string(),
                actual: "nodes reported different atomic chain tips".to_string(),
            });
        }
        Ok(expected)
    }

    /// Returns the template node's atomic tip for time-critical winner delivery.
    ///
    /// Every parent candidate was already locally validated and accepted as a
    /// proposal by this node before mining began. An independent validator may
    /// legitimately trail the public tip, so its synchronization state must
    /// not delay broadcasting a solved block. Conservative multi-node reads
    /// remain mandatory before accounting credits the winner.
    pub(crate) fn template_chain_tip(&self) -> Result<NativeChainTip, MinerError> {
        native_chain_tip_on_node(&self.template_node)
    }

    /// Distinguishes our locally accepted winner from a competing filled height.
    /// This read-only submission preflight never replaces independent accounting
    /// observations. An ancestor lookup is fenced against a changing template tip.
    pub(crate) fn template_winner_is_canonical(
        &self,
        tip: NativeChainTip,
        height: u32,
        expected_hash_le: [u8; 32],
    ) -> Result<bool, MinerError> {
        if tip.height < height {
            return Ok(false);
        }
        if tip.height == height {
            return Ok(tip.block_hash_le == expected_hash_le);
        }
        let canonical_hash: String = self.template_node.call("getblockhash", json!([height]))?;
        let canonical_hash: block::Hash =
            parse_template_hex(&canonical_hash, "Zcash canonical winner hash")?;
        if self.template_chain_tip()? != tip {
            return Err(MinerError::WinnerSubmissionDeferred { chain: "Zcash" });
        }
        Ok(canonical_hash.0 == expected_hash_le)
    }

    /// Requires every configured parent node to remain on the exact job tip.
    pub fn assert_current(&self, job: &NativePreparedJob) -> Result<(), MinerError> {
        self.assert_tip_current(job.predecessor_tip()?)
    }

    /// Checks an immutable predecessor without retaining a prepared block or lease.
    pub(crate) fn assert_tip_current(&self, expected: NativeChainTip) -> Result<(), MinerError> {
        if self.allow_lagging_proposal_validators {
            self.require_expected_tip(&self.template_node, expected)?;
            for validator in &self.proposal_validators {
                self.proposal_validator_matches_or_lags_tip(validator, expected)?;
            }
            for broadcaster in &self.broadcast_nodes {
                self.require_expected_tip(broadcaster, expected)?;
            }
            for observer in &self.observer_nodes {
                self.require_expected_tip(observer, expected)?;
            }
            return Ok(());
        }
        let mut nodes = Vec::with_capacity(
            self.proposal_validators.len()
                + self.broadcast_nodes.len()
                + self.observer_nodes.len()
                + 1,
        );
        nodes.push(&self.template_node);
        nodes.extend(self.proposal_validators.iter());
        nodes.extend(self.broadcast_nodes.iter());
        nodes.extend(self.observer_nodes.iter());
        let checks = thread::scope(|scope| {
            nodes
                .into_iter()
                .map(|node| scope.spawn(move || self.require_expected_tip(node, expected)))
                .collect::<Vec<_>>()
                .into_iter()
                .map(|handle| {
                    handle.join().unwrap_or_else(|_| {
                        Err(MinerError::InvalidParentTemplate(
                            "parent tip-check worker panicked".to_string(),
                        ))
                    })
                })
                .collect::<Vec<_>>()
        });
        checks.into_iter().collect()
    }

    fn require_tip(
        &self,
        node: &ZebraRpcClient,
        job: &NativePreparedJob,
    ) -> Result<(), MinerError> {
        self.require_expected_tip(node, job.predecessor_tip()?)
    }

    fn require_expected_tip(
        &self,
        node: &ZebraRpcClient,
        expected: NativeChainTip,
    ) -> Result<(), MinerError> {
        let actual = native_chain_tip_on_node(node)?;
        if actual != expected {
            return Err(parent_tip_mismatch(expected, node, actual));
        }
        Ok(())
    }

    pub(crate) fn require_network_identity(
        &self,
        expected_genesis_hash: &str,
    ) -> Result<(), MinerError> {
        self.require_node_genesis(&self.template_node, expected_genesis_hash)?;
        for validator in &self.proposal_validators {
            self.require_node_genesis(validator, expected_genesis_hash)?;
        }
        for broadcaster in &self.broadcast_nodes {
            self.require_standard_node_genesis(broadcaster, expected_genesis_hash)?;
        }
        for observer in &self.observer_nodes {
            self.require_standard_node_genesis(observer, expected_genesis_hash)?;
        }
        Ok(())
    }

    /// Rechecks every configured endpoint before a pool accounting observation.
    /// This must follow independent delivery, never gate its writable workers.
    pub(crate) fn require_pool_observation_identity(&self) -> Result<(), MinerError> {
        self.require_network_identity(&self.expected_parent_network.genesis_hash().to_string())
    }

    fn require_standard_node_genesis(
        &self,
        node: &ZebraRpcClient,
        expected_genesis_hash: &str,
    ) -> Result<(), MinerError> {
        let actual: String = node.call("getblockhash", json!([0]))?;
        if !actual.eq_ignore_ascii_case(expected_genesis_hash) {
            return Err(MinerError::NetworkIdentityMismatch {
                expected: expected_genesis_hash.to_string(),
                endpoint: node.label().to_string(),
                actual,
            });
        }
        Ok(())
    }

    fn require_node_genesis(
        &self,
        node: &ZebraRpcClient,
        expected_genesis_hash: &str,
    ) -> Result<(), MinerError> {
        let actual: String = node.call("getblockhash", json!([0]))?;
        if !actual.eq_ignore_ascii_case(expected_genesis_hash) {
            return Err(MinerError::NetworkIdentityMismatch {
                expected: expected_genesis_hash.to_string(),
                endpoint: node.label().to_string(),
                actual,
            });
        }
        // Authenticate the status API before advertising its required backend
        // capability. Genesis is already identity-bound and must always remain
        // canonical, even when no ordinary block has been mined yet.
        let status = node.call("getblockstatus", json!([expected_genesis_hash]))?;
        if validate_parent_block_status(status, 0, expected_genesis_hash)?
            != ParentCommittedMembership::BestChain
        {
            return Err(MinerError::RpcProtocol(format!(
                "{} did not prove canonical genesis through getblockstatus",
                node.label()
            )));
        }
        Ok(())
    }
}

fn parent_tip_mismatch(
    expected: NativeChainTip,
    node: &ZebraRpcClient,
    actual: NativeChainTip,
) -> MinerError {
    MinerError::ParentTipMismatch {
        expected: format!(
            "{} at height {}",
            display_hex(expected.block_hash_le),
            expected.height
        ),
        endpoint: node.label().to_string(),
        actual: format!(
            "{} at height {}",
            display_hex(actual.block_hash_le),
            actual.height
        ),
    }
}

/// Reclassifies an observer lookup failure as a transient snapshot race.
///
/// Zebra can report an absent height or hash during a reorganization. Every lookup
/// passed to this helper is bounded by the observer tip snapshot taken before
/// the relay. The observer can publish the new tip through
/// `getblockchaininfo` just before the indexed block becomes available, so a
/// second tip query can legitimately return the same snapshot. Retrying these
/// call-specific lookup failures is safe: no block bytes are accepted
/// without their hash, canonical-prefix, and independent-node checks.
fn reclassify_observer_lookup_tip_race(
    observer: &ZebraRpcClient,
    expected: NativeChainTip,
    error: MinerError,
) -> MinerError {
    if !is_relay_snapshot_lookup_race(&error) {
        return error;
    }

    match native_chain_tip_on_node(observer) {
        Ok(actual) if actual != expected => parent_tip_mismatch(expected, observer, actual),
        Ok(_) | Err(_) => MinerError::StaleNativeJob(format!(
            "observer lookup raced its height-index snapshot at {} height {}: {error}",
            observer.label(),
            expected.height,
        )),
    }
}

// Only used for canonical height/hash lookups already bounded by a sampled
// relay tip. Other invalid-parameter responses must retain their hard failure.
fn is_relay_snapshot_lookup_race(error: &MinerError) -> bool {
    matches!(
        error,
        MinerError::RpcError {
            code: Some(-1 | -5),
            ..
        }
    ) || matches!(
        error,
        MinerError::RpcError {
            code: Some(-8),
            message,
            ..
        } if message == "Block not found"
    ) || matches!(
        error,
        MinerError::RpcError {
            code: Some(-32602),
            message,
            ..
        } if message == "Provided index is greater than the current tip"
    )
}

pub(crate) fn native_chain_tip_on_node(
    node: &ZebraRpcClient,
) -> Result<NativeChainTip, MinerError> {
    let response: BlockchainInfoTip = node.call("getblockchaininfo", json!([]))?;
    let hash: block::Hash =
        parse_template_hex(&response.best_block_hash, "bestblockhash chain tip")?;
    Ok(NativeChainTip {
        block_hash_le: hash.0,
        height: response.blocks,
    })
}

/// One frozen native Zcash template that passed local and proposal checks.
#[derive(Clone, Debug)]
pub struct NativePreparedJob {
    job: PreparedJob,
    parent_proposal: Block,
    proposal_bytes: Vec<u8>,
    parent_network: NativeZcashNetwork,
    parent_target: Target,
    parent_tip_display: String,
    parent_height: u32,
    parent_reward_zatoshis: u64,
    parent_context: Option<ParentMiningContext>,
}

/// Detached, proposal-validated Zcash bytes; owns no RPC client or Wcash candidate lease.
#[derive(Clone)]
pub(crate) struct NativeZcashWinnerSnapshot {
    header_input: [u8; HEADER_INPUT_BYTES],
    target: Target,
    parent_proposal: Block,
    proposal_bytes: usize,
}

impl NativeZcashWinnerSnapshot {
    #[cfg(test)]
    pub(crate) fn from_verified_test_block(bytes: &[u8]) -> Self {
        let parent_proposal: Block = bytes.zcash_deserialize_into().unwrap();
        let expanded: wcash_zec_parent_nu8::chain::work::difficulty::U256 = parent_proposal
            .header
            .difficulty_threshold
            .to_expanded()
            .unwrap()
            .into();
        let target = Target::from_le_bytes(expanded.to_little_endian()).unwrap();
        wcash_zcash_aux::ParentHeader::decode(&bytes[..1487])
            .unwrap()
            .validate_work(target)
            .unwrap();
        Self {
            header_input: bytes[..108].try_into().unwrap(),
            target,
            parent_proposal,
            proposal_bytes: bytes.len(),
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        self.proposal_bytes
    }

    pub(crate) fn validate_winner(
        &self,
        time: [u8; 4],
        nonce: &[u8; 32],
        solution: &[u8; EQUIHASH_SOLUTION_BYTES],
        share_target: Target,
    ) -> Result<Vec<u8>, MinerError> {
        if self.header_input[100..104] != time {
            return Err(MinerError::SubmittedTimeMismatch);
        }
        let mut bytes = self.header_input.to_vec();
        bytes.extend_from_slice(nonce);
        bytes.extend_from_slice(&[0xfd, 0x40, 0x05]);
        bytes.extend_from_slice(solution);
        let header = wcash_zcash_aux::ParentHeader::decode(&bytes)?;
        header.check_target(share_target)?;
        // This is real Zcash-target Equihash validation, independent of Wcash.
        header.validate_work(self.target)?;
        let mut block = self.parent_proposal.clone();
        let mut solved = *block.header.as_ref();
        solved.nonce = (*nonce).into();
        solved.solution = Solution::Common(*solution);
        block.header = Arc::new(solved);
        let bytes = block.zcash_serialize_to_vec()?;
        if bytes.len() != self.proposal_bytes {
            return Err(MinerError::InvalidParentTemplate(
                "late Zcash winner changed its frozen proposal size".to_string(),
            ));
        }
        Ok(bytes)
    }
}

/// Strength of the Wcash coinbase-recipient check performed for one generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeWcashPayoutVerification {
    /// Every output was matched to the configured transparent recipient.
    ExactTransparentRecipient,
    /// Every Ironwood action was trial-decrypted with the configured read-only
    /// incoming capability and matched to the configured private recipient.
    ExactPrivateRecipient,
}

/// Domain-separated recipient commitments bound to one dual-chain generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct NativePayoutCommitments {
    pub(crate) wcash: [u8; 32],
    pub(crate) zcash: [u8; 32],
}

/// Exact proposal-validated metadata for one native merged-mining generation.
///
/// Hashes and transaction IDs use their raw consensus byte order. Targets use
/// little-endian numeric byte order. This type deliberately contains no pool
/// protocol types so node and pool releases can remain independently versioned.
/// Consumers must inspect [`Self::wcash_payout_verification`] before treating
/// the Wcash value as authenticated to the configured recipient.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeGenerationDescriptor {
    job_id: [u8; 32],
    wcash_candidate_hash_le: [u8; 32],
    parent_header_input: [u8; HEADER_INPUT_BYTES],
    wcash_previous_hash_le: [u8; 32],
    zcash_previous_hash_le: [u8; 32],
    wcash_coinbase_txid_le: [u8; 32],
    zcash_coinbase_txid_le: [u8; 32],
    wcash_target_le: [u8; 32],
    zcash_target_le: [u8; 32],
    wcash_height: u32,
    zcash_height: u32,
    wcash_reward_zatoshis: u64,
    zcash_reward_zatoshis: u64,
    wcash_maturity_confirmations: u32,
    zcash_maturity_confirmations: u32,
    max_age_milliseconds: u32,
    wcash_payout_verification: NativeWcashPayoutVerification,
    wcash_payout_commitment: [u8; 32],
    zcash_payout_commitment: [u8; 32],
}

impl NativeGenerationDescriptor {
    #[allow(clippy::too_many_arguments)]
    fn from_validated_parts(
        parent_job: &PreparedJob,
        parent_target: Target,
        parent_height: u32,
        parent_reward_zatoshis: u64,
        wcash_previous_hash_le: [u8; 32],
        wcash_coinbase_txid_le: [u8; 32],
        wcash_height: u32,
        wcash_reward_zatoshis: u64,
        wcash_payout_verification: NativeWcashPayoutVerification,
        wcash_payout_commitment: [u8; 32],
        zcash_payout_commitment: [u8; 32],
    ) -> Self {
        let mut zcash_previous_hash_le = [0; 32];
        zcash_previous_hash_le.copy_from_slice(&parent_job.parent_header_input()[4..36]);

        Self {
            job_id: parent_job.job_id_bytes(),
            wcash_candidate_hash_le: parent_job.child_block_hash(),
            parent_header_input: *parent_job.parent_header_input(),
            wcash_previous_hash_le,
            zcash_previous_hash_le,
            wcash_coinbase_txid_le,
            zcash_coinbase_txid_le: parent_job.coinbase_transaction_id(),
            wcash_target_le: parent_job.required_target().to_le_bytes(),
            zcash_target_le: parent_target.to_le_bytes(),
            wcash_height,
            zcash_height: parent_height,
            wcash_reward_zatoshis,
            zcash_reward_zatoshis: parent_reward_zatoshis,
            wcash_maturity_confirmations: NATIVE_COINBASE_MATURITY_CONFIRMATIONS,
            zcash_maturity_confirmations: NATIVE_COINBASE_MATURITY_CONFIRMATIONS,
            max_age_milliseconds: NATIVE_JOB_MAX_AGE_MILLISECONDS,
            wcash_payout_verification,
            wcash_payout_commitment,
            zcash_payout_commitment,
        }
    }

    /// Returns the exact binary generation identifier.
    pub const fn job_id(&self) -> [u8; 32] {
        self.job_id
    }

    /// Returns the proof-independent Wcash candidate hash in raw byte order.
    pub const fn wcash_candidate_hash_le(&self) -> [u8; 32] {
        self.wcash_candidate_hash_le
    }

    /// Returns parent header bytes from version through compact difficulty.
    pub const fn parent_header_input(&self) -> &[u8; HEADER_INPUT_BYTES] {
        &self.parent_header_input
    }

    /// Returns the Wcash predecessor hash in raw byte order.
    pub const fn wcash_previous_hash_le(&self) -> [u8; 32] {
        self.wcash_previous_hash_le
    }

    /// Returns the Zcash predecessor hash in raw byte order.
    pub const fn zcash_previous_hash_le(&self) -> [u8; 32] {
        self.zcash_previous_hash_le
    }

    /// Returns the Wcash coinbase transaction ID in raw byte order.
    pub const fn wcash_coinbase_txid_le(&self) -> [u8; 32] {
        self.wcash_coinbase_txid_le
    }

    /// Returns the Zcash coinbase transaction ID in raw byte order.
    pub const fn zcash_coinbase_txid_le(&self) -> [u8; 32] {
        self.zcash_coinbase_txid_le
    }

    /// Returns the Wcash network target in little-endian numeric byte order.
    pub const fn wcash_target_le(&self) -> [u8; 32] {
        self.wcash_target_le
    }

    /// Returns the Zcash network target in little-endian numeric byte order.
    pub const fn zcash_target_le(&self) -> [u8; 32] {
        self.zcash_target_le
    }

    /// Returns the candidate Wcash height.
    pub const fn wcash_height(&self) -> u32 {
        self.wcash_height
    }

    /// Returns the candidate Zcash height.
    pub const fn zcash_height(&self) -> u32 {
        self.zcash_height
    }

    /// Returns the validated total Wcash coinbase value in zatoshis.
    ///
    /// This value is recipient-authenticated only when indicated by
    /// [`Self::wcash_payout_verification`].
    pub const fn wcash_reward_zatoshis(&self) -> u64 {
        self.wcash_reward_zatoshis
    }

    /// Returns the validated Zcash payout value in zatoshis.
    pub const fn zcash_reward_zatoshis(&self) -> u64 {
        self.zcash_reward_zatoshis
    }

    /// Returns the required Wcash coinbase maturity depth.
    pub const fn wcash_maturity_confirmations(&self) -> u32 {
        self.wcash_maturity_confirmations
    }

    /// Returns the required Zcash coinbase maturity depth.
    pub const fn zcash_maturity_confirmations(&self) -> u32 {
        self.zcash_maturity_confirmations
    }

    /// Returns the generation maximum age in milliseconds.
    pub const fn max_age_milliseconds(&self) -> u32 {
        self.max_age_milliseconds
    }

    /// Returns how strongly the configured Wcash reward recipient was authenticated.
    pub const fn wcash_payout_verification(&self) -> NativeWcashPayoutVerification {
        self.wcash_payout_verification
    }

    /// Returns the domain-separated configured Wcash reward-recipient commitment.
    pub const fn wcash_payout_commitment(&self) -> [u8; 32] {
        self.wcash_payout_commitment
    }

    /// Returns the domain-separated configured Zcash reward-recipient commitment.
    pub const fn zcash_payout_commitment(&self) -> [u8; 32] {
        self.zcash_payout_commitment
    }
}

impl NativePreparedJob {
    pub(crate) fn zcash_winner_snapshot(&self) -> NativeZcashWinnerSnapshot {
        NativeZcashWinnerSnapshot {
            header_input: *self.job.parent_header_input(),
            target: self.parent_target,
            parent_proposal: self.parent_proposal.clone(),
            proposal_bytes: self.proposal_bytes.len(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn from_template(
        child_block_hash: [u8; 32],
        child_target: Target,
        auxiliary_nonce: u32,
        template: BlockTemplateResponse,
        expected_parent_payout_address: &ZcashAddress,
        parent_network: NativeZcashNetwork,
        expected_parent_network: &Network,
        parent_rules: ParentCoinbaseRules,
    ) -> Result<Self, MinerError> {
        if template.version != 4 {
            return Err(MinerError::InvalidParentTemplate(format!(
                "unsupported parent header version {}",
                template.version
            )));
        }
        if template.height == 0 {
            return Err(MinerError::InvalidParentTemplate(
                "parent template height is zero".to_string(),
            ));
        }

        let previous_block_hash: block::Hash =
            parse_template_hex(&template.previous_block_hash, "previousblockhash")?;
        let declared_block_commitments: ChainHistoryBlockTxAuthCommitmentHash =
            parse_template_hex(&template.block_commitments_hash, "blockcommitmentshash")?;
        let declared_merkle: block::merkle::Root = parse_template_hex(
            &template.default_roots.merkle_root,
            "defaultroots.merkleroot",
        )?;
        let chain_history_root: ChainHistoryMmrRootHash = parse_template_hex(
            &template.default_roots.chain_history_root,
            "defaultroots.chainhistoryroot",
        )?;
        let declared_auth: AuthDataRoot = parse_template_hex(
            &template.default_roots.auth_data_root,
            "defaultroots.authdataroot",
        )?;
        let declared_default_commitments: ChainHistoryBlockTxAuthCommitmentHash =
            parse_template_hex(
                &template.default_roots.block_commitments_hash,
                "defaultroots.blockcommitmentshash",
            )?;
        let bits: CompactDifficulty = parse_template_hex(&template.bits, "bits")?;
        let expanded_target: ExpandedDifficulty = parse_template_hex(&template.target, "target")?;
        if bits.to_expanded() != Some(expanded_target) {
            return Err(MinerError::InvalidParentTemplate(
                "compact bits and expanded target describe different difficulties".to_string(),
            ));
        }

        let mut transactions = Vec::with_capacity(template.transactions.len() + 1);
        let coinbase = decode_template_coinbase(&template.coinbase_txn)?;
        validate_parent_coinbase_network_upgrade(
            &coinbase,
            template.height,
            expected_parent_network,
            "parent template coinbase",
        )?;
        if !matches!(coinbase.inputs().first(), Some(wcash_zec_parent_nu8::chain::transparent::Input::Coinbase { height, .. }) if height.0 == template.height)
        {
            return Err(MinerError::InvalidParentTemplate(
                "parent coinbase height differs from its template height".to_string(),
            ));
        }
        let expected_upgrade =
            NetworkUpgrade::current(expected_parent_network, Height(template.height));
        if expected_upgrade >= NetworkUpgrade::Nu8
            && parent_rules != ParentCoinbaseRules::LegacyAndNu7AndNu8
        {
            return Err(MinerError::InvalidParentTemplate(
                "NU8 parent work is not authorized by the candidate Wcash parent-proof rules"
                    .to_string(),
            ));
        }
        if expected_upgrade >= NetworkUpgrade::Nu7 && parent_rules == ParentCoinbaseRules::Legacy {
            return Err(MinerError::InvalidParentTemplate(
                "NU7 parent work is not authorized by the candidate Wcash parent-proof rules"
                    .to_string(),
            ));
        }
        if let Some(context) = &template.parent_context {
            validate_parent_context(context, previous_block_hash, template.height)?;
        } else if expected_upgrade >= NetworkUpgrade::Nu7 {
            return Err(MinerError::InvalidParentTemplate(
                "NU7 parent template omitted its exact parent context".to_string(),
            ));
        }
        let miner_fees = validate_template_fees(&template, expected_parent_network)?;
        let coinbase_bytes = coinbase.zcash_serialize_to_vec()?;
        let (recovered_parent_payout, matching_parent_outputs) =
            wcash_zec_parent_nu8::recover_coinbase_payout(
                &coinbase,
                expected_parent_payout_address,
            )
            .ok_or_else(|| {
                MinerError::InvalidParentTemplate(
                    "parent coinbase payout outputs do not match the configured address"
                        .to_string(),
                )
            })?;
        validate_parent_miner_payout_with_context(
            recovered_parent_payout,
            matching_parent_outputs,
            template.height,
            expected_parent_network,
            "parent template coinbase",
            template.parent_context.as_ref(),
            miner_fees,
        )?;
        validate_parent_transparent_recipients(
            &coinbase.outputs(),
            expected_parent_payout_address,
            template.height,
            expected_parent_network,
            template.parent_context.as_ref(),
        )?;
        let coinbase_inputs = coinbase.inputs();
        let miner_data = coinbase_inputs
            .first()
            .and_then(|input| input.miner_data())
            .ok_or_else(|| {
                MinerError::InvalidParentTemplate("coinbase miner data is missing".to_string())
            })?;
        let commitment = validate_miner_data_commitment(miner_data, child_block_hash, &[], 0)?;
        if commitment.nonce() != auxiliary_nonce {
            return Err(MinerError::InvalidParentTemplate(format!(
                "coinbase commits auxiliary nonce {}, requested {auxiliary_nonce}",
                commitment.nonce()
            )));
        }
        transactions.push(Arc::new(coinbase));

        for (index, tx_template) in template.transactions.iter().enumerate() {
            let transaction_bytes = decode_template_bytes(
                &tx_template.data,
                "transactions[].data",
                PARENT_BLOCK_LIMIT,
            )?;
            let transaction: Transaction = transaction_bytes
                .as_slice()
                .zcash_deserialize_into()
                .map_err(|error| {
                    MinerError::InvalidParentTemplate(format!(
                        "invalid transaction {index}: {error}"
                    ))
                })?;
            if transaction.zcash_serialize_to_vec()? != transaction_bytes {
                return Err(MinerError::InvalidParentTemplate(format!(
                    "transaction {index} is not canonically serialized"
                )));
            }
            let declared_hash: TransactionHash =
                parse_template_hex(&tx_template.hash, "transactions[].hash")?;
            if transaction.hash() != declared_hash {
                return Err(MinerError::InvalidParentTemplate(format!(
                    "transaction {index} txid mismatch"
                )));
            }
            let declared_auth: AuthDigest =
                parse_template_hex(&tx_template.auth_digest, "transactions[].authdigest")?;
            if transaction.auth_digest().unwrap_or(AUTH_DIGEST_PLACEHOLDER) != declared_auth {
                return Err(MinerError::InvalidParentTemplate(format!(
                    "transaction {index} auth digest mismatch"
                )));
            }
            transactions.push(Arc::new(transaction));
        }

        let computed_merkle: block::merkle::Root = transactions.iter().collect();
        if computed_merkle != declared_merkle {
            return Err(MinerError::InvalidParentTemplate(
                "computed transaction Merkle root differs from defaultroots".to_string(),
            ));
        }
        let computed_auth: AuthDataRoot = transactions.iter().collect();
        if computed_auth != declared_auth {
            return Err(MinerError::InvalidParentTemplate(
                "computed authorization-data root differs from defaultroots".to_string(),
            ));
        }
        let computed_commitments = ChainHistoryBlockTxAuthCommitmentHash::from_commitments(
            &chain_history_root,
            &computed_auth,
        );
        if computed_commitments != declared_default_commitments
            || computed_commitments != declared_block_commitments
        {
            return Err(MinerError::InvalidParentTemplate(
                "computed hashBlockCommitments differs from the template header".to_string(),
            ));
        }

        let header = Header {
            version: template.version,
            previous_block_hash,
            merkle_root: computed_merkle,
            commitment_bytes: <[u8; 32]>::from(computed_commitments).into(),
            time: DateTime32::from(template.cur_time).into(),
            difficulty_threshold: bits,
            nonce: [0; 32].into(),
            solution: Solution::Common([0; EQUIHASH_SOLUTION_BYTES]),
        };
        let parent_proposal = Block {
            header: Arc::new(header),
            transactions,
        };
        let proposal_bytes = parent_proposal.zcash_serialize_to_vec()?;
        if proposal_bytes.len() > PARENT_BLOCK_LIMIT {
            return Err(MinerError::InvalidParentTemplate(format!(
                "proposal is {} bytes, maximum is {PARENT_BLOCK_LIMIT}",
                proposal_bytes.len()
            )));
        }

        let header_bytes = parent_proposal.header.zcash_serialize_to_vec()?;
        let parent_header_input: [u8; HEADER_INPUT_BYTES] = header_bytes
            .get(..HEADER_INPUT_BYTES)
            .ok_or_else(|| {
                MinerError::InvalidParentTemplate("serialized header is truncated".to_string())
            })?
            .try_into()
            .map_err(|_| {
                MinerError::InvalidParentTemplate("serialized header is truncated".to_string())
            })?;

        let txids = parent_proposal
            .transactions
            .iter()
            .map(|transaction| transaction.hash().0)
            .collect::<Vec<_>>();
        let auth_digests = parent_proposal
            .transactions
            .iter()
            .map(|transaction| {
                transaction
                    .auth_digest()
                    .unwrap_or(AUTH_DIGEST_PLACEHOLDER)
                    .0
            })
            .collect::<Vec<_>>();
        let parent_merkle_branch = sha256d_branch(&txids)?;
        if sha256d_merkle_root(txids[0], &parent_merkle_branch, 0)? != computed_merkle.0 {
            return Err(MinerError::InvalidParentTemplate(
                "generated coinbase transaction branch is inconsistent".to_string(),
            ));
        }
        let auth_data_branch = auth_data_branch(&auth_digests)?;

        let chain_history_root: [u8; 32] = chain_history_root.into();
        let job = PreparedJob::from_live_template_with_parent_rules(
            child_block_hash,
            child_target,
            coinbase_bytes,
            parent_header_input,
            parent_merkle_branch,
            auth_data_branch,
            chain_history_root,
            auxiliary_nonce,
            parent_rules,
        )?;

        let mut parent_target = expanded_target.bytes_in_display_order();
        parent_target.reverse();
        let parent_target = Target::from_le_bytes(parent_target)?;
        let parent_tip_display = template.previous_block_hash;
        let parent_height = template.height;

        Ok(Self {
            job,
            parent_proposal,
            proposal_bytes,
            parent_network,
            parent_target,
            parent_tip_display,
            parent_height,
            parent_reward_zatoshis: recovered_parent_payout,
            parent_context: template.parent_context,
        })
    }

    /// Returns the solver-facing job shared by the local harness and ZIP-301 frontend.
    pub const fn job(&self) -> &PreparedJob {
        &self.job
    }

    /// Returns the exact proposal bytes accepted before this job was issued.
    pub fn proposal_bytes(&self) -> &[u8] {
        &self.proposal_bytes
    }

    /// Returns the standard Zcash network profile bound to this prepared job.
    pub const fn parent_network(&self) -> NativeZcashNetwork {
        self.parent_network
    }

    /// Returns the Zcash network target authenticated by the parent template.
    pub const fn parent_target(&self) -> Target {
        self.parent_target
    }

    pub(crate) fn predecessor_tip(&self) -> Result<NativeChainTip, MinerError> {
        Ok(NativeChainTip {
            block_hash_le: self.parent_proposal.header.previous_block_hash.0,
            height: self.parent_height.checked_sub(1).ok_or_else(|| {
                MinerError::InvalidParentTemplate("parent height must be positive".to_string())
            })?,
        })
    }

    /// Returns the parent predecessor hash in conventional display order.
    pub fn parent_tip_display(&self) -> &str {
        &self.parent_tip_display
    }

    /// Returns the candidate parent height.
    pub const fn parent_height(&self) -> u32 {
        self.parent_height
    }

    /// Returns the validated parent payout value in zatoshis.
    pub const fn parent_reward_zatoshis(&self) -> u64 {
        self.parent_reward_zatoshis
    }

    pub(crate) fn generation_descriptor(
        &self,
        wcash_previous_hash_le: [u8; 32],
        wcash_coinbase_txid_le: [u8; 32],
        wcash_height: u32,
        wcash_reward_zatoshis: u64,
        wcash_payout_verification: NativeWcashPayoutVerification,
        payout_commitments: NativePayoutCommitments,
    ) -> NativeGenerationDescriptor {
        NativeGenerationDescriptor::from_validated_parts(
            &self.job,
            self.parent_target,
            self.parent_height,
            self.parent_reward_zatoshis,
            wcash_previous_hash_le,
            wcash_coinbase_txid_le,
            wcash_height,
            wcash_reward_zatoshis,
            wcash_payout_verification,
            payout_commitments.wcash,
            payout_commitments.zcash,
        )
    }

    /// Validates one share and independently classifies Wcash and Zcash winners.
    pub fn validate_share(
        &self,
        nonce: &[u8],
        solution: &[u8],
        share_target: Target,
    ) -> Result<ValidatedNativeShare, MinerError> {
        let header_time: [u8; 4] = self.job.parent_header_input()[100..104]
            .try_into()
            .expect("the fixed parent header input contains four time bytes");
        self.validate_submitted_share(header_time, nonce, solution, share_target)
    }

    /// Validates one externally submitted share against the exact frozen header time.
    ///
    /// The time check happens before Equihash verification. The returned value retains every raw
    /// proof field needed to derive a stable durable share identity in another crate.
    pub fn validate_submitted_share(
        &self,
        header_time: [u8; 4],
        nonce: &[u8],
        solution: &[u8],
        share_target: Target,
    ) -> Result<ValidatedNativeShare, MinerError> {
        if header_time != self.job.parent_header_input()[100..104] {
            return Err(MinerError::SubmittedTimeMismatch);
        }
        let nonce: [u8; 32] = nonce
            .try_into()
            .map_err(|_| MinerError::InvalidNonceLength(nonce.len()))?;
        let solution: [u8; EQUIHASH_SOLUTION_BYTES] = solution
            .try_into()
            .map_err(|_| MinerError::InvalidSolutionLength(solution.len()))?;
        let header = self.job.parent_header(&nonce, &solution)?;
        let work = header.validate_work(share_target)?;
        let hash = work.block_hash();
        let hash_bytes = hash.into_le_bytes();

        let wcash_candidate = self
            .job
            .required_target()
            .is_met_by_le_hash(hash_bytes)
            .then(|| self.job.finalize(&nonce, &solution))
            .transpose()?;
        let parent_block = self
            .parent_target
            .is_met_by_le_hash(hash_bytes)
            .then(|| self.solved_parent_block(&nonce, &solution))
            .transpose()?;

        Ok(ValidatedNativeShare {
            job_id: self.job.job_id_bytes(),
            header_time,
            nonce,
            solution: Box::new(solution),
            parent_block_hash: hash,
            accepted_target: share_target,
            wcash_candidate,
            parent_block,
        })
    }

    fn solved_parent_block(&self, nonce: &[u8], solution: &[u8]) -> Result<Vec<u8>, MinerError> {
        let nonce: [u8; 32] = nonce
            .try_into()
            .map_err(|_| MinerError::InvalidNonceLength(nonce.len()))?;
        let solution: [u8; EQUIHASH_SOLUTION_BYTES] = solution
            .try_into()
            .map_err(|_| MinerError::InvalidSolutionLength(solution.len()))?;
        let mut block = self.parent_proposal.clone();
        let mut header = *block.header.as_ref();
        header.nonce = nonce.into();
        header.solution = Solution::Common(solution);
        block.header = Arc::new(header);
        let bytes = block.zcash_serialize_to_vec()?;
        if bytes.len() != self.proposal_bytes.len() {
            return Err(MinerError::InvalidParentTemplate(
                "solved parent serialization changed the proposal size".to_string(),
            ));
        }
        Ok(bytes)
    }
}

/// A valid pool share, classified against both independent network targets.
#[derive(Clone)]
pub struct ValidatedNativeShare {
    job_id: [u8; 32],
    header_time: [u8; 4],
    nonce: [u8; 32],
    solution: Box<[u8; EQUIHASH_SOLUTION_BYTES]>,
    parent_block_hash: ParentBlockHash,
    accepted_target: Target,
    wcash_candidate: Option<SolvedAuxPow>,
    parent_block: Option<Vec<u8>>,
}

impl fmt::Debug for ValidatedNativeShare {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValidatedNativeShare")
            .field("job_id", &hex::encode(self.job_id))
            .field("header_time", &self.header_time)
            .field("nonce", &"[REDACTED 32 bytes]")
            .field("solution", &"[REDACTED 1344 bytes]")
            .field("parent_block_hash", &self.parent_block_hash)
            .field("accepted_target", &self.accepted_target)
            .field("wcash_candidate", &self.wcash_candidate.is_some())
            .field("parent_block", &self.parent_block.is_some())
            .finish()
    }
}

impl ValidatedNativeShare {
    /// Returns the exact frozen generation that validated this share.
    pub const fn job_id(&self) -> [u8; 32] {
        self.job_id
    }

    /// Returns the exact four little-endian header-time bytes submitted by the miner.
    pub const fn header_time(&self) -> [u8; 4] {
        self.header_time
    }

    /// Returns the exact full Equihash nonce submitted by the miner.
    pub const fn nonce(&self) -> &[u8; 32] {
        &self.nonce
    }

    /// Returns the exact raw Equihash `(200, 9)` solution without its CompactSize prefix.
    pub const fn solution(&self) -> &[u8; EQUIHASH_SOLUTION_BYTES] {
        &self.solution
    }

    /// Returns the verified parent header hash.
    pub const fn parent_block_hash(&self) -> ParentBlockHash {
        self.parent_block_hash
    }

    /// Returns the exact fixed share target used to accept this work.
    pub const fn accepted_target(&self) -> Target {
        self.accepted_target
    }

    /// Returns a Wcash AuxPoW candidate only when the child target was met.
    pub const fn wcash_candidate(&self) -> Option<&SolvedAuxPow> {
        self.wcash_candidate.as_ref()
    }

    /// Returns exact parent block bytes only when the Zcash target was met.
    pub fn parent_block(&self) -> Option<&[u8]> {
        self.parent_block.as_deref()
    }
}

/// Result of broadcasting one Zcash parent winner.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParentSubmissionReport {
    outcomes: Vec<ParentNodeOutcome>,
    relay_outcomes: Vec<ParentRelayOutcome>,
    pinned_delivery_admitted: bool,
}

impl ParentSubmissionReport {
    /// Returns every unique node outcome.
    pub fn outcomes(&self) -> &[ParentNodeOutcome] {
        &self.outcomes
    }

    /// Returns true when at least one node confirmed the exact best-chain block.
    pub fn is_confirmed(&self) -> bool {
        self.outcomes
            .iter()
            .any(|outcome| matches!(outcome, ParentNodeOutcome::Accepted { .. }))
    }

    /// Returns true when every configured standard broadcast node accepted or
    /// already knew the exact block bytes.
    pub fn relays_succeeded(&self) -> bool {
        self.relay_outcomes
            .iter()
            .all(|outcome| matches!(outcome, ParentRelayOutcome::Delivered { .. }))
    }

    /// Canonical status alone does not establish gossip admission. A successful
    /// submit response from a confirming pinned node or every configured relay
    /// is required. Neither result proves independent P2P receipt.
    pub(crate) fn delivery_admitted(&self) -> bool {
        self.pinned_delivery_admitted
            || (!self.relay_outcomes.is_empty() && self.relays_succeeded())
    }

    /// Returns the standard broadcast-only node outcomes.
    pub fn relay_outcomes(&self) -> &[ParentRelayOutcome] {
        &self.relay_outcomes
    }

    /// All pinned nodes independently retained this exact valid noncanonical
    /// block. This is healthy outbox monitoring, never confirmation evidence.
    pub(crate) fn is_known_side_chain(&self) -> bool {
        !self.outcomes.is_empty()
            && self
                .outcomes
                .iter()
                .all(|outcome| matches!(outcome, ParentNodeOutcome::KnownSideChain { .. }))
    }
}

/// Result from a standard Zebra endpoint that broadcasts blocks and provides
/// an independent exact-tip delivery fence, never template selection or
/// proposal validation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParentRelayOutcome {
    /// The node accepted or already knew the block and confirmed it on its
    /// best chain.
    Delivered {
        /// Credential-free endpoint label.
        endpoint: String,
    },
    /// The node returned a standard submitblock rejection reason.
    Rejected {
        /// Credential-free endpoint label.
        endpoint: String,
        /// Node-provided rejection reason.
        reason: String,
    },
    /// The node could not be reached.
    Unavailable {
        /// Credential-free endpoint label.
        endpoint: String,
        /// Sanitized transport failure.
        reason: String,
    },
    /// The node returned a malformed or permanently incompatible response.
    InvalidResponse {
        /// Credential-free endpoint label.
        endpoint: String,
    },
}

/// Per-node outcome for a parent winner broadcast.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParentNodeOutcome {
    /// Node accepted and confirmed the exact block at the expected height.
    Accepted {
        /// Credential-free endpoint label.
        endpoint: String,
    },
    /// The exact hash and height are committed to a noncanonical chain.
    /// This candidate receives no reward and remains independently monitored.
    KnownSideChain {
        /// Credential-free endpoint label.
        endpoint: String,
    },
    /// Node accepted the RPC call but had not confirmed the block yet.
    Unconfirmed {
        /// Credential-free endpoint label.
        endpoint: String,
    },
    /// Node explicitly rejected the block.
    Rejected {
        /// Credential-free endpoint label.
        endpoint: String,
        /// Node-provided rejection reason.
        reason: String,
    },
    /// Node could not be reached because of a transient dependency failure.
    Unavailable {
        /// Credential-free endpoint label.
        endpoint: String,
        /// Sanitized failure reason.
        reason: String,
    },
    /// Node returned a permanent RPC or response-shape failure rather than an
    /// authoritative block verdict.
    InvalidResponse {
        /// Credential-free endpoint label.
        endpoint: String,
    },
}

fn sha256d_branch(leaves: &[[u8; 32]]) -> Result<Vec<[u8; 32]>, MinerError> {
    if leaves.is_empty() {
        return Err(MinerError::InvalidParentTemplate(
            "parent block has no transactions".to_string(),
        ));
    }
    let mut level = leaves.to_vec();
    let mut branch = Vec::new();
    let mut index = 0usize;
    while level.len() > 1 {
        if level.len() % 2 == 1 {
            let last = *level.last().expect("nonempty level");
            level.push(last);
        }
        branch.push(level[index ^ 1]);
        level = level
            .chunks_exact(2)
            .map(|pair| sha256d_pair(&pair[0], &pair[1]))
            .collect();
        index /= 2;
    }
    Ok(branch)
}

fn auth_data_branch(leaves: &[[u8; 32]]) -> Result<Vec<[u8; 32]>, MinerError> {
    if leaves.is_empty() {
        return Err(MinerError::InvalidParentTemplate(
            "parent block has no authorization digests".to_string(),
        ));
    }
    let mut level = leaves.to_vec();
    level.resize(level.len().next_power_of_two(), [0; 32]);
    let mut branch = Vec::new();
    let mut index = 0usize;
    while level.len() > 1 {
        branch.push(level[index ^ 1]);
        level = level
            .chunks_exact(2)
            .map(|pair| auth_data_hash(&pair[0], &pair[1]))
            .collect();
        index /= 2;
    }
    Ok(branch)
}

fn sha256d_pair(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut first = Sha256::new();
    first.update(left);
    first.update(right);
    Sha256::digest(first.finalize()).into()
}

fn auth_data_hash(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    blake2b_simd::Params::new()
        .hash_length(32)
        .personal(b"ZcashAuthDatHash")
        .to_state()
        .update(left)
        .update(right)
        .finalize()
        .as_bytes()
        .try_into()
        .expect("BLAKE2b output length is fixed at 32 bytes")
}

fn display_hex(mut raw: [u8; 32]) -> String {
    raw.reverse();
    hex::encode(raw)
}

fn parent_confirmation_depth_on_node(
    node: &ZebraRpcClient,
    height: u32,
    expected_hash: &str,
) -> Result<Option<u32>, MinerError> {
    let response = node.call("getblockheader", json!([expected_hash, true]));
    classify_parent_header_response(response, height, expected_hash)
}

fn classify_parent_header_response(
    response: Result<ParentBlockHeaderStatus, MinerError>,
    expected_height: u32,
    expected_hash: &str,
) -> Result<Option<u32>, MinerError> {
    match response {
        // Zcash uses -5 (InvalidAddressOrKey) when an exact block hash is not
        // available on the queried chain. This is an authoritative maturity
        // veto, not a transport failure that another node can override.
        Err(MinerError::RpcError { code: Some(-5), .. }) => Ok(None),
        Err(error) => Err(error),
        Ok(status) => validate_parent_header_status(status, expected_height, expected_hash),
    }
}

fn validate_parent_header_status(
    status: ParentBlockHeaderStatus,
    expected_height: u32,
    expected_hash: &str,
) -> Result<Option<u32>, MinerError> {
    if !status.hash.eq_ignore_ascii_case(expected_hash) {
        return Err(MinerError::RpcProtocol(
            "getblockheader returned a different parent block hash".to_string(),
        ));
    }
    if status.height != expected_height {
        return Err(MinerError::RpcProtocol(format!(
            "getblockheader returned parent height {}, expected {expected_height}",
            status.height
        )));
    }
    if status.confirmations <= 0 {
        return Ok(None);
    }
    u32::try_from(status.confirmations)
        .map(Some)
        .map_err(|_| MinerError::RpcProtocol("parent confirmation depth exceeds u32".to_string()))
}

fn strict_parent_confirmation_depth(
    checks: impl IntoIterator<Item = Result<Option<u32>, MinerError>>,
) -> Result<Option<u32>, MinerError> {
    let successful = checks.into_iter().collect::<Result<Vec<_>, _>>()?;
    conservative_parent_confirmation_depth(successful.into_iter().map(Ok))
}

fn conservative_parent_confirmation_depth(
    checks: impl IntoIterator<Item = Result<Option<u32>, MinerError>>,
) -> Result<Option<u32>, MinerError> {
    let mut conservative_depth = None;
    let mut unavailable = None;
    for check in checks {
        match check {
            Ok(None) => return Ok(None),
            Ok(Some(depth)) => {
                conservative_depth =
                    Some(conservative_depth.map_or(depth, |current: u32| current.min(depth)));
            }
            Err(error) if is_transient_parent_rpc_failure(&error) => unavailable = Some(error),
            Err(error) => return Err(error),
        }
    }

    conservative_depth.map(Some).ok_or_else(|| {
        unavailable.unwrap_or_else(|| {
            MinerError::RpcProtocol(
                "no pinned parent node could report winner confirmation depth".to_string(),
            )
        })
    })
}

fn is_transient_parent_rpc_failure(error: &MinerError) -> bool {
    matches!(error, MinerError::RpcTransport(_) | MinerError::Io(_))
}

/// A lagging or unavailable sibling must not withhold bytes from this node.
/// Its own exact chain fences delivery; only the later all-node observation
/// can authorize accounting. Competing evidence does not prove block retention.
fn pool_parent_recipient_is_eligible(
    node: &ZebraRpcClient,
    height: u32,
    expected_hash_le: [u8; 32],
    previous_hash_le: [u8; 32],
    canonical_depth_limit: Option<u32>,
) -> Result<bool, MinerError> {
    let before = native_chain_tip_on_node(node)?;
    if canonical_depth_limit.is_none()
        && height.checked_sub(1) == Some(before.height)
        && before.block_hash_le == previous_hash_le
    {
        return Ok(true);
    }
    let Some(depth) = before
        .height
        .checked_sub(height)
        .and_then(|depth| depth.checked_add(1))
    else {
        return Ok(false);
    };
    if canonical_depth_limit.is_some_and(|limit| depth >= limit) {
        return Ok(false);
    }
    if before.height == height {
        return Ok(before.block_hash_le == expected_hash_le);
    }
    let canonical_hash: String = node.call("getblockhash", json!([height]))?;
    let canonical_hash: block::Hash =
        parse_template_hex(&canonical_hash, "Zcash canonical winner hash")?;
    if native_chain_tip_on_node(node)? != before {
        return Err(MinerError::WinnerSubmissionDeferred { chain: "Zcash" });
    }
    Ok(canonical_hash.0 == expected_hash_le)
}

fn parent_recipient_error(node: &ZebraRpcClient, error: MinerError) -> ParentNodeOutcome {
    match error {
        MinerError::NetworkIdentityMismatch { .. }
        | MinerError::RpcProtocol(_)
        | MinerError::RpcResponseTooLarge(_)
        | MinerError::RpcConfiguration(_) => ParentNodeOutcome::InvalidResponse {
            endpoint: node.label().to_string(),
        },
        error => ParentNodeOutcome::Unavailable {
            endpoint: node.label().to_string(),
            reason: error.to_string(),
        },
    }
}

fn submit_parent_to_node(
    node: &ZebraRpcClient,
    block_bytes: &[u8],
    height: u32,
    expected_hash: &str,
    mut timing: Option<ZecRecipientTiming>,
) -> (ParentNodeOutcome, bool) {
    let submission = node.call_value("submitblock", json!([hex::encode(block_bytes)]));
    if let Some(timing) = timing.as_mut() {
        timing.submitted(&submission);
    }
    let admitted = matches!(&submission, Ok(Value::Null))
        || matches!(&submission, Ok(Value::String(reason)) if reason.eq_ignore_ascii_case("duplicate"));
    let outcome = classify_parent_submission_on_node(node, height, expected_hash, submission);
    let admitted = admitted && matches!(outcome, ParentNodeOutcome::Accepted { .. });
    if let Some(timing) = timing {
        timing.completed(parent_outcome_class(&outcome));
    }
    (outcome, admitted)
}

fn parent_outcome_class(outcome: &ParentNodeOutcome) -> &'static str {
    match outcome {
        ParentNodeOutcome::Accepted { .. } => "best_chain",
        ParentNodeOutcome::KnownSideChain { .. } => "side_chain",
        ParentNodeOutcome::Unconfirmed { .. } => "unconfirmed",
        ParentNodeOutcome::Rejected { .. } => "rejected",
        ParentNodeOutcome::Unavailable { .. } => "unavailable",
        ParentNodeOutcome::InvalidResponse { .. } => "invalid_response",
    }
}

fn parent_relay_outcome_class(outcome: &ParentRelayOutcome) -> &'static str {
    match outcome {
        ParentRelayOutcome::Delivered { .. } => "best_chain",
        ParentRelayOutcome::Rejected { .. } => "rejected",
        ParentRelayOutcome::Unavailable { .. } => "unavailable",
        ParentRelayOutcome::InvalidResponse { .. } => "invalid_response",
    }
}

fn classify_parent_submission_on_node(
    node: &ZebraRpcClient,
    height: u32,
    expected_hash: &str,
    submission: Result<Value, MinerError>,
) -> ParentNodeOutcome {
    match parent_confirmation_depth_on_node(node, height, expected_hash) {
        Ok(Some(_)) => {
            return ParentNodeOutcome::Accepted {
                endpoint: node.label().to_string(),
            }
        }
        Ok(None) => {}
        Err(error) if is_transient_parent_rpc_failure(&error) => {
            return ParentNodeOutcome::Unavailable {
                endpoint: node.label().to_string(),
                reason: error.to_string(),
            }
        }
        Err(_) => {
            return ParentNodeOutcome::InvalidResponse {
                endpoint: node.label().to_string(),
            }
        }
    }
    match submission {
        Ok(Value::Null) => exact_noncanonical_parent_outcome(node, height, expected_hash),
        Ok(Value::String(reason)) if submitblock_reason_is_inconclusive(&reason) => {
            exact_noncanonical_parent_outcome(node, height, expected_hash)
        }
        Ok(Value::String(reason)) => ParentNodeOutcome::Rejected {
            endpoint: node.label().to_string(),
            reason,
        },
        Ok(_) => ParentNodeOutcome::InvalidResponse {
            endpoint: node.label().to_string(),
        },
        Err(
            MinerError::RpcProtocol(_)
            | MinerError::RpcResponseTooLarge(_)
            | MinerError::RpcConfiguration(_),
        ) => ParentNodeOutcome::InvalidResponse {
            endpoint: node.label().to_string(),
        },
        Err(error) => ParentNodeOutcome::Unavailable {
            endpoint: node.label().to_string(),
            reason: error.to_string(),
        },
    }
}

fn submit_parent_to_broadcast_node(
    node: &ZebraRpcClient,
    block_bytes: &[u8],
    height: u32,
    expected_hash: &str,
    mut timing: Option<ZecRecipientTiming>,
) -> ParentRelayOutcome {
    let endpoint = node.label().to_string();
    let submission = node.call_value("submitblock", json!([hex::encode(block_bytes)]));
    if let Some(timing) = timing.as_mut() {
        timing.submitted(&submission);
    }
    let mut outcome = classify_parent_broadcast_response(endpoint.clone(), submission);
    if matches!(outcome, ParentRelayOutcome::Delivered { .. }) {
        outcome = match parent_confirmation_depth_on_node(node, height, expected_hash) {
            Ok(Some(_)) => ParentRelayOutcome::Delivered { endpoint },
            Ok(None) => ParentRelayOutcome::Unavailable {
                endpoint,
                reason: "submitted block is not yet confirmed on the relay best chain".to_string(),
            },
            Err(error) if is_transient_parent_rpc_failure(&error) => {
                ParentRelayOutcome::Unavailable {
                    endpoint,
                    reason: error.to_string(),
                }
            }
            Err(_) => ParentRelayOutcome::InvalidResponse { endpoint },
        };
    }
    if let Some(timing) = timing {
        timing.completed(parent_relay_outcome_class(&outcome));
    }
    outcome
}

fn classify_parent_broadcast_response(
    endpoint: String,
    response: Result<Value, MinerError>,
) -> ParentRelayOutcome {
    match response {
        Ok(Value::Null) => ParentRelayOutcome::Delivered { endpoint },
        Ok(Value::String(reason)) if reason.eq_ignore_ascii_case("duplicate") => {
            ParentRelayOutcome::Delivered { endpoint }
        }
        Ok(Value::String(reason)) => ParentRelayOutcome::Rejected { endpoint, reason },
        Ok(_) => ParentRelayOutcome::InvalidResponse { endpoint },
        Err(
            MinerError::RpcProtocol(_)
            | MinerError::RpcResponseTooLarge(_)
            | MinerError::RpcConfiguration(_),
        ) => ParentRelayOutcome::InvalidResponse { endpoint },
        Err(error) => ParentRelayOutcome::Unavailable {
            endpoint,
            reason: error.to_string(),
        },
    }
}

fn exact_noncanonical_parent_outcome(
    node: &ZebraRpcClient,
    height: u32,
    expected_hash: &str,
) -> ParentNodeOutcome {
    let membership = node
        .call("getblockstatus", json!([expected_hash]))
        .and_then(|status| validate_parent_block_status(status, height, expected_hash));
    let endpoint = node.label().to_string();
    match membership {
        Ok(ParentCommittedMembership::BestChain) => ParentNodeOutcome::Accepted { endpoint },
        Ok(ParentCommittedMembership::SideChain) => ParentNodeOutcome::KnownSideChain { endpoint },
        Ok(ParentCommittedMembership::Unknown) => ParentNodeOutcome::Unconfirmed { endpoint },
        Err(error) if is_transient_parent_rpc_failure(&error) => ParentNodeOutcome::Unavailable {
            endpoint,
            reason: error.to_string(),
        },
        Err(_) => ParentNodeOutcome::InvalidResponse { endpoint },
    }
}

fn validate_parent_block_status(
    status: ParentBlockStatus,
    expected_height: u32,
    expected_hash: &str,
) -> Result<ParentCommittedMembership, MinerError> {
    let (hash, height, membership) = match status {
        ParentBlockStatus::BestChain {
            hash,
            height,
            confirmations,
        } => {
            if confirmations == 0 {
                return Err(MinerError::RpcProtocol(
                    "getblockstatus returned zero best-chain confirmations".to_string(),
                ));
            }
            (hash, height, ParentCommittedMembership::BestChain)
        }
        ParentBlockStatus::SideChain { hash, height } => {
            (hash, height, ParentCommittedMembership::SideChain)
        }
        ParentBlockStatus::Unknown {} => return Ok(ParentCommittedMembership::Unknown),
    };
    if !hash.eq_ignore_ascii_case(expected_hash) || height != expected_height {
        return Err(MinerError::RpcProtocol(
            "getblockstatus returned a different parent block hash or height".to_string(),
        ));
    }
    Ok(membership)
}

pub(crate) fn submitblock_reason_is_inconclusive(reason: &str) -> bool {
    matches!(
        reason,
        "duplicate" | "duplicate-inconclusive" | "inconclusive"
    )
}

fn decode_template_coinbase(template: &TransactionTemplate) -> Result<Transaction, MinerError> {
    let coinbase_bytes =
        decode_template_bytes(&template.data, "coinbasetxn.data", MAX_COINBASE_BYTES)?;
    let coinbase: Transaction =
        coinbase_bytes
            .as_slice()
            .zcash_deserialize_into()
            .map_err(|error| {
                MinerError::InvalidParentTemplate(format!("invalid coinbase bytes: {error}"))
            })?;
    if coinbase.zcash_serialize_to_vec()? != coinbase_bytes {
        return Err(MinerError::InvalidParentTemplate(
            "coinbasetxn is not canonically serialized".to_string(),
        ));
    }
    if !coinbase.is_coinbase() {
        return Err(MinerError::InvalidParentTemplate(
            "coinbasetxn is not a coinbase".to_string(),
        ));
    }
    if !matches!(coinbase.version(), 5 | 6) {
        return Err(MinerError::InvalidParentTemplate(
            "private merged templates require the v5/v6 coinbase carrier".to_string(),
        ));
    }
    let declared_hash: TransactionHash = parse_template_hex(&template.hash, "coinbasetxn.hash")?;
    if coinbase.hash() != declared_hash {
        return Err(MinerError::InvalidParentTemplate(
            "coinbase txid does not match coinbasetxn.hash".to_string(),
        ));
    }
    let auth_digest = coinbase.auth_digest().ok_or_else(|| {
        MinerError::InvalidParentTemplate(
            "parent coinbase must be a v5 or v6 transaction".to_string(),
        )
    })?;
    let declared_auth: AuthDigest =
        parse_template_hex(&template.auth_digest, "coinbasetxn.authdigest")?;
    if auth_digest != declared_auth {
        return Err(MinerError::InvalidParentTemplate(
            "coinbase auth digest does not match coinbasetxn.authdigest".to_string(),
        ));
    }
    Ok(coinbase)
}

#[cfg(test)]
fn validate_independent_parent_payout_template(
    prepared: &NativePreparedJob,
    validator_template: &BlockTemplateResponse,
    expected_address: &ZcashAddress,
    expected_parent_network: &Network,
    endpoint: &str,
) -> Result<(), MinerError> {
    if validator_template.version != 4 || validator_template.height != prepared.parent_height {
        return Err(MinerError::InvalidParentTemplate(format!(
            "independent payout template from {endpoint} has a different version or height"
        )));
    }
    let validator_previous: block::Hash = parse_template_hex(
        &validator_template.previous_block_hash,
        "independent payout template previousblockhash",
    )?;
    if validator_previous != prepared.parent_proposal.header.previous_block_hash {
        return Err(MinerError::InvalidParentTemplate(format!(
            "independent payout template from {endpoint} has a different predecessor"
        )));
    }

    let validator_coinbase = decode_template_coinbase(&validator_template.coinbase_txn)?;
    validate_parent_coinbase_network_upgrade(
        &validator_coinbase,
        validator_template.height,
        expected_parent_network,
        &format!("independent payout template from {endpoint}"),
    )?;
    let (validator_payout, matching_validator_outputs) =
        wcash_zec_parent_nu8::recover_coinbase_payout(
            &validator_coinbase,
            expected_address,
        )
        .ok_or_else(|| {
            MinerError::InvalidParentTemplate(format!(
                "independent payout template from {endpoint} has outputs that do not match the configured payout address"
            ))
        })?;
    validate_parent_miner_payout(
        validator_payout,
        matching_validator_outputs,
        validator_template.height,
        expected_parent_network,
        &format!("independent payout template from {endpoint}"),
    )?;
    let prepared_coinbase = prepared
        .parent_proposal
        .transactions
        .first()
        .ok_or_else(|| {
            MinerError::InvalidParentTemplate(
                "prepared parent proposal has no coinbase transaction".to_string(),
            )
        })?;
    validate_matching_non_payout_transparent_outputs(
        &prepared_coinbase.outputs(),
        &validator_coinbase.outputs(),
        expected_address,
        endpoint,
    )?;

    Ok(())
}

fn validate_parent_context(
    context: &ParentMiningContext,
    previous: block::Hash,
    height: u32,
) -> Result<(), MinerError> {
    let declared: block::Hash = parse_template_hex(
        &context.previous_block_hash,
        "wcashparentcontext.previousblockhash",
    )?;
    if context.version != 1
        || context.height != height
        || height == 0
        || declared != previous
        || context.previous_block_hash != previous.to_string()
    {
        return Err(MinerError::InvalidParentTemplate("parent context version, predecessor or candidate height does not match the exact template".to_string()));
    }
    wcash_zec_parent_nu8::chain::amount::Amount::<wcash_zec_parent_nu8::chain::amount::NonNegative>::try_from(
        context.parent_nsm_value_balance,
    )
    .map_err(|_| {
        MinerError::InvalidParentTemplate(
            "parent NSM value balance is outside its consensus amount range".to_string(),
        )
    })?;
    Ok(())
}

fn validate_template_fees(
    template: &BlockTemplateResponse,
    network: &Network,
) -> Result<
    wcash_zec_parent_nu8::chain::amount::Amount<wcash_zec_parent_nu8::chain::amount::NonNegative>,
    MinerError,
> {
    use wcash_zec_parent_nu8::chain::amount::{Amount, NonNegative};
    let mut gross = Amount::<NonNegative>::zero();
    for tx in &template.transactions {
        let fee = Amount::<NonNegative>::try_from(tx.fee).map_err(|_| {
            MinerError::InvalidParentTemplate(
                "parent transaction fee is negative or exceeds the consensus amount range"
                    .to_string(),
            )
        })?;
        gross = (gross + fee).map_err(|_| {
            MinerError::InvalidParentTemplate(
                "parent gross transaction fee total overflows".to_string(),
            )
        })?;
    }
    let miner_fees = (gross - nsm_fee_contribution(Height(template.height), network, gross))
        .map_err(|_| {
            MinerError::InvalidParentTemplate("parent miner fee calculation is invalid".to_string())
        })?;
    if template.coinbase_txn.fee != -miner_fees.zatoshis() {
        return Err(MinerError::InvalidParentTemplate(
            "parent coinbase fee does not match the aggregate claimable miner fees".to_string(),
        ));
    }
    Ok(miner_fees)
}

fn validate_parent_coinbase_network_upgrade(
    coinbase: &Transaction,
    height: u32,
    network: &Network,
    source: &str,
) -> Result<(), MinerError> {
    let height = Height(height);
    let expected_upgrade = NetworkUpgrade::current(network, height);
    if expected_upgrade < NetworkUpgrade::Nu6_3 {
        return Err(MinerError::InvalidParentTemplate(format!(
            "{source} is on {expected_upgrade:?}; native merged mining requires NU6.3 or later"
        )));
    }
    if coinbase.network_upgrade() != Some(expected_upgrade) {
        return Err(MinerError::InvalidParentTemplate(format!(
            "{source} does not use the {expected_upgrade:?} consensus branch required at height {}",
            height.0
        )));
    }
    Ok(())
}

fn parent_block_subsidy(
    height: Height,
    network: &Network,
    parent_context: Option<&ParentMiningContext>,
    source: &str,
) -> Result<
    wcash_zec_parent_nu8::chain::amount::Amount<wcash_zec_parent_nu8::chain::amount::NonNegative>,
    MinerError,
> {
    if NetworkUpgrade::current(network, height) >= NetworkUpgrade::Nu7 {
        let context = parent_context.ok_or_else(|| {
            MinerError::InvalidParentTemplate(
                "NU7 miner payout requires the exact independently checked parent NSM context"
                    .to_string(),
            )
        })?;
        let reserve = wcash_zec_parent_nu8::chain::amount::Amount::<
            wcash_zec_parent_nu8::chain::amount::NonNegative,
        >::try_from(context.parent_nsm_value_balance)
        .map_err(|_| {
            MinerError::InvalidParentTemplate(
                "parent NSM value balance is outside its consensus amount range".to_string(),
            )
        })?;
        block_subsidy_with_parent_nsm_value_balance(height, network, reserve)
    } else {
        block_subsidy(height, network)
    }
    .map_err(|error| {
        MinerError::InvalidParentTemplate(format!(
            "cannot calculate the Zcash block subsidy for {source} at height {}: {error}",
            height.0
        ))
    })
}

fn validate_parent_transparent_recipients(
    outputs: &[transparent::Output],
    expected_address: &ZcashAddress,
    height: u32,
    network: &Network,
    parent_context: Option<&ParentMiningContext>,
) -> Result<(), MinerError> {
    use wcash_zec_parent_nu8::chain::parameters::subsidy::{
        funding_stream_address, funding_stream_values, lockbox_id,
    };
    let height = Height(height);
    let subsidy = parent_block_subsidy(
        height,
        network,
        parent_context,
        "parent recipient verification",
    )?;
    let mut remaining = outputs.to_vec();
    let mut required = Vec::new();
    for (receiver, value) in funding_stream_values(height, network, subsidy).map_err(|error| {
        MinerError::InvalidParentTemplate(format!("parent funding amounts are invalid: {error}"))
    })? {
        if lockbox_id(receiver).is_some() {
            continue;
        }
        let recipient = funding_stream_address(height, network, receiver).ok_or_else(|| {
            MinerError::InvalidParentTemplate("parent funding recipient is unavailable".to_string())
        })?;
        required.push(transparent::Output::new(value, recipient.script()));
    }
    required.extend(
        network
            .lockbox_disbursements(height)
            .into_iter()
            .map(|(address, value)| transparent::Output::new(value, address.script())),
    );
    for output in required {
        let index = remaining
            .iter()
            .position(|actual| actual == &output)
            .ok_or_else(|| {
                MinerError::InvalidParentTemplate(
                    "parent coinbase omits an exact mandatory funding output".to_string(),
                )
            })?;
        remaining.swap_remove(index);
    }
    for output in &remaining {
        let receiver = transparent_output_receiver(output)?;
        if !expected_address.matches_receiver(&receiver) {
            return Err(MinerError::InvalidParentTemplate(
                "parent coinbase contains a nonfunding output to a different recipient".to_string(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
fn validate_parent_miner_payout(
    payout: u64,
    matching_output_count: usize,
    height: u32,
    network: &Network,
    source: &str,
) -> Result<(), MinerError> {
    validate_parent_miner_payout_with_context(
        payout,
        matching_output_count,
        height,
        network,
        source,
        None,
        wcash_zec_parent_nu8::chain::amount::Amount::zero(),
    )
}

fn validate_parent_miner_payout_with_context(
    payout: u64,
    matching_output_count: usize,
    height: u32,
    network: &Network,
    source: &str,
    parent_context: Option<&ParentMiningContext>,
    miner_fees: wcash_zec_parent_nu8::chain::amount::Amount<
        wcash_zec_parent_nu8::chain::amount::NonNegative,
    >,
) -> Result<(), MinerError> {
    if matching_output_count == 0 {
        return Err(MinerError::InvalidParentTemplate(format!(
            "{source} has no output for the configured ZCASH_PAYOUT_ADDRESS"
        )));
    }

    let height = Height(height);
    let expected_block_subsidy = parent_block_subsidy(height, network, parent_context, source)?;
    let minimum_miner_payout = miner_subsidy(height, network, expected_block_subsidy)
        .map_err(|error| {
            MinerError::InvalidParentTemplate(format!(
                "cannot calculate the Zcash miner subsidy for {source} at height {}: {error}",
                height.0
            ))
        })?
        .zatoshis();
    let minimum_miner_payout = u64::try_from(minimum_miner_payout).map_err(|_| {
        MinerError::InvalidParentTemplate(format!(
            "calculated a negative Zcash miner subsidy for {source} at height {}",
            height.0
        ))
    })?;
    let minimum_miner_payout = minimum_miner_payout
        .checked_add(u64::from(miner_fees))
        .ok_or_else(|| {
            MinerError::InvalidParentTemplate("parent miner reward overflows".to_string())
        })?;
    if payout < minimum_miner_payout {
        return Err(MinerError::InvalidParentTemplate(format!(
            "{source} pays {payout} zatoshis to the configured miner, below the Zcash miner subsidy {minimum_miner_payout} at height {}",
            height.0
        )));
    }
    Ok(())
}

/// Checks every transparent output other than payments to the configured miner.
///
/// Two honest nodes can select different mempool transactions on the same tip, so
/// their transparent miner outputs can legitimately differ by the selected fees.
/// Funding-stream and lockbox outputs are independent of those fees and must still
/// match exactly. The exact prepared block is subsequently checked in proposal
/// mode, which enforces its consensus subsidy and fee total.
#[cfg(test)]
fn validate_matching_non_payout_transparent_outputs(
    prepared_outputs: &[transparent::Output],
    validator_outputs: &[transparent::Output],
    expected_address: &ZcashAddress,
    endpoint: &str,
) -> Result<(), MinerError> {
    let prepared_non_payout = non_payout_transparent_outputs(prepared_outputs, expected_address)?;
    let validator_non_payout = non_payout_transparent_outputs(validator_outputs, expected_address)?;

    if prepared_non_payout != validator_non_payout {
        return Err(MinerError::InvalidParentTemplate(format!(
            "parent template non-payout transparent coinbase outputs differ from independent payout template at {endpoint}"
        )));
    }

    Ok(())
}

#[cfg(test)]
fn non_payout_transparent_outputs<'a>(
    outputs: &'a [transparent::Output],
    expected_address: &ZcashAddress,
) -> Result<Vec<&'a transparent::Output>, MinerError> {
    outputs
        .iter()
        .filter_map(|output| match transparent_output_receiver(output) {
            Ok(receiver) if expected_address.matches_receiver(&receiver) => None,
            Ok(_) => Some(Ok(output)),
            Err(error) => Some(Err(error)),
        })
        .collect()
}

fn transparent_output_receiver(output: &transparent::Output) -> Result<Receiver, MinerError> {
    // The selected network only changes textual address encoding; the receiver
    // payload recovered from a P2PKH or P2SH script is network-independent.
    match output.address(&Network::Mainnet).ok_or_else(|| {
        MinerError::InvalidParentTemplate(
            "parent coinbase contains a non-standard transparent output".to_string(),
        )
    })? {
        transparent::Address::PayToPublicKeyHash { pub_key_hash, .. } => {
            Ok(Receiver::P2pkh(pub_key_hash))
        }
        transparent::Address::PayToScriptHash { script_hash, .. } => {
            Ok(Receiver::P2sh(script_hash))
        }
        // A TEX address uses the same P2PKH output script and is therefore
        // indistinguishable on chain from its P2PKH receiver.
        transparent::Address::Tex {
            validating_key_hash,
            ..
        } => Ok(Receiver::P2pkh(validating_key_hash)),
    }
}

fn parse_template_hex<T>(encoded: &str, field: &str) -> Result<T, MinerError>
where
    T: FromHex,
    T::Error: std::fmt::Display,
{
    T::from_hex(encoded)
        .map_err(|error| MinerError::InvalidParentTemplate(format!("invalid {field}: {error}")))
}

fn validate_display_hash(encoded: &str, field: &'static str) -> Result<(), MinerError> {
    if encoded.len() != 64 {
        return Err(MinerError::InvalidHexField {
            field,
            reason: format!("expected 64 hexadecimal characters, got {}", encoded.len()),
        });
    }
    hex::decode(encoded)
        .map(|_| ())
        .map_err(|error| MinerError::InvalidHexField {
            field,
            reason: error.to_string(),
        })
}

fn decode_template_bytes(
    encoded: &str,
    field: &str,
    maximum_bytes: usize,
) -> Result<Vec<u8>, MinerError> {
    let maximum_hex_chars = maximum_bytes.checked_mul(2).ok_or_else(|| {
        MinerError::InvalidParentTemplate(format!("invalid byte limit for {field}"))
    })?;
    if encoded.len() > maximum_hex_chars {
        return Err(MinerError::InvalidParentTemplate(format!(
            "{field} encodes more than {maximum_bytes} bytes"
        )));
    }
    if !encoded.len().is_multiple_of(2) {
        return Err(MinerError::InvalidParentTemplate(format!(
            "{field} has an odd number of hexadecimal characters"
        )));
    }
    hex::decode(encoded)
        .map_err(|error| MinerError::InvalidParentTemplate(format!("invalid {field}: {error}")))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        time::Instant,
    };

    use wcash_pool_protocol::ProtocolError;
    use wcash_zcash_aux::{auth_data_merkle_root, PROOF_VERSION};
    use wcash_zec_parent_nu8::address::ToAddress;
    use wcash_zec_parent_nu8::chain::{
        amount::{Amount, NonNegative},
        parameters::NetworkKind,
        transaction::AuthDigest,
    };
    use wcash_zec_parent_nu8::NetworkType;

    use super::*;
    use crate::{
        pool_backend::{job_descriptor_from_native, PoolBackendAdapterError},
        JobConfig, NATIVE_JOB_MAX_AGE_SECONDS,
    };

    fn proposal_race_fixture() -> (NativePreparedJob, BlockTemplateResponse) {
        let template: BlockTemplateResponse = serde_json::from_str(include_str!(
            "../../zebra-rpc/tests/vectors/getblocktemplate_response_template.json"
        ))
        .expect("standard template fixture");
        let previous: block::Hash =
            parse_template_hex(&template.previous_block_hash, "fixture predecessor")
                .expect("canonical fixture hash");
        let job = PreparedJob::new(
            [0x41; 32],
            Target::MAX,
            JobConfig {
                parent_height: template.height,
                previous_block_hash: previous.0,
                ..JobConfig::default()
            },
        )
        .expect("valid prepared header");
        let mut parent_proposal =
            wcash_zec_parent_nu8::chain::block::genesis::regtest_genesis_block()
                .as_ref()
                .clone();
        Arc::make_mut(&mut parent_proposal.header).previous_block_hash = previous;
        (
            NativePreparedJob {
                job,
                parent_proposal,
                proposal_bytes: Vec::new(),
                parent_network: NativeZcashNetwork::Regtest,
                parent_target: Target::MAX,
                parent_tip_display: template.previous_block_hash.clone(),
                parent_height: template.height,
                parent_reward_zatoshis: 0,
                parent_context: None,
            },
            template,
        )
    }

    pub(crate) fn zip301_rotation_fixture(job_byte: u8) -> NativePreparedJob {
        let job = PreparedJob::new([job_byte; 32], Target::MAX, JobConfig::default())
            .expect("valid native job fixture");
        NativePreparedJob {
            job,
            parent_proposal: wcash_zec_parent_nu8::chain::block::genesis::regtest_genesis_block()
                .as_ref()
                .clone(),
            proposal_bytes: Vec::new(),
            parent_network: NativeZcashNetwork::Regtest,
            parent_target: Target::MAX,
            parent_tip_display: "00".repeat(32),
            parent_height: 1,
            parent_reward_zatoshis: 0,
            parent_context: None,
        }
    }

    fn parent_tip_recheck_server(
        reply: Option<Result<Value, Value>>,
    ) -> (NativeZcashProvider, thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind tip recheck fixture");
        listener.set_nonblocking(true).expect("bounded accept");
        let endpoint = RpcEndpoint::new(
            format!("http://{}/", listener.local_addr().unwrap()),
            None,
            None,
        )
        .expect("loopback fixture");
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline, "tip recheck was not requested");
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("tip recheck accept failed: {error}"),
                }
            };
            stream
                .set_nonblocking(false)
                .expect("blocking accepted stream");
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("bounded request read");
            let mut reader = BufReader::new(&mut stream);
            let mut content_length = None;
            loop {
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        content_length = Some(value.trim().parse::<usize>().unwrap());
                    }
                }
            }
            let length = content_length.expect("RPC body length");
            assert!(length < 4096);
            let mut body = vec![0; length];
            reader.read_exact(&mut body).expect("RPC body");
            let request: Value = serde_json::from_slice(&body).expect("RPC JSON");
            assert_eq!(request["method"], "getblockchaininfo");
            assert_eq!(request["params"], json!([]));
            let Some(reply) = reply else {
                return; // An unavailable recheck must not turn rejection into retry.
            };
            let response = serde_json::to_vec(&match reply {
                Ok(result) => json!({"jsonrpc":"2.0", "id":request["id"], "result":result}),
                Err(error) => json!({"jsonrpc":"2.0", "id":request["id"], "error":error}),
            })
            .unwrap();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).unwrap();
            stream.write_all(&response).unwrap();
        });
        let network = NativeZcashNetwork::Regtest;
        let config = NativeZcashConfig::from_encoded_payout(
            RpcEndpoint::new("http://127.0.0.1:1/", None, None).unwrap(),
            vec![endpoint],
            network,
            network.consensus_parameters().genesis_hash().to_string(),
            "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV",
        )
        .unwrap();
        (NativeZcashProvider::connect(config).unwrap(), server)
    }

    #[test]
    fn proposal_rejection_retries_only_a_proven_atomic_tip_change() {
        let (prepared, _) = proposal_race_fixture();
        let old_height = prepared.parent_height - 1;
        let changed_hash = "42".repeat(32);
        for height in [old_height, old_height + 1] {
            let (provider, server) = parent_tip_recheck_server(Some(Ok(json!({
                "blocks": height, "bestblockhash": changed_hash,
            }))));
            let error = provider.recheck_parent_proposal_rejection(
                &provider.proposal_validators[0],
                &prepared,
                "proposal-is-not-based-on-the-current-best-chain-tip".to_string(),
            );
            assert!(
                matches!(error, MinerError::ParentTipMismatch { actual, .. }
                if actual == format!("{changed_hash} at height {height}")),
                "height advance and same-height reorganization both require a fresh job"
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn proposal_rejection_stays_fatal_without_proven_tip_change() {
        let (prepared, _) = proposal_race_fixture();
        let old_height = prepared.parent_height - 1;
        let reason = "proposal-is-not-based-on-the-current-best-chain-tip";
        for reply in [
            Some(Ok(
                json!({"blocks":old_height, "bestblockhash":prepared.parent_tip_display}),
            )),
            Some(Ok(
                json!({"blocks":old_height + 1, "bestblockhash":"malformed"}),
            )),
            Some(Ok(json!({"blocks":-1, "bestblockhash":"42".repeat(32)}))),
            Some(Ok(json!({"blocks":old_height}))),
            Some(Err(
                json!({"code":-28, "message":"node temporarily unavailable"}),
            )),
            None,
        ] {
            let (provider, server) = parent_tip_recheck_server(reply);
            let error = provider.recheck_parent_proposal_rejection(
                &provider.proposal_validators[0],
                &prepared,
                reason.to_string(),
            );
            assert!(
                matches!(error, MinerError::ParentProposalRejected { reason: actual, .. }
                if actual == reason),
                "reason text alone is never evidence of a tip change"
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn observer_lookup_race_retries_only_after_a_proven_tip_change() {
        let expected_hash = "11".repeat(32);
        let changed_hash = "42".repeat(32);
        let expected_block_hash: block::Hash =
            parse_template_hex(&expected_hash, "expected observer tip").unwrap();
        let expected = NativeChainTip {
            block_hash_le: expected_block_hash.0,
            height: 100,
        };

        for code in [-1, -5] {
            let (provider, server) = parent_tip_recheck_server(Some(Ok(json!({
                "blocks": 101,
                "bestblockhash": changed_hash,
            }))));
            let error = reclassify_observer_lookup_tip_race(
                &provider.proposal_validators[0],
                expected,
                MinerError::RpcError {
                    endpoint: "observer".to_string(),
                    code: Some(code),
                    message: "lookup raced the observer tip".to_string(),
                },
            );
            assert!(matches!(
                error,
                MinerError::ParentTipMismatch { actual, .. }
                    if actual == format!("{changed_hash} at height 101")
            ));
            server.join().unwrap();
        }
    }

    #[test]
    fn observer_lookup_snapshot_gap_retries_when_the_tip_is_stable() {
        let expected_hash = "11".repeat(32);
        let expected_block_hash: block::Hash =
            parse_template_hex(&expected_hash, "expected observer tip").unwrap();
        let expected = NativeChainTip {
            block_hash_le: expected_block_hash.0,
            height: 100,
        };
        let (provider, server) = parent_tip_recheck_server(Some(Ok(json!({
            "blocks": expected.height,
            "bestblockhash": expected_hash,
        }))));
        let error = reclassify_observer_lookup_tip_race(
            &provider.proposal_validators[0],
            expected,
            MinerError::RpcError {
                endpoint: "observer".to_string(),
                code: Some(-1),
                message: "unexpected stable-tip lookup failure".to_string(),
            },
        );
        assert!(matches!(error, MinerError::StaleNativeJob(message)
            if message.contains("height-index snapshot") && message.contains("height 100")));
        server.join().unwrap();
    }

    #[test]
    fn testnet_policy_skips_a_validator_until_it_converges_on_the_template_tip() {
        let (prepared, _) = proposal_race_fixture();
        let expected_height = prepared.parent_height - 1;
        let expected_hash = prepared.parent_tip_display.clone();
        let cases = [
            (expected_height - 1, expected_hash.clone(), Ok(false)),
            (expected_height, expected_hash, Ok(true)),
            (expected_height, "42".repeat(32), Ok(false)),
            (expected_height + 1, "43".repeat(32), Err(())),
        ];

        for (height, hash, expected) in cases {
            let (mut provider, server) = parent_tip_recheck_server(Some(Ok(json!({
                "blocks": height,
                "bestblockhash": hash,
            }))));
            provider.allow_lagging_proposal_validators = true;
            let actual = provider
                .proposal_validator_matches_or_lags(&provider.proposal_validators[0], &prepared);
            match expected {
                Ok(expected) => assert_eq!(actual.expect("permitted validator state"), expected),
                Err(()) => assert!(matches!(actual, Err(MinerError::ParentTipMismatch { .. }))),
            }
            server.join().expect("tip server exits");
        }
    }

    #[test]
    fn independent_template_rollover_is_checked_before_content_validation() {
        let (prepared, mut template) = proposal_race_fixture();
        template.height += 1;
        template.previous_block_hash = "42".repeat(32);
        let (provider, server) = parent_tip_recheck_server(Some(Ok(json!({
            "blocks":template.height - 1, "bestblockhash":template.previous_block_hash,
        }))));
        assert!(matches!(
            provider.validate_current_independent_payout_template(
                &provider.proposal_validators[0],
                &prepared,
                &template,
            ),
            Err(MinerError::ParentTipMismatch { .. })
        ));
        server.join().unwrap();
    }

    #[test]
    fn independent_template_stable_tip_preserves_content_rejections() {
        for mutation in 0..4 {
            let (prepared, mut template) = proposal_race_fixture();
            match mutation {
                0 => template.version = 5,
                1 => template.height += 1,
                2 => template.previous_block_hash = "42".repeat(32),
                3 => template.coinbase_txn.data.clear(),
                _ => unreachable!(),
            }
            let (provider, server) = parent_tip_recheck_server(Some(Ok(json!({
                "blocks":prepared.parent_height - 1, "bestblockhash":prepared.parent_tip_display,
            }))));
            assert!(
                matches!(
                    provider.validate_current_independent_payout_template(
                        &provider.proposal_validators[0],
                        &prepared,
                        &template,
                    ),
                    Err(MinerError::InvalidParentTemplate(_))
                ),
                "stable-tip bad version, height, predecessor, or coinbase remains fatal"
            );
            server.join().unwrap();
        }
    }

    fn pool_backend_descriptor_fixture(
        parent_version: u32,
        payout_verification: NativeWcashPayoutVerification,
    ) -> NativeGenerationDescriptor {
        let mut wcash_target_le = [0; 32];
        wcash_target_le[0] = 0x12;
        wcash_target_le[31] = 0x34;
        let mut zcash_target_le = [0; 32];
        zcash_target_le[0] = 0x56;
        zcash_target_le[31] = 0x78;
        let mut wcash_candidate_hash_le = [0x31; 32];
        wcash_candidate_hash_le[0] = 0x01;
        wcash_candidate_hash_le[31] = 0xfe;
        let mut zcash_previous_hash_le = [0x32; 32];
        zcash_previous_hash_le[0] = 0x02;
        zcash_previous_hash_le[31] = 0xfd;
        let mut wcash_previous_hash_le = [0x33; 32];
        wcash_previous_hash_le[0] = 0x03;
        wcash_previous_hash_le[31] = 0xfc;
        let mut wcash_coinbase_txid_le = [0x34; 32];
        wcash_coinbase_txid_le[0] = 0x04;
        wcash_coinbase_txid_le[31] = 0xfb;
        let parent_job = PreparedJob::new(
            wcash_candidate_hash_le,
            Target::from_le_bytes(wcash_target_le).expect("nonzero Wcash target"),
            JobConfig {
                parent_height: 73,
                parent_version,
                previous_block_hash: zcash_previous_hash_le,
                timestamp: 0x4433_2211,
                ..JobConfig::default()
            },
        )
        .expect("valid parent job fixture");

        NativeGenerationDescriptor::from_validated_parts(
            &parent_job,
            Target::from_le_bytes(zcash_target_le).expect("nonzero Zcash target"),
            73,
            312_500_000,
            wcash_previous_hash_le,
            wcash_coinbase_txid_le,
            91,
            625_000_000,
            payout_verification,
            [0x41; 32],
            [0x42; 32],
        )
    }

    #[test]
    fn pool_backend_adapter_preserves_every_field_and_little_endian_byte() {
        let native = pool_backend_descriptor_fixture(
            4,
            NativeWcashPayoutVerification::ExactTransparentRecipient,
        );
        let protocol =
            job_descriptor_from_native(&native).expect("valid native descriptor converts");

        assert_eq!(protocol.job_id.as_bytes(), &native.job_id());
        assert_eq!(
            protocol.wcash_candidate_hash_le.as_bytes(),
            &native.wcash_candidate_hash_le()
        );
        assert_eq!(
            protocol.header_input.as_bytes(),
            native.parent_header_input()
        );
        assert_eq!(
            protocol.wcash_previous_hash_le.as_bytes(),
            &native.wcash_previous_hash_le()
        );
        assert_eq!(
            protocol.zcash_previous_hash_le.as_bytes(),
            &native.zcash_previous_hash_le()
        );
        assert_eq!(
            protocol.wcash_coinbase_txid_le.as_bytes(),
            &native.wcash_coinbase_txid_le()
        );
        assert_eq!(
            protocol.zcash_coinbase_txid_le.as_bytes(),
            &native.zcash_coinbase_txid_le()
        );
        assert_eq!(
            protocol.wcash_target_le.as_bytes(),
            &native.wcash_target_le()
        );
        assert_eq!(
            protocol.zcash_target_le.as_bytes(),
            &native.zcash_target_le()
        );
        assert_eq!(protocol.wcash_height, native.wcash_height());
        assert_eq!(protocol.zcash_height, native.zcash_height());
        assert_eq!(protocol.wcash_reward_zat, native.wcash_reward_zatoshis());
        assert_eq!(protocol.zcash_reward_zat, native.zcash_reward_zatoshis());
        assert_eq!(
            protocol.wcash_maturity_confirmations,
            native.wcash_maturity_confirmations()
        );
        assert_eq!(
            protocol.zcash_maturity_confirmations,
            native.zcash_maturity_confirmations()
        );
        assert_eq!(protocol.max_age_ms, native.max_age_milliseconds());
        protocol
            .validate()
            .expect("the adapter returns a protocol-valid descriptor");
    }

    #[test]
    fn pool_backend_adapter_rejects_protocol_invalid_native_metadata() {
        let native = pool_backend_descriptor_fixture(
            5,
            NativeWcashPayoutVerification::ExactTransparentRecipient,
        );

        assert!(matches!(
            job_descriptor_from_native(&native),
            Err(PoolBackendAdapterError::InvalidJobDescriptor(
                ProtocolError::InvalidField {
                    field: "job.header_input.version",
                    ..
                }
            ))
        ));
    }

    #[test]
    fn pool_backend_adapter_accepts_exact_private_wcash_payouts() {
        let native = pool_backend_descriptor_fixture(
            4,
            NativeWcashPayoutVerification::ExactPrivateRecipient,
        );

        job_descriptor_from_native(&native)
            .expect("an exactly trial-decrypted private payout is pool-safe");
    }

    #[test]
    fn generation_descriptor_preserves_exact_consensus_metadata() {
        let wcash_target = Target::from_le_bytes([0x11; 32]).expect("nonzero Wcash target");
        let zcash_target = Target::from_le_bytes([0x22; 32]).expect("nonzero Zcash target");
        let wcash_candidate_hash_le = [0x31; 32];
        let zcash_previous_hash_le = [0x32; 32];
        let wcash_previous_hash_le = [0x33; 32];
        let wcash_coinbase_txid_le = [0x34; 32];
        let parent_job = PreparedJob::new(
            wcash_candidate_hash_le,
            wcash_target,
            JobConfig {
                parent_height: 73,
                previous_block_hash: zcash_previous_hash_le,
                ..JobConfig::default()
            },
        )
        .expect("valid exact parent job");
        let descriptor = NativeGenerationDescriptor::from_validated_parts(
            &parent_job,
            zcash_target,
            73,
            312_500_000,
            wcash_previous_hash_le,
            wcash_coinbase_txid_le,
            91,
            625_000_000,
            NativeWcashPayoutVerification::ExactTransparentRecipient,
            [0x45; 32],
            [0x46; 32],
        );

        assert_eq!(descriptor.job_id(), parent_job.job_id_bytes());
        assert_eq!(
            descriptor.wcash_candidate_hash_le(),
            wcash_candidate_hash_le
        );
        assert_eq!(
            descriptor.parent_header_input(),
            parent_job.parent_header_input()
        );
        assert_eq!(descriptor.wcash_previous_hash_le(), wcash_previous_hash_le);
        assert_eq!(descriptor.zcash_previous_hash_le(), zcash_previous_hash_le);
        assert_eq!(descriptor.wcash_coinbase_txid_le(), wcash_coinbase_txid_le);
        assert_eq!(
            descriptor.zcash_coinbase_txid_le(),
            parent_job.coinbase_transaction_id()
        );
        assert_eq!(descriptor.wcash_target_le(), wcash_target.to_le_bytes());
        assert_eq!(descriptor.zcash_target_le(), zcash_target.to_le_bytes());
        assert_eq!(descriptor.wcash_height(), 91);
        assert_eq!(descriptor.zcash_height(), 73);
        assert_eq!(descriptor.wcash_reward_zatoshis(), 625_000_000);
        assert_eq!(descriptor.zcash_reward_zatoshis(), 312_500_000);
        assert_eq!(
            descriptor.wcash_maturity_confirmations(),
            NATIVE_COINBASE_MATURITY_CONFIRMATIONS
        );
        assert_eq!(
            descriptor.zcash_maturity_confirmations(),
            NATIVE_COINBASE_MATURITY_CONFIRMATIONS
        );
        assert_eq!(
            descriptor.max_age_milliseconds(),
            NATIVE_JOB_MAX_AGE_MILLISECONDS
        );
        assert_eq!(
            u64::from(descriptor.max_age_milliseconds()),
            NATIVE_JOB_MAX_AGE_SECONDS * 1_000
        );
        assert_eq!(
            descriptor.wcash_payout_verification(),
            NativeWcashPayoutVerification::ExactTransparentRecipient
        );
        assert_eq!(descriptor.wcash_payout_commitment(), [0x45; 32]);
        assert_eq!(descriptor.zcash_payout_commitment(), [0x46; 32]);
    }

    #[test]
    fn submitted_time_is_bound_before_equihash_or_length_checks() {
        let job = PreparedJob::new([0x41; 32], Target::MAX, JobConfig::default())
            .expect("valid native job fixture");
        let frozen_time: [u8; 4] = job.parent_header_input()[100..104]
            .try_into()
            .expect("fixture header has four time bytes");
        let mut submitted_time = frozen_time;
        submitted_time[0] ^= 1;
        let prepared = NativePreparedJob {
            job,
            parent_proposal: wcash_zec_parent_nu8::chain::block::genesis::regtest_genesis_block()
                .as_ref()
                .clone(),
            proposal_bytes: Vec::new(),
            parent_network: NativeZcashNetwork::Regtest,
            parent_target: Target::MAX,
            parent_tip_display: "00".repeat(32),
            parent_height: 1,
            parent_reward_zatoshis: 0,
            parent_context: None,
        };

        assert!(matches!(
            prepared.validate_submitted_share(submitted_time, &[], &[], Target::MAX),
            Err(MinerError::SubmittedTimeMismatch)
        ));
    }

    #[test]
    fn validated_share_preserves_exact_submitted_proof_fields() {
        let job = PreparedJob::new([0x51; 32], Target::MAX, JobConfig::default())
            .expect("valid native job fixture");
        let mut nonce = [0u8; 32];
        for (index, byte) in nonce.iter_mut().enumerate() {
            *byte = u8::try_from(index).expect("nonce index fits in one byte");
        }
        let mut solution = [0u8; EQUIHASH_SOLUTION_BYTES];
        for (index, byte) in solution.iter_mut().enumerate() {
            *byte = u8::try_from(index % 251).expect("solution residue fits in one byte");
        }
        let header_time: [u8; 4] = job.parent_header_input()[100..104]
            .try_into()
            .expect("fixture header has four time bytes");
        let parent_block_hash = job
            .parent_header(&nonce, &solution)
            .expect("proof field lengths are canonical")
            .block_hash();
        let share = ValidatedNativeShare {
            job_id: job.job_id_bytes(),
            header_time,
            nonce,
            solution: Box::new(solution),
            parent_block_hash,
            accepted_target: Target::MAX,
            wcash_candidate: None,
            parent_block: None,
        };

        assert_eq!(share.job_id(), job.job_id_bytes());
        assert_eq!(share.header_time(), header_time);
        assert_eq!(share.nonce(), &nonce);
        assert_eq!(share.solution(), &solution);
        assert_eq!(share.accepted_target(), Target::MAX);
        let debug = format!("{share:?}");
        assert!(debug.contains("[REDACTED 32 bytes]"));
        assert!(debug.contains("[REDACTED 1344 bytes]"));
        assert!(!debug.contains("solution: ["));
    }

    #[test]
    fn branches_match_consensus_root_functions() {
        let txids = [[1; 32], [2; 32], [3; 32], [4; 32], [5; 32]];
        let tx_branch = sha256d_branch(&txids).expect("nonempty transaction list");
        let expected_tx_root: block::merkle::Root = txids
            .iter()
            .copied()
            .map(wcash_zec_parent_nu8::chain::transaction::Hash)
            .collect();
        assert_eq!(
            sha256d_merkle_root(txids[0], &tx_branch, 0).expect("valid branch"),
            expected_tx_root.0
        );

        let auth = [[6; 32], [7; 32], [8; 32], [9; 32], [10; 32]];
        let auth_branch = auth_data_branch(&auth).expect("nonempty auth list");
        let expected_auth: AuthDataRoot = auth.iter().copied().map(AuthDigest).collect();
        assert_eq!(
            auth_data_merkle_root(auth[0], &auth_branch, 0).expect("valid auth branch"),
            <[u8; 32]>::from(expected_auth)
        );
        assert_eq!(PROOF_VERSION, 2, "native jobs require AuxPoW v2");
    }

    #[test]
    fn native_config_requires_an_independent_proposal_gate() {
        let endpoint =
            RpcEndpoint::new("http://127.0.0.1:8232", None, None).expect("loopback endpoint");
        let network = NativeZcashNetwork::Regtest;
        let genesis = network.consensus_parameters().genesis_hash().to_string();
        let payout_address: ZcashAddress = "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
            .parse()
            .expect("valid Zcash testnet address");
        assert!(NativeZcashConfig::from_encoded_payout(
            endpoint.clone(),
            Vec::new(),
            network,
            genesis.clone(),
            payout_address.clone(),
        )
        .is_err());
        assert!(NativeZcashConfig::from_encoded_payout(
            endpoint.clone(),
            vec![endpoint],
            network,
            genesis.clone(),
            payout_address.clone(),
        )
        .is_err());
        let validator = RpcEndpoint::new("http://127.0.0.1:8233", None, None)
            .expect("second loopback endpoint");
        assert!(NativeZcashConfig::from_encoded_payout(
            RpcEndpoint::new("http://127.0.0.1:8232", None, None).expect("template endpoint"),
            vec![validator],
            network,
            genesis.to_ascii_uppercase(),
            payout_address.clone(),
        )
        .is_ok());
        let remote_template =
            RpcEndpoint::new("https://template.example:8232", None, None).expect("remote HTTPS");
        let remote_validator =
            RpcEndpoint::new("https://validator.example:8232", None, None).expect("remote HTTPS");
        assert!(NativeZcashConfig::from_encoded_payout(
            remote_template,
            vec![remote_validator],
            network,
            "00".repeat(32),
            payout_address.clone(),
        )
        .is_err());

        let bypass_attempt = NativeZcashConfig {
            template_node: RpcEndpoint::new("http://127.0.0.1:8232", None, None)
                .expect("loopback endpoint"),
            proposal_validators: Vec::new(),
            broadcast_nodes: Vec::new(),
            observer_nodes: Vec::new(),
            expected_parent_network: network,
            expected_genesis_hash: genesis,
            expected_parent_payout_commitment: parent_payout_address_commitment(
                &payout_address.to_string(),
            ),
            expected_parent_payout_address: payout_address,
            rpc_timeout: DEFAULT_RPC_TIMEOUT,
            allow_lagging_proposal_validators: false,
        };
        assert!(
            NativeZcashProvider::connect(bypass_attempt).is_err(),
            "the provider must revalidate configs even when an in-crate caller bypasses new()"
        );
    }

    #[test]
    fn relay_and_observer_nodes_are_distinct_and_never_replace_proposal_quorum() {
        let template =
            RpcEndpoint::new("http://127.0.0.1:8232", None, None).expect("template endpoint");
        let validator =
            RpcEndpoint::new("http://127.0.0.1:8233", None, None).expect("validator endpoint");
        let network = NativeZcashNetwork::Regtest;
        let genesis = network.consensus_parameters().genesis_hash().to_string();
        let payout: ZcashAddress = "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
            .parse()
            .expect("valid testnet address");
        let config = NativeZcashConfig::from_encoded_payout(
            template.clone(),
            vec![validator.clone()],
            network,
            genesis,
            payout,
        )
        .expect("valid proposal quorum");

        let broadcaster =
            RpcEndpoint::new("http://127.0.0.1:8234", None, None).expect("broadcast endpoint");
        let observer =
            RpcEndpoint::new("http://127.0.0.1:8235", None, None).expect("observer endpoint");

        assert!(config
            .clone()
            .with_broadcast_nodes(vec![template.clone()])
            .is_err());
        assert!(config
            .clone()
            .with_broadcast_nodes(vec![validator.clone()])
            .is_err());
        assert!(config.clone().with_observer_nodes(vec![template]).is_err());
        assert!(config.clone().with_observer_nodes(vec![validator]).is_err());
        assert!(config
            .clone()
            .with_broadcast_nodes(vec![broadcaster.clone()])
            .and_then(|config| config.with_observer_nodes(vec![broadcaster]))
            .is_err());
        assert!(config
            .with_broadcast_nodes(vec![
                RpcEndpoint::new("http://127.0.0.1:8234", None, None).expect("broadcast endpoint"),
            ])
            .and_then(|config| config.with_observer_nodes(vec![observer]))
            .is_ok());
    }

    #[test]
    fn standard_broadcast_accepts_only_null_or_duplicate() {
        let endpoint = "http://127.0.0.1:18252".to_string();
        for response in [Value::Null, Value::String("duplicate".to_string())] {
            assert!(matches!(
                classify_parent_broadcast_response(endpoint.clone(), Ok(response)),
                ParentRelayOutcome::Delivered { .. }
            ));
        }
        assert!(matches!(
            classify_parent_broadcast_response(
                endpoint.clone(),
                Ok(Value::String("rejected".to_string()))
            ),
            ParentRelayOutcome::Rejected { .. }
        ));
        assert!(matches!(
            classify_parent_broadcast_response(endpoint, Ok(json!({"unexpected": true}))),
            ParentRelayOutcome::InvalidResponse { .. }
        ));
    }

    #[test]
    fn lagging_validator_policy_is_testnet_only() {
        let template =
            || RpcEndpoint::new("http://127.0.0.1:8232", None, None).expect("template endpoint");
        let validator =
            || RpcEndpoint::new("http://127.0.0.1:8233", None, None).expect("validator endpoint");
        let payout_address: ZcashAddress = "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
            .parse()
            .expect("valid Zcash testnet address");

        let testnet = NativeZcashConfig::from_encoded_payout(
            template(),
            vec![validator()],
            NativeZcashNetwork::Testnet,
            NativeZcashNetwork::Testnet
                .consensus_parameters()
                .genesis_hash()
                .to_string(),
            payout_address.clone(),
        )
        .expect("strict Testnet config");
        assert!(testnet
            .allow_lagging_proposal_validators_on_testnet()
            .is_ok());

        let regtest = NativeZcashConfig::from_encoded_payout(
            template(),
            vec![validator()],
            NativeZcashNetwork::Regtest,
            NativeZcashNetwork::Regtest
                .consensus_parameters()
                .genesis_hash()
                .to_string(),
            payout_address,
        )
        .expect("strict Regtest config");
        assert!(regtest
            .allow_lagging_proposal_validators_on_testnet()
            .is_err());
    }

    #[test]
    fn native_config_binds_parent_genesis_and_payout_network() {
        let template =
            || RpcEndpoint::new("http://127.0.0.1:8232", None, None).expect("template endpoint");
        let validator =
            || RpcEndpoint::new("http://127.0.0.1:8233", None, None).expect("validator endpoint");
        let testnet_payout: ZcashAddress = "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
            .parse()
            .expect("valid Zcash testnet address");

        assert!(NativeZcashConfig::from_encoded_payout(
            template(),
            vec![validator()],
            NativeZcashNetwork::Regtest,
            NativeZcashNetwork::Mainnet
                .consensus_parameters()
                .genesis_hash()
                .to_string(),
            testnet_payout.clone(),
        )
        .is_err());
        assert!(NativeZcashConfig::from_encoded_payout(
            template(),
            vec![validator()],
            NativeZcashNetwork::Mainnet,
            NativeZcashNetwork::Mainnet
                .consensus_parameters()
                .genesis_hash()
                .to_string(),
            testnet_payout,
        )
        .is_err());

        let testnet_unified: ZcashAddress = "utest10zg6frxk32ma8980kdv9473e4aclw7clq9hydzcj6l349pkqzxk2mmj3cn7j5x38w6l4wyryv50whnlrw0k9agzpdf5fxyj7kq96ukcp"
            .parse()
            .expect("valid Zcash Testnet Unified Address");
        assert!(NativeZcashConfig::from_encoded_payout(
            template(),
            vec![validator()],
            NativeZcashNetwork::Regtest,
            NativeZcashNetwork::Regtest
                .consensus_parameters()
                .genesis_hash()
                .to_string(),
            testnet_unified,
        )
        .is_err());
    }

    #[test]
    fn template_hex_decoder_is_bounded_and_strict() {
        assert_eq!(
            decode_template_bytes("00ff", "field", 2).expect("bounded hex"),
            [0, 255]
        );
        assert!(decode_template_bytes("000000", "field", 2).is_err());
        assert!(decode_template_bytes("0", "field", 2).is_err());
        assert!(decode_template_bytes("zz", "field", 2).is_err());
        assert!(parse_template_hex::<block::Hash>("00", "hash").is_err());
    }

    #[test]
    fn local_dto_distinguishes_standard_and_attested_gbt() {
        let fixture =
            include_str!("../../zebra-rpc/tests/vectors/getblocktemplate_response_template.json");
        let ordinary: BlockTemplateResponse =
            serde_json::from_str(fixture).expect("ordinary GBT fixture decodes");
        assert_eq!(ordinary.parent_payout_commitment, None);
        let mut value: Value = serde_json::from_str(fixture).expect("valid standard fixture");
        value
            .as_object_mut()
            .expect("GBT fixture is an object")
            .insert(
                "wcashparentpayoutcommitment".to_string(),
                Value::String("55".repeat(32)),
            );
        let template: BlockTemplateResponse =
            serde_json::from_value(value).expect("private GBT fixture decodes");
        assert_eq!(template.version, 4);
        assert_eq!(template.height, 2_931_867);
        assert_eq!(template.previous_block_hash.len(), 64);
        assert!(template.transactions.is_empty());
        assert_eq!(template.parent_payout_commitment, Some("55".repeat(32)));
    }

    fn transparent_output(receiver: Receiver, value: i64) -> transparent::Output {
        let address = match receiver {
            Receiver::P2pkh(hash) => {
                transparent::Address::from_pub_key_hash(NetworkKind::Testnet, hash)
            }
            Receiver::P2sh(hash) => {
                transparent::Address::from_script_hash(NetworkKind::Testnet, hash)
            }
            _ => panic!("transparent output fixture requires a transparent receiver"),
        };
        transparent::Output::new(
            Amount::<NonNegative>::try_from(value).expect("fixture value is non-negative"),
            address.script(),
        )
    }

    #[test]
    fn independent_transparent_payout_allows_honest_fee_divergence() {
        let payout_hash = [0x11; 20];
        let funding_output = transparent_output(Receiver::P2sh([0x22; 20]), 25_000);
        let expected_address = ZcashAddress::from_transparent_p2pkh(NetworkType::Test, payout_hash);

        // Both nodes extend the same tip and have the same mandatory output, but
        // their selected mempool fees produce different legitimate miner values.
        let prepared_outputs = vec![
            transparent_output(Receiver::P2pkh(payout_hash), 625_010_000),
            funding_output.clone(),
        ];
        let validator_outputs = vec![
            transparent_output(Receiver::P2pkh(payout_hash), 625_030_000),
            funding_output,
        ];

        validate_matching_non_payout_transparent_outputs(
            &prepared_outputs,
            &validator_outputs,
            &expected_address,
            "validator",
        )
        .expect("fee-dependent miner output values may differ");
    }

    #[test]
    fn parent_payout_floor_authenticates_subsidy_and_zero_tail_recipient() {
        let network = NativeZcashNetwork::Regtest.consensus_parameters();
        let height = Height(1);
        let block = block_subsidy(height, &network).expect("regtest subsidy is defined");
        let minimum = u64::try_from(
            miner_subsidy(height, &network, block)
                .expect("regtest miner subsidy is defined")
                .zatoshis(),
        )
        .expect("miner subsidy is non-negative");
        assert!(minimum > 0, "height one must have a positive subsidy");

        validate_parent_miner_payout(minimum, 1, height.0, &network, "template")
            .expect("the exact subsidy is sufficient");
        validate_parent_miner_payout(minimum + 10_000, 1, height.0, &network, "template")
            .expect("transaction fees may increase the miner payout");
        assert!(
            validate_parent_miner_payout(minimum - 1, 1, height.0, &network, "template").is_err()
        );
        assert!(validate_parent_miner_payout(minimum, 0, height.0, &network, "template").is_err());

        let zero_height = Height(10_000);
        assert_eq!(
            block_subsidy(zero_height, &network)
                .expect("tail subsidy is defined")
                .zatoshis(),
            0
        );
        validate_parent_miner_payout(0, 1, zero_height.0, &network, "tail template")
            .expect("an authenticated zero-valued tail output is valid");
        assert!(
            validate_parent_miner_payout(0, 0, zero_height.0, &network, "tail template").is_err()
        );
    }

    #[test]
    fn parent_payout_floor_uses_miner_subsidy_during_funding_streams() {
        let network = NativeZcashNetwork::Mainnet.consensus_parameters();
        let height = Height(2_000_000);
        let block = block_subsidy(height, &network).expect("mainnet subsidy is defined");
        let miner =
            miner_subsidy(height, &network, block).expect("mainnet miner subsidy is defined");
        assert!(
            miner < block,
            "the fixture height must have active non-miner funding"
        );
        let miner = u64::try_from(miner.zatoshis()).expect("miner subsidy is non-negative");

        validate_parent_miner_payout(miner, 1, height.0, &network, "mainnet template")
            .expect("the miner share, rather than the total subsidy, is the payout floor");
    }

    #[test]
    fn parent_coinbase_branch_must_match_the_pinned_schedule() {
        use wcash_zec_parent_nu8::chain::transaction::LockTime;

        let network = NativeZcashNetwork::Regtest.consensus_parameters();
        let height = Height(1);
        assert_eq!(
            NetworkUpgrade::current(&network, height),
            NetworkUpgrade::Nu6_3
        );
        let inputs = || {
            vec![transparent::Input::Coinbase {
                height,
                data: vec![0x51],
                sequence: u32::MAX,
            }]
        };
        let matching = Transaction::test_v6(
            NetworkUpgrade::Nu6_3,
            inputs(),
            Vec::new(),
            LockTime::unlocked(),
            Height(0),
        );
        validate_parent_coinbase_network_upgrade(
            &matching,
            height.0,
            &network,
            "matching template",
        )
        .expect("the configured branch is accepted");

        let wrong = Transaction::test_v5(
            NetworkUpgrade::Nu6_2,
            inputs(),
            Vec::new(),
            LockTime::unlocked(),
            Height(0),
        );
        assert!(validate_parent_coinbase_network_upgrade(
            &wrong,
            height.0,
            &network,
            "wrong template",
        )
        .is_err());
        let pre_ironwood = Transaction::test_v1(inputs(), Vec::new(), LockTime::unlocked());
        let pre_ironwood_error = validate_parent_coinbase_network_upgrade(
            &pre_ironwood,
            1,
            &Network::Mainnet,
            "pre-Ironwood template",
        )
        .expect_err("a correctly encoded pre-Ironwood coinbase must be rejected");
        assert!(
            pre_ironwood_error
                .to_string()
                .contains("requires NU6.3 or later"),
            "the minimum-upgrade gate must reject pre-Ironwood work: {pre_ironwood_error}"
        );
    }

    #[test]
    fn independent_transparent_payout_rejects_extra_non_miner_output() {
        let payout_hash = [0x11; 20];
        let funding_output = transparent_output(Receiver::P2sh([0x22; 20]), 25_000);
        let expected_address = ZcashAddress::from_transparent_p2pkh(NetworkType::Test, payout_hash);
        let prepared_outputs = vec![
            transparent_output(Receiver::P2pkh(payout_hash), 625_010_000),
            funding_output.clone(),
            transparent_output(Receiver::P2pkh([0x33; 20]), 10_000),
        ];
        let validator_outputs = vec![
            transparent_output(Receiver::P2pkh(payout_hash), 625_030_000),
            funding_output,
        ];

        assert!(validate_matching_non_payout_transparent_outputs(
            &prepared_outputs,
            &validator_outputs,
            &expected_address,
            "validator",
        )
        .is_err());
    }

    #[test]
    fn side_chain_absence_cannot_mask_another_pinned_node_error() {
        assert_eq!(
            strict_parent_confirmation_depth([Ok(None), Ok(None)]).unwrap(),
            None
        );
        for error in [
            MinerError::RpcProtocol("malformed second node response".to_owned()),
            MinerError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "second node unavailable",
            )),
        ] {
            assert!(strict_parent_confirmation_depth([Ok(None), Err(error)]).is_err());
        }
    }

    #[test]
    fn committed_parent_status_requires_exact_identity_and_explicit_membership() {
        let hash = "ab".repeat(32);
        for (value, expected) in [
            (
                json!({"state":"side_chain","hash":hash,"height":42}),
                ParentCommittedMembership::SideChain,
            ),
            (
                json!({"state":"best_chain","hash":hash,"height":42,"confirmations":1}),
                ParentCommittedMembership::BestChain,
            ),
            (
                json!({"state":"unknown"}),
                ParentCommittedMembership::Unknown,
            ),
        ] {
            let status = serde_json::from_value(value).expect("strict status shape");
            assert_eq!(
                validate_parent_block_status(status, 42, &hash).unwrap(),
                expected
            );
        }
        for value in [
            json!({"state":"side_chain","hash":"cd".repeat(32),"height":42}),
            json!({"state":"side_chain","hash":hash,"height":43}),
            json!({"state":"best_chain","hash":hash,"height":42,"confirmations":0}),
        ] {
            let status = serde_json::from_value(value).expect("known shape, invalid facts");
            assert!(validate_parent_block_status(status, 42, &hash).is_err());
        }
        for value in [
            json!({"state":"side_chain","hash":hash}),
            json!({"state":"side_chain","hash":hash,"height":42,"confirmations":100}),
            json!({"state":"unknown","hash":hash}),
            json!({"state":"pending"}),
        ] {
            assert!(serde_json::from_value::<ParentBlockStatus>(value).is_err());
        }
    }

    #[test]
    fn parent_confirmation_is_bound_to_the_exact_hash_and_height() {
        let hash = "ab".repeat(32);
        let status = ParentBlockHeaderStatus {
            hash: hash.clone(),
            confirmations: 101,
            height: 42,
        };
        assert_eq!(
            validate_parent_header_status(status, 42, &hash).expect("exact header status"),
            Some(101)
        );

        for confirmations in [-1, 0] {
            let status = ParentBlockHeaderStatus {
                hash: hash.clone(),
                confirmations,
                height: 42,
            };
            assert_eq!(
                validate_parent_header_status(status, 42, &hash)
                    .expect("non-best-chain status is authoritative"),
                None
            );
        }

        let wrong_hash = ParentBlockHeaderStatus {
            hash: "cd".repeat(32),
            confirmations: 1,
            height: 42,
        };
        assert!(validate_parent_header_status(wrong_hash, 42, &hash).is_err());
        let wrong_height = ParentBlockHeaderStatus {
            hash: hash.clone(),
            confirmations: 1,
            height: 43,
        };
        assert!(validate_parent_header_status(wrong_height, 42, &hash).is_err());
        let overflow = ParentBlockHeaderStatus {
            hash: hash.clone(),
            confirmations: i64::from(u32::MAX) + 1,
            height: 42,
        };
        assert!(validate_parent_header_status(overflow, 42, &hash).is_err());
    }

    #[test]
    fn parent_confirmation_aggregation_is_conservative_and_error_aware() {
        let hash = "ab".repeat(32);
        let unknown = classify_parent_header_response(
            Err(MinerError::RpcError {
                endpoint: "node-b".to_string(),
                code: Some(-5),
                message: "Block not found".to_string(),
            }),
            42,
            &hash,
        );
        assert_eq!(
            conservative_parent_confirmation_depth([Ok(Some(100)), unknown])
                .expect("an authoritative unknown is a maturity veto"),
            None
        );

        assert_eq!(
            conservative_parent_confirmation_depth([Ok(Some(101)), Ok(Some(7))])
                .expect("agreeing nodes report the lowest depth"),
            Some(7)
        );

        let wrong_height = validate_parent_header_status(
            ParentBlockHeaderStatus {
                hash: hash.clone(),
                confirmations: 100,
                height: 43,
            },
            42,
            &hash,
        );
        assert!(
            conservative_parent_confirmation_depth([Ok(Some(100)), wrong_height]).is_err(),
            "a malformed response must prevent maturity"
        );

        assert_eq!(
            conservative_parent_confirmation_depth([
                Ok(Some(12)),
                Err(MinerError::Io(std::io::Error::from(
                    std::io::ErrorKind::ConnectionReset,
                ))),
            ])
            .expect("one temporarily unavailable node does not erase an exact observation"),
            Some(12)
        );
        assert!(
            conservative_parent_confirmation_depth([Err(MinerError::Io(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset
            ),))])
            .is_err(),
            "transport-only results cannot mature a winner"
        );
        assert!(
            conservative_parent_confirmation_depth([
                Ok(Some(100)),
                Err(MinerError::RpcHttpStatus(
                    reqwest::StatusCode::SERVICE_UNAVAILABLE,
                )),
            ])
            .is_err(),
            "a reachable HTTP failure must prevent maturity"
        );
    }
    mod recovery_authority {
        include!("native/recovery_authority_tests.rs");
    }
}
