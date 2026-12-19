//! End-to-end native Wcash/Zcash job coordination and durable share journaling.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard,
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use hex::FromHex;
use orchard::{
    keys::{IncomingViewingKey, PreparedIncomingViewingKey},
    note_encryption::IronwoodDomain,
    Address as OrchardAddress,
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use wcash_pool_protocol::{ChainTip, Hex32, MergedChain, WinnerDescriptor};
use wcash_zcash_aux::{
    child_payout_address_commitment, AuxPowProof, ParentCoinbaseRules, Target,
    WCASH_AUXILIARY_CHAIN_ID,
};
use zcash_address::unified::{Container, Receiver};
use zcash_protocol::consensus::NetworkType;
use zebra_chain::{
    amount::MAX_WCASH_COINBASE_VALUE,
    block::{Block, Height},
    parameters::{
        subsidy::{
            block_subsidy, miner_subsidy, wcash_foundation_fund,
            wcash_foundation_fund_output_index, WCASH_FOUNDATION_TEST_FIXTURE_ENABLED,
        },
        Network, NetworkKind,
    },
    primitives::{WcashAddress, WcashAddressKind},
    serialization::{ZcashDeserializeInto, ZcashSerialize},
    transparent,
    work::{
        difficulty::{CompactDifficulty, ExpandedDifficulty, U256},
        equihash::{Solution, WCASH_BLOCK_WIRE_VERSION},
    },
};
use zeroize::{Zeroize, Zeroizing};

use crate::{
    accounting::{
        read_accounting_snapshot_from_reader, AuthenticatedWorker, WorkerAuthenticationProvenance,
    },
    native::{
        native_chain_tip_on_node, submitblock_reason_is_inconclusive, NativeChainTip,
        NativePayoutCommitments, ParentNodeOutcome, ParentSubmissionReport,
    },
    pool_backend::JournalWinnerLifecycle,
    rpc::{RpcEndpoint, ZebraRpcClient, DEFAULT_RPC_TIMEOUT},
    MinerError, NativeGenerationDescriptor, NativePreparationTiming, NativePreparedJob,
    NativeWcashPayoutVerification, NativeZcashConfig, NativeZcashProvider,
    PoolBackendWinnerSnapshot, PoolBackendWinnerTransition, PreparationPhase, ShareProcessor,
    ValidatedNativeShare, NATIVE_JOB_MAX_AGE_SECONDS,
};

const WCASH_OBSOLETE_PROPOSAL_ERROR: &str = concat!(
    "generated Wcash candidate failed proposal validation: ",
    "block could not be full-verified due to: unable to validate block proposal: ",
    "failed semantic verification (proof of work is not checked for proposals): ",
    "proposal is not based on the current best chain tip: ",
    "previous block hash must be the best chain tip"
);

fn normalize_wcash_candidate_error(error: MinerError) -> MinerError {
    match error {
        MinerError::RpcError {
            endpoint,
            code: Some(-32603),
            message,
        } if message == WCASH_OBSOLETE_PROPOSAL_ERROR => MinerError::RpcError {
            endpoint,
            code: Some(-32_001),
            message: "Wcash tip changed during proposal validation; retry createauxblock"
                .to_string(),
        },
        error => error,
    }
}

/// Complete native-node configuration for one frozen dual-mining job.
#[derive(Clone)]
pub struct CoordinatorConfig {
    /// Wcash child node exposing `createauxblock` and `submitauxblock`.
    pub wcash_node: RpcEndpoint,
    /// Expected child genesis hash in conventional RPC display order.
    pub expected_wcash_genesis_hash: String,
    /// Parent template and proposal-validation node set.
    pub zcash: NativeZcashConfig,
    /// Wcash address that receives the child coinbase.
    pub wcash_payout_address: String,
    /// Read-only incoming capability required for a private Ironwood recipient.
    ///
    /// This value can recognize incoming notes but cannot authorize spending.
    /// Use [`WcashIncomingViewingKey::read_private_file`] at the process boundary;
    /// never place its raw encoding in arguments, environment variables, or logs.
    pub wcash_payout_incoming_viewing_key: Option<WcashIncomingViewingKey>,
    /// Auxiliary-tree nonce; one-child native jobs normally use zero.
    pub auxiliary_nonce: u32,
}

/// A failed durable-winner reconciliation attempt with its mining impact.
///
/// The flag distinguishes blocked winner delivery from a status-only audit
/// failure for operations and settlement monitoring. Both leave unrelated
/// current-job share admission available because the exact winner bytes are
/// already durable; neither can create a reward transition without node proof.
#[derive(Debug)]
pub struct PoolWinnerReconciliationError {
    source: MinerError,
    submission_blocked: bool,
}

impl PoolWinnerReconciliationError {
    fn new(source: MinerError, submission_blocked: bool) -> Self {
        Self {
            source,
            submission_blocked,
        }
    }

    /// Returns true when exact durable winner delivery remains blocked.
    pub const fn submission_blocked(&self) -> bool {
        self.submission_blocked
    }

    /// Returns the underlying reconciliation failure.
    pub const fn miner_error(&self) -> &MinerError {
        &self.source
    }
}

impl fmt::Display for PoolWinnerReconciliationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(formatter)
    }
}

impl std::error::Error for PoolWinnerReconciliationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl fmt::Debug for CoordinatorConfig {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CoordinatorConfig")
            .field("wcash_node", &self.wcash_node)
            .field(
                "expected_wcash_genesis_hash",
                &self.expected_wcash_genesis_hash,
            )
            .field("zcash", &self.zcash)
            .field("wcash_payout_address", &"[REDACTED]")
            .field(
                "wcash_payout_incoming_viewing_key",
                &self
                    .wcash_payout_incoming_viewing_key
                    .as_ref()
                    .map(|_| "[REDACTED]"),
            )
            .field("auxiliary_nonce", &self.auxiliary_nonce)
            .finish()
    }
}

impl CoordinatorConfig {
    /// Validates the configured Wcash payout authority and returns the exact
    /// canonical recipient commitment used by native backend jobs.
    ///
    /// This preflight consumes no node state and exposes neither the recipient
    /// nor its read-only incoming capability. It exists so an operator can pin
    /// a backend journal to the same authority before opening a mining socket.
    pub fn validated_wcash_payout_commitment(&self) -> Result<[u8; 32], MinerError> {
        let (_, payout, _) = validate_wcash_payout_configuration(
            &self.wcash_payout_address,
            &self.expected_wcash_genesis_hash,
            self.wcash_payout_incoming_viewing_key.clone(),
        )?;
        Ok(child_payout_address_commitment(&payout.encode()))
    }
}

/// A read-only Wcash Ironwood incoming viewing capability.
///
/// This type deliberately exposes no raw-byte getter and cannot authorize a
/// transaction. It is accepted only from a bounded, owner-private regular file
/// or from raw bytes supplied by an embedding secret manager.
#[derive(Clone)]
pub struct WcashIncomingViewingKey(Arc<IncomingViewingKey>);

impl fmt::Debug for WcashIncomingViewingKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("WcashIncomingViewingKey([REDACTED])")
    }
}

impl WcashIncomingViewingKey {
    /// Parses the 64-byte raw Orchard incoming-viewing-key encoding.
    pub fn from_raw_bytes(mut bytes: [u8; 64]) -> Result<Self, MinerError> {
        let incoming_viewing_key = Option::from(IncomingViewingKey::from_bytes(&bytes));
        bytes.zeroize();
        incoming_viewing_key.map(Arc::new).map(Self).ok_or_else(|| {
            MinerError::InvalidRequest(
                "Wcash payout incoming viewing key is not a canonical raw Orchard IVK".to_string(),
            )
        })
    }

    /// Reads exactly one hexadecimal raw IVK from a private credential file.
    ///
    /// On Unix, the file must be owned by the effective user, have exactly one
    /// hard link, and grant no group/other access. Its parent directory must
    /// also be owned by the effective user and not group/other writable. These
    /// checks are compatible with systemd `LoadCredential=` files.
    pub fn read_private_file(path: impl AsRef<Path>) -> Result<Self, MinerError> {
        read_private_wcash_ivk(path.as_ref())
    }
}

#[derive(Clone)]
enum WcashPayoutAuthority {
    Transparent,
    Ironwood {
        recipient: OrchardAddress,
        prepared_ivk: PreparedIncomingViewingKey,
    },
}

/// Long-lived owner of native node clients and the authoritative share journal.
///
/// Opening a supervisor performs crash recovery and acquires the journal lock
/// exactly once. Each subsequent generation reuses that validated state.
pub struct NativeMiningSupervisor {
    config: CoordinatorConfig,
    wcash_network: Network,
    wcash_payout_address: WcashAddress,
    wcash_payout_authority: WcashPayoutAuthority,
    wcash_node: ZebraRpcClient,
    zcash: NativeZcashProvider,
    journal: Arc<ShareJournal>,
    generation_preparation: Mutex<()>,
    next_auxiliary_nonce: AtomicU64,
    pending_candidate_retirement: Mutex<Option<ChildCandidateLease>>,
    outbox_retry: Arc<OutboxRetryState>,
    initial_outbox_recovery_complete: AtomicBool,
}

/// A fully prepared dual-chain job and its submission backend.
pub struct NativeMiningCoordinator {
    wcash_node: ZebraRpcClient,
    zcash: NativeZcashProvider,
    job: NativePreparedJob,
    generation_descriptor: NativeGenerationDescriptor,
    child_candidate_bytes: Arc<[u8]>,
    child_height: u32,
    child_previous_hash: String,
    child_candidate_lease: ChildCandidateLease,
    candidate_created_at: Instant,
    freshness: Mutex<JobFreshness>,
    pool_zcash_current: AtomicBool,
    outbox_retry: Arc<OutboxRetryState>,
    journal: Arc<ShareJournal>,
}

/// One validated, move-only child candidate waiting for a fresh Zcash parent.
///
/// It retains its creating supervisor and secret retirement capability. It is
/// neither an active job nor a cloneable lease; unused work must be retired.
pub struct NativePreparedChild {
    supervisor: Arc<NativeMiningSupervisor>,
    child: Option<Box<ValidatedNativeChild>>,
}

impl fmt::Debug for NativePreparedChild {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NativePreparedChild")
            .field("ready_age", &self.ready_age())
            .field("fresh", &self.is_fresh())
            .finish_non_exhaustive()
    }
}

impl NativePreparedChild {
    /// Returns age since before acquisition, without resetting the child clock.
    pub fn ready_age(&self) -> Option<Duration> {
        self.child
            .as_ref()
            .map(|child| Instant::now().saturating_duration_since(child.acquired_at))
    }

    /// Tests the original ready deadline without making any RPC.
    pub fn is_fresh(&self) -> bool {
        self.child
            .as_ref()
            .is_some_and(|child| child.ensure_fresh_at(Instant::now()).is_ok())
    }

    /// Consumes this child once, retaining all fresh parent and final tip checks.
    pub fn prepare_generation_timed(
        mut self,
        timing: &mut NativePreparationTiming,
    ) -> Result<NativeMiningCoordinator, MinerError> {
        let child = self
            .child
            .take()
            .ok_or(MinerError::PrefetchedChildExpired)?;
        self.supervisor
            .prepare_generation_with_child_timed(Some(*child), timing)
    }

    /// Retires only this unused lease; a failed call retains it for retry.
    pub fn retire(&mut self) -> Result<GenerationRetirement, MinerError> {
        let Some(child) = self.child.as_ref() else {
            return Ok(GenerationRetirement::Retired);
        };
        let result = retire_child_candidate(&self.supervisor.wcash_node, &child.lease)?;
        self.child.take();
        Ok(result)
    }
}

struct ValidatedNativeChild {
    child: ChildTemplate,
    child_hash: [u8; 32],
    child_target: Target,
    child_previous_hash: [u8; 32],
    child_candidate_bytes: Arc<[u8]>,
    child_payout: ValidatedWcashCandidatePayout,
    child_coinbase_txid_le: [u8; 32],
    lease: ChildCandidateLease,
    acquired_at: Instant,
    ready_deadline: Option<Instant>,
}

impl ValidatedNativeChild {
    fn ensure_fresh_at(&self, now: Instant) -> Result<(), MinerError> {
        if self.ready_deadline.is_some_and(|deadline| now >= deadline) {
            return Err(MinerError::PrefetchedChildExpired);
        }
        Ok(())
    }

    fn ensure_parent_retry_fresh_at(&self, now: Instant) -> Result<(), MinerError> {
        self.ensure_fresh_at(now)?;
        // Baseline acquisition has no ready-cache deadline. Its optional parent
        // retry still gets the same bound, measured before the original RPC.
        if now >= self.acquired_at + MAX_PREFETCHED_CHILD_AGE {
            return Err(MinerError::PrefetchedChildExpired);
        }
        Ok(())
    }
}

struct OutboxRetryState {
    last_maintenance: Mutex<Instant>,
    requested: AtomicBool,
    in_progress: AtomicBool,
    maintenance_cursor: AtomicUsize,
}

impl OutboxRetryState {
    fn new() -> Self {
        Self {
            last_maintenance: Mutex::new(Instant::now()),
            requested: AtomicBool::new(false),
            in_progress: AtomicBool::new(false),
            maintenance_cursor: AtomicUsize::new(0),
        }
    }
}

/// One exact consensus block produced by a validated merged-mining share.
#[derive(Clone, Eq, PartialEq)]
pub struct NativeWinnerBlock {
    block_hash_le: [u8; 32],
    block_bytes: Vec<u8>,
}

impl fmt::Debug for NativeWinnerBlock {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NativeWinnerBlock")
            .field("block_hash_le", &hex::encode(self.block_hash_le))
            .field("block_bytes_len", &self.block_bytes.len())
            .finish()
    }
}

impl NativeWinnerBlock {
    /// Returns the winning block hash in raw consensus byte order.
    pub const fn block_hash_le(&self) -> [u8; 32] {
        self.block_hash_le
    }

    /// Returns the exact canonical block bytes submitted to this chain.
    pub fn block_bytes(&self) -> &[u8] {
        &self.block_bytes
    }
}

/// Exact independently classified winner material for one validated share.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeWinnerMaterial {
    job_id: [u8; 32],
    wcash: Option<NativeWinnerBlock>,
    zcash: Option<NativeWinnerBlock>,
}

impl NativeWinnerMaterial {
    /// Returns the frozen generation that produced this material.
    pub const fn job_id(&self) -> [u8; 32] {
        self.job_id
    }

    /// Returns the completed Wcash block only when the Wcash target was met.
    pub const fn wcash(&self) -> Option<&NativeWinnerBlock> {
        self.wcash.as_ref()
    }

    /// Returns the completed Zcash block only when the Zcash target was met.
    pub const fn zcash(&self) -> Option<&NativeWinnerBlock> {
        self.zcash.as_ref()
    }
}

/// Final cache disposition of a stopped native mining generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GenerationRetirement {
    /// The candidate was removed, or was already absent after a retry/restart.
    Retired,
    /// A durable Wcash winner still references this candidate.
    RetainedForWcashWinner,
    /// A canonically decoded submission already began at the Wcash node.
    RetainedForSubmission,
}

#[derive(Clone, Eq, PartialEq)]
struct ChildCandidateLease {
    hash: String,
    retire_token: String,
}

impl fmt::Debug for ChildCandidateLease {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ChildCandidateLease")
            .field("hash", &self.hash)
            .field("retire_token", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum RetireAuxBlockResponse {
    Retired,
    AlreadyAbsent,
    SubmissionStarted,
}

/// Operator-visible durable winner-outbox counts.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WinnerOutboxStatus {
    /// Wcash blocks retained until the configured confirmation depth.
    pub pending_wcash: usize,
    /// Zcash blocks retained until the configured confirmation depth.
    pub pending_zcash: usize,
    /// Retained blocks currently observed on a pinned node's best chain.
    pub observed: usize,
    /// Wcash blocks quarantined behind a conflicting AuxPoW witness.
    pub quarantined: usize,
    /// Confirmation depth required before an outbox entry is retired.
    pub retention_confirmations: u32,
}

#[derive(Clone, Copy, Debug)]
struct JobFreshness {
    active: bool,
    last_checked: Instant,
    replacement_requested: bool,
}

/// Admission state for a retained pool generation.
///
/// A merged-mining header can remain useful to one chain after the other
/// chain advances. Pool workers keep that exact generation available while a
/// replacement is prepared, but request immediate rotation so both chains are
/// covered again as soon as a newly proposal-validated job is ready.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PoolGenerationCurrentness {
    /// Both frozen chain predecessors are still current.
    Current,
    /// Exactly one chain check succeeded; rotate while retaining the other.
    OneChainUnavailable,
}

// Refresh before the common 55-second S-NOMP/ASIC liveness rebroadcast interval.
// A fresh child and independently proposal-validated parent are required: merely
// replaying the same header could restart a miner's duplicate nonce search.
const MAX_JOB_AGE: Duration = Duration::from_secs(NATIVE_JOB_MAX_AGE_SECONDS);
const MAX_PREFETCHED_CHILD_AGE: Duration = Duration::from_secs(45);
const TIP_RECHECK_INTERVAL: Duration = Duration::from_millis(250);
const OUTBOX_RETRY_INTERVAL: Duration = Duration::from_secs(15);
const OUTBOX_MAINTENANCE_BATCH_SIZE: usize = 2;
const MAX_CHILD_BLOCK_BYTES: usize = 2_000_000;
const WINNER_RETENTION_CONFIRMATIONS: u32 = 100;

impl NativeMiningSupervisor {
    fn retry_pending_candidate_retirement(&self) -> Result<(), MinerError> {
        let pending = self
            .pending_candidate_retirement
            .lock()
            .map_err(|_| coordinator_mutex_error("pending candidate retirement"))?
            .take();
        let Some(lease) = pending else {
            return Ok(());
        };

        match retire_child_candidate(&self.wcash_node, &lease) {
            Ok(_) => Ok(()),
            Err(error) => {
                *self
                    .pending_candidate_retirement
                    .lock()
                    .map_err(|_| coordinator_mutex_error("pending candidate retirement"))? =
                    Some(lease);
                Err(error)
            }
        }
    }

    fn retire_failed_preparation(&self, lease: ChildCandidateLease) {
        if let Err(error) = retire_child_candidate(&self.wcash_node, &lease) {
            if crate::diagnostics::native_backend_mode() {
                crate::diagnostics::native_backend_warning(
                    "backend_unpublished_candidate_retirement",
                    Some(&error),
                );
            } else {
                eprintln!(
                    "failed to retire an unpublished native child generation: {error}; no new candidate will be requested until retirement is retried"
                );
            }
            match self.pending_candidate_retirement.lock() {
                Ok(mut pending) => {
                    debug_assert!(pending.is_none());
                    *pending = Some(lease);
                }
                Err(_) => {
                    if crate::diagnostics::native_backend_mode() {
                        crate::diagnostics::native_backend_warning(
                            "backend_retirement_state_unavailable",
                            None,
                        );
                    } else {
                        eprintln!(
                            "pending candidate retirement mutex is poisoned; stop this supervisor before issuing more work"
                        );
                    }
                }
            }
        }
    }

    /// Opens and crash-recovers one durable journal for this process lifetime.
    pub fn open(
        mut config: CoordinatorConfig,
        journal_path: impl AsRef<Path>,
    ) -> Result<Self, MinerError> {
        if config.wcash_payout_address.is_empty()
            || config.wcash_payout_address.len() > 1_024
            || config
                .wcash_payout_address
                .bytes()
                .any(|byte| byte.is_ascii_control())
        {
            return Err(MinerError::InvalidRequest(
                "Wcash payout address is malformed".to_string(),
            ));
        }
        if !config.wcash_node.is_loopback() {
            return Err(MinerError::RpcConfiguration(
                "the Wcash template node must be loopback: it chooses the child coinbase recipient"
                    .to_string(),
            ));
        }

        parse_display_hash(
            &config.expected_wcash_genesis_hash,
            "expected Wcash genesis hash",
        )?;
        let incoming_viewing_key = config.wcash_payout_incoming_viewing_key.take();
        let (wcash_network, wcash_payout_address, wcash_payout_authority) =
            validate_wcash_payout_configuration(
                &config.wcash_payout_address,
                &config.expected_wcash_genesis_hash,
                incoming_viewing_key,
            )?;
        let journal = Arc::new(ShareJournal::open(journal_path)?);
        let wcash_node = ZebraRpcClient::new(config.wcash_node.clone(), DEFAULT_RPC_TIMEOUT)?;
        let zcash = NativeZcashProvider::connect(config.zcash.clone())?;
        let generation_count = journal.generation_count()?;
        let next_auxiliary_nonce = u64::from(config.auxiliary_nonce)
            .checked_add(generation_count)
            .filter(|nonce| *nonce <= u64::from(u32::MAX))
            .ok_or_else(|| {
                MinerError::InvalidRequest(
                    "the configured auxiliary nonce plus durable generation count exceeds 32 bits"
                        .to_string(),
                )
            })?;
        let next_auxiliary_nonce = AtomicU64::new(next_auxiliary_nonce);
        Ok(Self {
            config,
            wcash_network,
            wcash_payout_address,
            wcash_payout_authority,
            wcash_node,
            zcash,
            journal,
            generation_preparation: Mutex::new(()),
            next_auxiliary_nonce,
            pending_candidate_retirement: Mutex::new(None),
            outbox_retry: Arc::new(OutboxRetryState::new()),
            initial_outbox_recovery_complete: AtomicBool::new(false),
        })
    }

    /// Creates, proposal-validates, and durably activates one fresh generation.
    pub fn prepare_generation(&self) -> Result<NativeMiningCoordinator, MinerError> {
        self.prepare_generation_timed(&mut NativePreparationTiming::new())
    }

    /// Prepares a generation while recording fixed, local phase durations.
    ///
    /// The pool caller finishes the timing record after durable actor activation.
    /// Recording adds no RPC and never enters the independent winner workers.
    pub fn prepare_generation_timed(
        &self,
        timing: &mut NativePreparationTiming,
    ) -> Result<NativeMiningCoordinator, MinerError> {
        self.prepare_generation_with_child_timed(None, timing)
    }

    /// Acquires one owned child ahead of the next parent refresh.
    ///
    /// This creates no parent job, journal activation or native job lease.
    /// Callers must retain a bounded ownership permit and retire unused work.
    /// A supervisor may have only one outstanding prefetched child. Its caller
    /// must serialize acquisition and parent preparation on one control worker;
    /// it must not run baseline preparation while retaining another ready child.
    pub fn prepare_child_candidate_timed(
        self: &Arc<Self>,
        timing: &mut NativePreparationTiming,
    ) -> Result<NativePreparedChild, MinerError> {
        let _preparation = self
            .generation_preparation
            .lock()
            .map_err(|_| coordinator_mutex_error("native child preparation"))?;
        timing.enter(PreparationPhase::NetworkIdentity);
        // Normal background acquisition follows an identity-checked full job.
        // A first standalone caller still checks the node before allocation;
        // consuming any ready child repeats the full original identity checks.
        if !self
            .initial_outbox_recovery_complete
            .load(Ordering::Acquire)
        {
            require_wcash_network_identity(
                &self.wcash_node,
                &self.config.expected_wcash_genesis_hash,
            )?;
        }
        timing.enter(PreparationPhase::CandidateRetirement);
        self.retry_pending_candidate_retirement()?;
        let child = self.acquire_child_candidate_timed(timing, true)?;
        Ok(NativePreparedChild {
            supervisor: Arc::clone(self),
            child: Some(Box::new(child)),
        })
    }

    fn acquire_child_candidate_timed(
        &self,
        timing: &mut NativePreparationTiming,
        prefetched: bool,
    ) -> Result<ValidatedNativeChild, MinerError> {
        let acquired_at = Instant::now();
        let ready_deadline = prefetched.then_some(acquired_at + MAX_PREFETCHED_CHILD_AGE);
        timing.enter(PreparationPhase::WcashCandidate);
        // This is a node-owned, pre-publication stale-tip policy, not a shorter
        // transport timeout. Always consume its complete response: a successful
        // reply owns an exact candidate and retirement capability.
        let params = if prefetched {
            json!([self.config.wcash_payout_address.clone(), {"mode":"speculative"}])
        } else {
            json!([self.config.wcash_payout_address.clone()])
        };
        // Semantic verification can observe a new state tip before the node's
        // tip watch catches up. Only its exact obsolete-predecessor rejection
        // is a retry, before any candidate lease is returned to this backend.
        let child: ChildTemplate = self
            .wcash_node
            .call("createauxblock", params)
            .map_err(normalize_wcash_candidate_error)?;
        timing.set_wcash_height(child.height);
        timing.enter(PreparationPhase::WcashDecode);
        let child_hash = parse_display_hash(&child.hash, "createauxblock hash")?;
        parse_canonical_capability(&child.retire_token, "createauxblock retiretoken")?;
        let child_candidate_lease = ChildCandidateLease {
            hash: child.hash.clone(),
            retire_token: child.retire_token.clone(),
        };
        let mut preparation_guard = CandidatePreparationGuard {
            supervisor: self,
            lease: Some(child_candidate_lease.clone()),
        };
        if child.chain_id != WCASH_AUXILIARY_CHAIN_ID {
            return Err(MinerError::InvalidParentTemplate(format!(
                "Wcash node returned chain id 0x{:08x}, expected 0x{WCASH_AUXILIARY_CHAIN_ID:08x}",
                child.chain_id
            )));
        }
        if child.height == 0 {
            return Err(MinerError::InvalidParentTemplate(
                "Wcash auxiliary candidate height is zero".to_string(),
            ));
        }
        let child_candidate_bytes =
            decode_bounded_hex(&child.data, "createauxblock data", MAX_CHILD_BLOCK_BYTES)?;
        let child_candidate: Block = child_candidate_bytes
            .as_slice()
            .zcash_deserialize_into()
            .map_err(|error| {
                MinerError::InvalidParentTemplate(format!(
                    "invalid createauxblock candidate bytes: {error}"
                ))
            })?;
        if child_candidate.zcash_serialize_to_vec()? != child_candidate_bytes {
            return Err(MinerError::InvalidParentTemplate(
                "createauxblock candidate is not canonically serialized".to_string(),
            ));
        }
        if child_candidate.hash().0 != child_hash {
            return Err(MinerError::InvalidParentTemplate(
                "createauxblock data does not match its advertised hash".to_string(),
            ));
        }
        if child_candidate.header.version != WCASH_BLOCK_WIRE_VERSION
            || !child_candidate
                .header
                .solution
                .as_wcash()
                .is_some_and(|witness| witness.is_empty())
        {
            return Err(MinerError::InvalidParentTemplate(
                "createauxblock data is not a proof-free Wcash candidate".to_string(),
            ));
        }
        let child_target = parse_display_target(&child.target)?;
        let child_bits = CompactDifficulty::from_hex(&child.bits).map_err(|error| {
            MinerError::InvalidParentTemplate(format!("invalid createauxblock bits: {error}"))
        })?;
        let child_expanded = ExpandedDifficulty::from_hex(&child.target).map_err(|error| {
            MinerError::InvalidParentTemplate(format!("invalid createauxblock target: {error}"))
        })?;
        if child_bits.to_expanded() != Some(child_expanded) {
            return Err(MinerError::InvalidParentTemplate(
                "createauxblock bits and target describe different difficulties".to_string(),
            ));
        }
        let child_previous_hash = parse_display_hash(
            &child.previous_block_hash,
            "createauxblock previousblockhash",
        )?;
        if child_candidate.header.previous_block_hash.0 != child_previous_hash
            || child_candidate.header.difficulty_threshold != child_bits
            || child_candidate.coinbase_height().map(u32::from) != Some(child.height)
        {
            return Err(MinerError::InvalidParentTemplate(
                "createauxblock metadata does not match its serialized candidate".to_string(),
            ));
        }
        timing.enter(PreparationPhase::WcashPayout);
        let child_payout = validate_wcash_candidate_payout_with_authority(
            &child_candidate,
            &self.wcash_payout_address,
            &self.wcash_payout_authority,
            &self.wcash_network,
            child.coinbase_value,
            child.height,
        )?;
        timing.enter(PreparationPhase::WcashDecode);
        let child_coinbase_txid_le = child_candidate
            .transactions
            .first()
            .ok_or_else(|| {
                MinerError::InvalidParentTemplate(
                    "validated createauxblock candidate has no coinbase transaction".to_string(),
                )
            })?
            .hash()
            .0;

        let prepared = ValidatedNativeChild {
            child,
            child_hash,
            child_target,
            child_previous_hash,
            child_candidate_bytes: child_candidate_bytes.into(),
            child_payout,
            child_coinbase_txid_le,
            lease: child_candidate_lease,
            acquired_at,
            ready_deadline,
        };
        prepared.ensure_fresh_at(Instant::now())?;
        preparation_guard.disarm();
        Ok(prepared)
    }

    fn prepare_generation_with_child_timed(
        &self,
        prefetched: Option<ValidatedNativeChild>,
        timing: &mut NativePreparationTiming,
    ) -> Result<NativeMiningCoordinator, MinerError> {
        let _preparation = match self.generation_preparation.lock() {
            Ok(preparation) => preparation,
            Err(_) => {
                if let Some(child) = prefetched {
                    self.retire_failed_preparation(child.lease);
                }
                return Err(coordinator_mutex_error("native generation preparation"));
            }
        };
        // The retirement guard drops before the serialization lock, preserving
        // the supervisor's single pending-retirement owner on every failure.
        let mut preparation_guard = CandidatePreparationGuard {
            supervisor: self,
            lease: prefetched.as_ref().map(|child| child.lease.clone()),
        };
        if let Some(child) = prefetched.as_ref() {
            child.ensure_fresh_at(Instant::now())?;
        }
        let config = &self.config;
        let wcash_node = self.wcash_node.clone();
        let zcash = self.zcash.clone();
        let journal = Arc::clone(&self.journal);
        let expected_zcash_genesis_hash = config.zcash.expected_genesis_hash().to_string();

        // Replay each chain independently once after startup. Live winners are
        // submitted by their own generation below, while older unresolved
        // entries move through bounded background maintenance. A stale
        // historical winner must never block every fresh job rotation.
        timing.enter(PreparationPhase::NetworkIdentity);
        let wcash_identity =
            require_wcash_network_identity(&wcash_node, &config.expected_wcash_genesis_hash);
        let zcash_identity = zcash.require_network_identity(&expected_zcash_genesis_hash);
        let initial_outbox_recovery = !self
            .initial_outbox_recovery_complete
            .load(Ordering::Acquire);
        if initial_outbox_recovery && wcash_identity.is_ok() {
            timing.enter(PreparationPhase::Other);
            let pending = journal.all_pending()?;
            retry_pending_winners_with(
                &wcash_node,
                &zcash,
                &journal,
                pending
                    .iter()
                    .filter(|winner| winner.key.chain == WinnerChain::Wcash)
                    .cloned()
                    .collect(),
            )?;
        }
        if initial_outbox_recovery && zcash_identity.is_ok() {
            timing.enter(PreparationPhase::Other);
            let pending = journal.all_pending()?;
            retry_pending_winners_with(
                &wcash_node,
                &zcash,
                &journal,
                pending
                    .into_iter()
                    .filter(|winner| winner.key.chain == WinnerChain::Zcash)
                    .collect(),
            )?;
        }
        wcash_identity?;
        // A transient failure after a prior `createauxblock` must be resolved
        // before another candidate is requested. This makes preparation
        // retries cache-capacity neutral even during a prolonged parent outage.
        timing.enter(PreparationPhase::CandidateRetirement);
        self.retry_pending_candidate_retirement()?;
        zcash_identity?;
        timing.enter(PreparationPhase::ObserverCatchup);
        if let Err(error) = zcash.relay_observer_blocks_to_work_nodes() {
            timing.set_failure_context(zcash.preparation_failure_context(&error));
            return Err(error);
        }
        self.initial_outbox_recovery_complete
            .store(true, Ordering::Release);

        let prepared = match prefetched {
            Some(prepared) => prepared,
            None => self.acquire_child_candidate_timed(timing, false)?,
        };
        preparation_guard.lease = Some(prepared.lease.clone());
        prepared.ensure_fresh_at(Instant::now())?;
        timing.set_wcash_height(prepared.child.height);
        let (job, parent_retry_deadline) = self.prepare_parent_job_for_child_timed(
            &prepared,
            timing,
            |auxiliary_nonce, timing, parent_rules| {
                zcash.prepare_job_timed_with_parent_rules(
                    prepared.child_hash,
                    prepared.child_target,
                    auxiliary_nonce,
                    timing,
                    parent_rules,
                )
            },
        )?;
        let ValidatedNativeChild {
            child,
            child_previous_hash,
            child_candidate_bytes,
            child_payout,
            child_coinbase_txid_le,
            lease: child_candidate_lease,
            ready_deadline,
            ..
        } = prepared;
        let generation_descriptor = job.generation_descriptor(
            child_previous_hash,
            child_coinbase_txid_le,
            child.height,
            child_payout.value_zatoshis,
            child_payout.verification,
            NativePayoutCommitments {
                wcash: child_payout_address_commitment(&self.wcash_payout_address.encode()),
                zcash: config.zcash.expected_parent_payout_commitment(),
            },
        );
        timing.enter(PreparationPhase::CurrentnessFences);
        require_child_candidate_tip(&wcash_node, &child)?;
        if ready_deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(MinerError::PrefetchedChildExpired);
        }
        ensure_parent_retry_deadline_at(parent_retry_deadline, Instant::now())?;
        timing.enter(PreparationPhase::GenerationJournal);
        journal.activate_job(ActiveJournalJob {
            job_id: job.job().job_id().to_string(),
            child_hash_display: child.hash.clone(),
            child_height: child.height,
            parent_height: job.parent_height(),
            child_candidate_bytes: Arc::clone(&child_candidate_bytes),
        })?;
        // Parent workers use indices 0 and 1 in the current two-node layout.
        timing.enter(PreparationPhase::Other);
        wcash_node.prewarm_next_coinbase(2, child.height, child.long_poll_id.clone());
        let candidate_created_at = Instant::now();

        let coordinator = NativeMiningCoordinator {
            wcash_node,
            zcash,
            job,
            generation_descriptor,
            child_candidate_bytes,
            child_height: child.height,
            child_previous_hash: child.previous_block_hash,
            child_candidate_lease,
            candidate_created_at,
            freshness: Mutex::new(JobFreshness {
                active: true,
                last_checked: Instant::now(),
                replacement_requested: false,
            }),
            pool_zcash_current: AtomicBool::new(true),
            outbox_retry: Arc::clone(&self.outbox_retry),
            journal,
        };
        preparation_guard.disarm();
        Ok(coordinator)
    }

    fn prepare_parent_job_for_child_timed<F>(
        &self,
        prepared: &ValidatedNativeChild,
        timing: &mut NativePreparationTiming,
        mut prepare_parent: F,
    ) -> Result<(NativePreparedJob, Option<Instant>), MinerError>
    where
        F: FnMut(
            u32,
            &mut NativePreparationTiming,
            ParentCoinbaseRules,
        ) -> Result<NativePreparedJob, MinerError>,
    {
        let retry_deadline = prepared.acquired_at + MAX_PREFETCHED_CHILD_AGE;
        let parent_rules = ParentCoinbaseRules::for_candidate_height_with_nu8(
            prepared.child.height,
            self.wcash_network
                .wcash_nu7_parent_activation_height()
                .map(u32::from),
            self.wcash_network
                .wcash_nu8_parent_activation_height()
                .map(u32::from),
        )?;
        let mut retried = false;
        loop {
            prepared.ensure_fresh_at(Instant::now())?;
            if retried {
                prepared.ensure_parent_retry_fresh_at(Instant::now())?;
            }
            // A child can outlive its predecessor while waiting for a parent.
            // Keep the exact Wcash fence before every full parent attempt.
            timing.enter(PreparationPhase::CurrentnessFences);
            require_child_candidate_tip(&self.wcash_node, &prepared.child)?;
            let auxiliary_nonce = reserve_auxiliary_nonce(&self.next_auxiliary_nonce)?;
            match prepare_parent(auxiliary_nonce, timing, parent_rules) {
                Err(MinerError::ParentTipMismatch { .. }) if !retried => {
                    // Native parent validation only reports this variant after
                    // proving an exact tip race. Keep this one validated child
                    // instead of retiring it and repeating createauxblock.
                    // No template, proposal result, nonce or lifetime is reused.
                    prepared.ensure_parent_retry_fresh_at(Instant::now())?;
                    retried = true;
                    timing.enter(PreparationPhase::ObserverCatchup);
                    if let Err(error) = self.zcash.relay_observer_blocks_to_work_nodes() {
                        timing.set_failure_context(self.zcash.preparation_failure_context(&error));
                        return Err(error);
                    }
                }
                Ok(job) => {
                    if retried {
                        prepared.ensure_parent_retry_fresh_at(Instant::now())?;
                    }
                    return Ok((job, retried.then_some(retry_deadline)));
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Reconciles one exact backend winner against its own chain only.
    ///
    /// Exact block bytes are already durable before this method can obtain a
    /// snapshot. Pending and explicitly requeued winners are replayed through
    /// idempotent node submission; orphaned, observed, and matured winners use
    /// status-only checks. An orphan can return to the best chain without a
    /// submission, while blindly replaying an obsolete branch would turn an
    /// ordinary reorganization into a permanent backend outage. The caller must
    /// durably compare-and-apply the returned transition through
    /// [`crate::PoolBackendActor`] before treating it as authoritative.
    pub fn reconcile_pool_backend_winner(
        &self,
        snapshot: &PoolBackendWinnerSnapshot,
    ) -> Result<Option<PoolBackendWinnerTransition>, PoolWinnerReconciliationError> {
        let submission_blocked = snapshot.lifecycle().requires_submission();
        match snapshot.winner().chain {
            MergedChain::Wcash => {
                require_wcash_network_identity(
                    &self.wcash_node,
                    &self.config.expected_wcash_genesis_hash,
                )
                .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?;
                reconcile_wcash_pool_winner(&self.wcash_node, snapshot)
            }
            MergedChain::Zcash => reconcile_zcash_pool_winner(&self.zcash, snapshot),
        }
    }
}

fn ensure_parent_retry_deadline_at(
    deadline: Option<Instant>,
    now: Instant,
) -> Result<(), MinerError> {
    if deadline.is_some_and(|deadline| now >= deadline) {
        return Err(MinerError::PrefetchedChildExpired);
    }
    Ok(())
}

fn require_child_candidate_tip(
    wcash_node: &ZebraRpcClient,
    child: &ChildTemplate,
) -> Result<(), MinerError> {
    let expected_child_height = child.height.checked_sub(1).ok_or_else(|| {
        MinerError::InvalidParentTemplate("child height must be positive".to_string())
    })?;
    let child_tip_height: u32 = wcash_node.call("getblockcount", json!([]))?;
    let child_tip: String = wcash_node.call("getbestblockhash", json!([]))?;
    if child_tip_height != expected_child_height
        || !child_tip.eq_ignore_ascii_case(&child.previous_block_hash)
    {
        return Err(MinerError::ChildTipMismatch {
            expected: format!(
                "{} at height {expected_child_height}",
                child.previous_block_hash
            ),
            endpoint: wcash_node.label().to_string(),
            actual: format!("{child_tip} at height {child_tip_height}"),
        });
    }
    Ok(())
}

fn reserve_auxiliary_nonce(counter: &AtomicU64) -> Result<u32, MinerError> {
    let value = counter
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
            (value <= u64::from(u32::MAX)).then_some(value + 1)
        })
        .map_err(|_| {
            MinerError::InvalidRequest(
                "every 32-bit auxiliary nonce was consumed; start a new mining deployment"
                    .to_string(),
            )
        })?;
    u32::try_from(value).map_err(|_| {
        MinerError::InvalidRequest("the reserved auxiliary nonce exceeded 32 bits".to_string())
    })
}

struct CandidatePreparationGuard<'a> {
    supervisor: &'a NativeMiningSupervisor,
    lease: Option<ChildCandidateLease>,
}

impl CandidatePreparationGuard<'_> {
    fn disarm(&mut self) {
        self.lease = None;
    }
}

impl Drop for CandidatePreparationGuard<'_> {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            self.supervisor.retire_failed_preparation(lease);
        }
    }
}

impl NativeMiningCoordinator {
    pub(crate) fn pool_zcash_current(&self) -> bool {
        self.pool_zcash_current.load(Ordering::Acquire)
    }

    pub(crate) fn pool_currentness_probe(
        &self,
    ) -> crate::pool_backend_supervision::NativePoolCurrentnessProbe {
        // Both heights and predecessors were checked by dual-chain preparation;
        // this detached view owns no prepared block, coordinator or child lease.
        crate::pool_backend_supervision::NativePoolCurrentnessProbe::new(
            self.wcash_node.clone(),
            self.zcash.clone(),
            crate::native::NativeChainTip {
                block_hash_le: self.generation_descriptor.wcash_previous_hash_le(),
                height: self.child_height.saturating_sub(1),
            },
            crate::native::NativeChainTip {
                block_hash_le: self.generation_descriptor.zcash_previous_hash_le(),
                height: self.job.parent_height().saturating_sub(1),
            },
            self.candidate_created_at,
        )
    }

    /// Opens a one-shot supervisor and prepares one proposal-gated generation.
    pub fn prepare(
        config: CoordinatorConfig,
        journal_path: impl AsRef<Path>,
    ) -> Result<Self, MinerError> {
        NativeMiningSupervisor::open(config, journal_path)?.prepare_generation()
    }

    /// Returns the exact proposal-gated solver job.
    pub const fn job(&self) -> &NativePreparedJob {
        &self.job
    }

    /// Returns exact proposal-validated metadata for this frozen generation.
    pub const fn generation_descriptor(&self) -> &NativeGenerationDescriptor {
        &self.generation_descriptor
    }

    /// Returns the time left before ordinary shares stop being current.
    ///
    /// The lifetime starts when this exact native candidate is prepared, not
    /// when a downstream pool actor begins advertising it. Consumers which
    /// start a second admission lease must therefore bound that lease by this
    /// remaining duration rather than restarting `MAX_JOB_AGE`.
    pub fn remaining_job_lifetime(&self) -> Duration {
        MAX_JOB_AGE
            .saturating_sub(Instant::now().saturating_duration_since(self.candidate_created_at))
    }

    /// Materializes exact winning blocks for a share validated by this generation.
    ///
    /// An ordinary accepted share returns no chain blocks. A dual-target winner returns both
    /// independently classified blocks. The caller can persist this value atomically with its
    /// durable share receipt before attempting either network submission.
    pub fn materialize_winners(
        &self,
        share: &ValidatedNativeShare,
    ) -> Result<NativeWinnerMaterial, MinerError> {
        materialize_winner_parts(
            self.generation_descriptor.job_id(),
            self.generation_descriptor.wcash_candidate_hash_le(),
            &self.child_candidate_bytes,
            share.job_id(),
            share.wcash_candidate(),
            share.parent_block_hash().into_le_bytes(),
            share.parent_block(),
        )
    }

    /// Stops issuing this generation and releases its node cache slot when safe.
    ///
    /// Callers must first stop the listener and join every accepted share
    /// handler. The mutable borrow enforces that rule for the built-in native
    /// server, whose handlers share this coordinator through an `Arc`.
    pub fn retire_generation(&mut self) -> Result<GenerationRetirement, MinerError> {
        self.freshness
            .get_mut()
            .map_err(|_| coordinator_mutex_error("job freshness"))?
            .active = false;

        if self
            .journal
            .has_pending_wcash_winner(self.job.job().job_id())?
        {
            return Ok(GenerationRetirement::RetainedForWcashWinner);
        }

        retire_child_candidate(&self.wcash_node, &self.child_candidate_lease)
    }

    /// Returns current durable outbox counts for health reporting.
    pub fn outbox_status(&self) -> Result<WinnerOutboxStatus, MinerError> {
        self.journal.status()
    }

    /// Immediately replays the durable winner outbox without checking whether
    /// this coordinator's already-issued mining job is still current.
    ///
    /// One-shot mining uses this after persisting a winner. Submitting that
    /// winner can advance either chain tip, so coupling the flush to
    /// [`Self::assert_current`] would turn a successful submission into a
    /// false stale-job failure.
    pub fn flush_winner_outbox(&self) -> Result<(), MinerError> {
        self.request_outbox_retry();
        self.retry_pending_if_due()
    }

    /// Fails closed if the child candidate expired or either exact chain tip changed.
    pub fn assert_current(&self) -> Result<(), MinerError> {
        let now = Instant::now();
        let mut freshness = self
            .freshness
            .lock()
            .map_err(|_| coordinator_mutex_error("job freshness"))?;
        if !freshness.active {
            return Err(MinerError::StaleNativeJob(
                "the job was already deactivated".to_string(),
            ));
        }
        if now.saturating_duration_since(self.candidate_created_at) >= MAX_JOB_AGE {
            freshness.active = false;
            return Err(MinerError::StaleNativeJob(format!(
                "the native job reached its {}-second fresh-work lifetime",
                MAX_JOB_AGE.as_secs()
            )));
        }
        if now.saturating_duration_since(freshness.last_checked) < TIP_RECHECK_INTERVAL {
            return Ok(());
        }

        let (child, parent) = self.check_chain_tips();
        match (child, parent) {
            (Ok(()), Ok(())) => {
                freshness.last_checked = now;
                freshness.replacement_requested = false;
                Ok(())
            }
            (Err(error), _) | (_, Err(error)) => {
                if matches!(
                    &error,
                    MinerError::ChildTipMismatch { .. } | MinerError::ParentTipMismatch { .. }
                ) {
                    freshness.active = false;
                }
                freshness.replacement_requested = true;
                Err(error)
            }
        }
    }

    /// Refreshes pool admission without discarding work that remains useful
    /// to one side of the merge-mined pair.
    ///
    /// New generations still pass the strict dual-chain proposal gate. This
    /// method only governs the short handoff after an already-admitted job
    /// loses one predecessor. If either chain remains current, exact shares
    /// continue through validation while the supervisor prepares a
    /// replacement. Once neither check succeeds, admission fails closed.
    pub(crate) fn refresh_pool_currentness(&self) -> Result<PoolGenerationCurrentness, MinerError> {
        let now = Instant::now();
        let mut freshness = self
            .freshness
            .lock()
            .map_err(|_| coordinator_mutex_error("job freshness"))?;
        if !freshness.active {
            return Err(MinerError::StaleNativeJob(
                "the job was already deactivated".to_string(),
            ));
        }
        if now.saturating_duration_since(self.candidate_created_at) >= MAX_JOB_AGE {
            freshness.active = false;
            return Err(MinerError::StaleNativeJob(format!(
                "the native job reached its {}-second fresh-work lifetime",
                MAX_JOB_AGE.as_secs()
            )));
        }
        if now.saturating_duration_since(freshness.last_checked) < TIP_RECHECK_INTERVAL {
            return Ok(if freshness.replacement_requested {
                PoolGenerationCurrentness::OneChainUnavailable
            } else {
                PoolGenerationCurrentness::Current
            });
        }

        let result = classify_pool_generation_currentness(self.check_chain_tips());
        freshness.last_checked = now;
        match result {
            Ok(PoolGenerationCurrentness::Current) => {
                freshness.replacement_requested = false;
            }
            Ok(PoolGenerationCurrentness::OneChainUnavailable) => {
                freshness.replacement_requested = true;
            }
            Err(_) => {
                freshness.active = false;
                freshness.replacement_requested = true;
            }
        }
        result
    }

    fn check_chain_tips(&self) -> (Result<(), MinerError>, Result<(), MinerError>) {
        thread::scope(|scope| {
            let child = scope.spawn(|| self.check_child_tip());
            let parent = scope.spawn(|| self.zcash.assert_current(&self.job));
            let results = (
                child.join().unwrap_or_else(|_| {
                    Err(MinerError::InvalidParentTemplate(
                        "child tip-check worker panicked".to_string(),
                    ))
                }),
                parent.join().unwrap_or_else(|_| {
                    Err(MinerError::InvalidParentTemplate(
                        "parent tip-check worker panicked".to_string(),
                    ))
                }),
            );
            self.pool_zcash_current
                .store(results.1.is_ok(), Ordering::Release);
            results
        })
    }

    fn check_child_tip(&self) -> Result<(), MinerError> {
        let expected_height = self.child_height.checked_sub(1).ok_or_else(|| {
            MinerError::InvalidParentTemplate("child height must be positive".to_string())
        })?;
        let actual_height: u32 = self.wcash_node.call("getblockcount", json!([]))?;
        let actual_hash: String = self.wcash_node.call("getbestblockhash", json!([]))?;
        if actual_height != expected_height
            || !actual_hash.eq_ignore_ascii_case(&self.child_previous_hash)
        {
            return Err(MinerError::ChildTipMismatch {
                expected: format!("{} at height {expected_height}", self.child_previous_hash),
                endpoint: self.wcash_node.label().to_string(),
                actual: format!("{actual_hash} at height {actual_height}"),
            });
        }
        Ok(())
    }

    fn retry_pending_winners(&self, winners: Vec<PendingWinner>) -> Result<(), MinerError> {
        retry_pending_winners_with(&self.wcash_node, &self.zcash, &self.journal, winners)
    }

    fn request_outbox_retry(&self) {
        self.outbox_retry.requested.store(true, Ordering::Release);
    }

    fn retry_pending_if_due(&self) -> Result<(), MinerError> {
        if self
            .outbox_retry
            .in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let _in_progress = OutboxRetryGuard(&self.outbox_retry.in_progress);
        let retry_requested = self.outbox_retry.requested.swap(false, Ordering::AcqRel);
        let now = Instant::now();
        let mut last_retry = self
            .outbox_retry
            .last_maintenance
            .lock()
            .map_err(|_| coordinator_mutex_error("outbox retry schedule"))?;
        let maintenance_due = now.saturating_duration_since(*last_retry) >= OUTBOX_RETRY_INTERVAL;
        if !retry_requested && !maintenance_due {
            return Ok(());
        }
        if maintenance_due {
            *last_retry = now;
        }
        drop(last_retry);

        let maintenance_cursor = self
            .outbox_retry
            .maintenance_cursor
            .fetch_add(OUTBOX_MAINTENANCE_BATCH_SIZE, Ordering::Relaxed);
        let winners = pending_winners_for_retry(
            self.journal.all_pending()?,
            retry_requested.then_some(self.job.job().job_id()),
            maintenance_due,
            maintenance_cursor,
        );
        self.retry_pending_winners(winners)
    }
}

fn classify_pool_generation_currentness(
    (child, parent): (Result<(), MinerError>, Result<(), MinerError>),
) -> Result<PoolGenerationCurrentness, MinerError> {
    match (child, parent) {
        (Ok(()), Ok(())) => Ok(PoolGenerationCurrentness::Current),
        (Ok(()), Err(_)) | (Err(_), Ok(())) => Ok(PoolGenerationCurrentness::OneChainUnavailable),
        (Err(error), Err(_)) => Err(error),
    }
}

#[allow(clippy::too_many_arguments)]
fn materialize_winner_parts(
    expected_job_id: [u8; 32],
    wcash_candidate_hash_le: [u8; 32],
    child_candidate_bytes: &[u8],
    share_job_id: [u8; 32],
    wcash_candidate: Option<&crate::SolvedAuxPow>,
    parent_block_hash_le: [u8; 32],
    parent_block: Option<&[u8]>,
) -> Result<NativeWinnerMaterial, MinerError> {
    if share_job_id != expected_job_id {
        return Err(MinerError::InvalidRequest(
            "validated share belongs to a different native generation".to_string(),
        ));
    }

    let wcash = wcash_candidate
        .map(|winner| {
            complete_wcash_candidate(
                child_candidate_bytes,
                &display_hash(wcash_candidate_hash_le),
                winner.encoded_proof(),
            )
            .map(|block_bytes| NativeWinnerBlock {
                block_hash_le: wcash_candidate_hash_le,
                block_bytes,
            })
        })
        .transpose()?;
    let zcash = parent_block.map(|block_bytes| NativeWinnerBlock {
        block_hash_le: parent_block_hash_le,
        block_bytes: block_bytes.to_vec(),
    });

    Ok(NativeWinnerMaterial {
        job_id: share_job_id,
        wcash,
        zcash,
    })
}

struct OutboxRetryGuard<'a>(&'a AtomicBool);

impl Drop for OutboxRetryGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn require_wcash_network_identity(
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

fn validate_wcash_payout_configuration(
    encoded: &str,
    expected_genesis_hash: &str,
    incoming_viewing_key: Option<WcashIncomingViewingKey>,
) -> Result<(Network, WcashAddress, WcashPayoutAuthority), MinerError> {
    let payout = WcashAddress::try_from_encoded(encoded).map_err(|error| {
        MinerError::InvalidRequest(format!("invalid Wcash payout address: {error}"))
    })?;
    if WCASH_FOUNDATION_TEST_FIXTURE_ENABLED && payout.network() != NetworkType::Regtest {
        return Err(MinerError::InvalidRequest(
            "wcash-funding-test-fixture coordinator accepts only isolated WcashRegtest".to_string(),
        ));
    }
    let network = match payout.network() {
        NetworkType::Test => Network::new_wcash_testnet(),
        NetworkType::Regtest => Network::new_wcash_regtest(),
        NetworkType::Main => Network::try_new_wcash_mainnet().map_err(|error| {
            MinerError::InvalidRequest(format!("Wcash mainnet payouts are unavailable: {error}"))
        })?,
    };
    if !network
        .genesis_hash()
        .to_string()
        .eq_ignore_ascii_case(expected_genesis_hash)
    {
        return Err(MinerError::InvalidRequest(
            "Wcash payout address network does not match the pinned child genesis".to_string(),
        ));
    }
    let authority = match payout.kind() {
        WcashAddressKind::P2pkh(_) | WcashAddressKind::P2sh(_) => {
            if incoming_viewing_key.is_some() {
                return Err(MinerError::InvalidRequest(
                    "a Wcash incoming viewing key must not be configured for a transparent payout"
                        .to_string(),
                ));
            }
            WcashPayoutAuthority::Transparent
        }
        WcashAddressKind::Unified(address) => {
            let raw_receiver = address
                .items()
                .iter()
                .find_map(|receiver| match receiver {
                    Receiver::Orchard(raw) => Some(*raw),
                    _ => None,
                })
                .ok_or_else(|| {
                    MinerError::InvalidRequest(
                        "Wcash Unified payout has no Ironwood receiver".to_string(),
                    )
                })?;
            let recipient = Option::from(OrchardAddress::from_raw_address_bytes(&raw_receiver))
                .ok_or_else(|| {
                    MinerError::InvalidRequest(
                        "Wcash Unified payout contains an invalid Ironwood receiver".to_string(),
                    )
                })?;
            let incoming_viewing_key = incoming_viewing_key.ok_or_else(|| {
                MinerError::InvalidRequest(
                    "private Wcash Ironwood payout requires its read-only incoming viewing key"
                        .to_string(),
                )
            })?;
            if incoming_viewing_key
                .0
                .diversifier_index(&recipient)
                .is_none()
            {
                return Err(MinerError::InvalidRequest(
                    "Wcash payout incoming viewing key does not authorize the configured Ironwood receiver"
                        .to_string(),
                ));
            }
            WcashPayoutAuthority::Ironwood {
                recipient,
                prepared_ivk: incoming_viewing_key.0.prepare(),
            }
        }
        _ => {
            return Err(MinerError::InvalidRequest(
                "Wcash payout must be transparent or Unified with an Orchard receiver".to_string(),
            ))
        }
    };
    Ok((network, payout, authority))
}

fn validate_wcash_candidate_payout_with_authority(
    candidate: &Block,
    expected_payout: &WcashAddress,
    payout_authority: &WcashPayoutAuthority,
    network: &Network,
    advertised_value: i64,
    height: u32,
) -> Result<ValidatedWcashCandidatePayout, MinerError> {
    if advertised_value < 0 {
        return Err(MinerError::InvalidParentTemplate(
            "createauxblock advertised a negative coinbase value".to_string(),
        ));
    }
    let coinbase = candidate.transactions.first().ok_or_else(|| {
        MinerError::InvalidParentTemplate(
            "createauxblock candidate has no coinbase transaction".to_string(),
        )
    })?;
    if !coinbase.is_coinbase() {
        return Err(MinerError::InvalidParentTemplate(
            "createauxblock candidate does not start with a coinbase transaction".to_string(),
        ));
    }

    let candidate_height = Height(height);
    let expected_block_subsidy = block_subsidy(candidate_height, network).map_err(|error| {
        MinerError::InvalidParentTemplate(format!(
            "cannot calculate Wcash block subsidy at height {height}: {error}"
        ))
    })?;
    if candidate.coinbase_height() != Some(candidate_height) {
        return Err(MinerError::InvalidParentTemplate(
            "createauxblock payout height does not match the serialized candidate".to_string(),
        ));
    }
    let fund_output_index = wcash_foundation_fund_output_index(
        candidate_height,
        network,
        expected_block_subsidy,
        &coinbase.outputs(),
    )
    .map_err(|error| {
        MinerError::InvalidParentTemplate(format!(
            "createauxblock mandatory Wcash foundation output is invalid: {error}"
        ))
    })?;
    let fund_value = wcash_foundation_fund(candidate_height, network, expected_block_subsidy)
        .map_or(0, |allocation| allocation.amount.zatoshis());
    if advertised_value
        .checked_add(fund_value)
        .is_none_or(|total| total > MAX_WCASH_COINBASE_VALUE)
    {
        return Err(MinerError::InvalidParentTemplate(
            "createauxblock total coinbase value exceeds the Wcash limit".to_string(),
        ));
    }
    let minimum_miner_payout = miner_subsidy(candidate_height, network, expected_block_subsidy)
        .map_err(|error| {
            MinerError::InvalidParentTemplate(format!(
                "cannot calculate Wcash miner subsidy at height {height}: {error}"
            ))
        })?
        .zatoshis();
    if advertised_value < minimum_miner_payout {
        return Err(MinerError::InvalidParentTemplate(format!(
            "createauxblock coinbasevalue {advertised_value} is below the Wcash miner subsidy {minimum_miner_payout} at height {height}"
        )));
    }

    if advertised_value == 0 && candidate.transactions.len() != 1 {
        return Err(MinerError::InvalidParentTemplate(
            "zero-value createauxblock candidate contains transactions whose fees cannot be authenticated"
                .to_string(),
        ));
    }

    match expected_payout.kind() {
        WcashAddressKind::P2pkh(hash) => {
            if !matches!(payout_authority, WcashPayoutAuthority::Transparent) {
                return Err(MinerError::InvalidRequest(
                    "Wcash payout authority does not match its transparent address".to_string(),
                ));
            }
            let expected_script =
                transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, *hash).script();
            let value_zatoshis = validate_transparent_wcash_payout(
                coinbase,
                &expected_script,
                advertised_value,
                fund_output_index,
            )?;
            Ok(ValidatedWcashCandidatePayout {
                value_zatoshis,
                verification: NativeWcashPayoutVerification::ExactTransparentRecipient,
            })
        }
        WcashAddressKind::P2sh(hash) => {
            if !matches!(payout_authority, WcashPayoutAuthority::Transparent) {
                return Err(MinerError::InvalidRequest(
                    "Wcash payout authority does not match its transparent address".to_string(),
                ));
            }
            let expected_script =
                transparent::Address::from_script_hash(NetworkKind::Mainnet, *hash).script();
            let value_zatoshis = validate_transparent_wcash_payout(
                coinbase,
                &expected_script,
                advertised_value,
                fund_output_index,
            )?;
            Ok(ValidatedWcashCandidatePayout {
                value_zatoshis,
                verification: NativeWcashPayoutVerification::ExactTransparentRecipient,
            })
        }
        WcashAddressKind::Unified(_) => {
            let WcashPayoutAuthority::Ironwood {
                recipient,
                prepared_ivk,
            } = payout_authority
            else {
                return Err(MinerError::InvalidRequest(
                    "private Wcash payout has no matching incoming-viewing authority".to_string(),
                ));
            };
            if coinbase.outputs().len() != usize::from(fund_output_index.is_some())
                || coinbase.has_sapling_shielded_data()
                || coinbase.has_orchard_shielded_data()
                || coinbase.ironwood_actions().next().is_none()
            {
                return Err(MinerError::InvalidParentTemplate(
                    "createauxblock candidate does not use an Ironwood-only private payout"
                        .to_string(),
                ));
            }
            let actual_value = coinbase
                .ironwood_value_balance()
                .ironwood_amount()
                .zatoshis()
                .checked_neg()
                .ok_or_else(|| {
                    MinerError::InvalidParentTemplate(
                        "createauxblock coinbase value cannot be negated".to_string(),
                    )
                })?;
            if actual_value != advertised_value {
                return Err(MinerError::InvalidParentTemplate(
                    "createauxblock Ironwood value does not match coinbasevalue".to_string(),
                ));
            }
            if !zebra_chain::primitives::zcash_note_encryption::ironwood_outputs_are_private_from_zero_ovk(
                coinbase,
                network,
                candidate_height,
            ) {
                return Err(MinerError::InvalidParentTemplate(
                    "createauxblock Ironwood payout is publicly recoverable".to_string(),
                ));
            }
            let value_zatoshis = u64::try_from(actual_value).map_err(|_| {
                MinerError::InvalidParentTemplate(
                    "createauxblock coinbase value exceeds u64".to_string(),
                )
            })?;
            let bundle = coinbase.ironwood_bundle().ok_or_else(|| {
                MinerError::InvalidParentTemplate(
                    "createauxblock candidate has no Ironwood payout bundle".to_string(),
                )
            })?;
            let mut attributed_value = 0u64;
            for action in bundle.actions() {
                let domain = IronwoodDomain::for_action(action);
                let (note, decrypted_recipient, _) =
                    zcash_note_encryption::try_note_decryption(&domain, prepared_ivk, action)
                        .ok_or_else(|| {
                            MinerError::InvalidParentTemplate(
                                "createauxblock contains an unattributed Ironwood payout action"
                                    .to_string(),
                            )
                        })?;
                if &decrypted_recipient != recipient {
                    return Err(MinerError::InvalidParentTemplate(
                        "createauxblock Ironwood action does not pay the configured Wcash receiver"
                            .to_string(),
                    ));
                }
                attributed_value = attributed_value
                    .checked_add(note.value().inner())
                    .ok_or_else(|| {
                        MinerError::InvalidParentTemplate(
                            "createauxblock attributed Ironwood value overflows u64".to_string(),
                        )
                    })?;
            }
            if attributed_value != value_zatoshis {
                return Err(MinerError::InvalidParentTemplate(
                    "createauxblock attributed Ironwood value does not match coinbasevalue"
                        .to_string(),
                ));
            }
            Ok(ValidatedWcashCandidatePayout {
                value_zatoshis,
                verification: NativeWcashPayoutVerification::ExactPrivateRecipient,
            })
        }
        WcashAddressKind::Tex(_) => Err(MinerError::InvalidRequest(
            "TEX is not a Wcash coinbase payout mode".to_string(),
        )),
    }
}

#[cfg(test)]
fn validate_wcash_candidate_payout(
    candidate: &Block,
    expected_payout: &WcashAddress,
    network: &Network,
    advertised_value: i64,
    height: u32,
) -> Result<ValidatedWcashCandidatePayout, MinerError> {
    validate_wcash_candidate_payout_with_authority(
        candidate,
        expected_payout,
        &WcashPayoutAuthority::Transparent,
        network,
        advertised_value,
        height,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct ValidatedWcashCandidatePayout {
    value_zatoshis: u64,
    verification: NativeWcashPayoutVerification,
}

fn validate_transparent_wcash_payout(
    coinbase: &zebra_chain::transaction::Transaction,
    expected_script: &transparent::Script,
    advertised_value: i64,
    fund_output_index: Option<usize>,
) -> Result<u64, MinerError> {
    let outputs = coinbase.outputs();
    let miner_outputs = || {
        outputs
            .iter()
            .enumerate()
            .filter(|(index, _)| Some(*index) != fund_output_index)
            .map(|(_, output)| output)
    };
    if miner_outputs().next().is_none()
        || coinbase.has_sapling_shielded_data()
        || coinbase.has_orchard_shielded_data()
        || coinbase.has_ironwood_shielded_data()
        || miner_outputs().any(|output| &output.lock_script != expected_script)
    {
        return Err(MinerError::InvalidParentTemplate(
            "createauxblock candidate does not pay only the configured transparent Wcash address"
                .to_string(),
        ));
    }
    let actual_value = miner_outputs()
        .try_fold(0i64, |total, output| {
            total.checked_add(output.value().zatoshis())
        })
        .ok_or_else(|| {
            MinerError::InvalidParentTemplate(
                "createauxblock transparent output value overflows i64".to_string(),
            )
        })?;
    if actual_value != advertised_value {
        return Err(MinerError::InvalidParentTemplate(
            "createauxblock transparent outputs do not match coinbasevalue".to_string(),
        ));
    }
    u64::try_from(actual_value).map_err(|_| {
        MinerError::InvalidParentTemplate("createauxblock coinbase value exceeds u64".to_string())
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PoolWinnerObservation {
    Unavailable,
    SideChain { tip: ChainTip },
    Absent { tip: ChainTip },
    ConflictingWitness { tip: ChainTip },
    Present { tip: ChainTip, confirmations: u32 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ParentWinnerTipPosition {
    ReadyForSubmission,
    ExactWinnerOnTemplateChain,
    Overtaken,
    DependencyBehind,
}

fn reconcile_wcash_pool_winner(
    wcash_node: &ZebraRpcClient,
    snapshot: &PoolBackendWinnerSnapshot,
) -> Result<Option<PoolBackendWinnerTransition>, PoolWinnerReconciliationError> {
    let winner = snapshot.winner();
    let expected_hash = display_hash(*winner.block_hash_le.as_bytes());
    let should_submit = snapshot.lifecycle().requires_submission();
    let _previous_hash =
        validate_pool_winner_material(snapshot, PersistedWinnerBlockKind::Wcash, &expected_hash)
            .map_err(|error| PoolWinnerReconciliationError::new(error, should_submit))?;

    // A historical pending proof can outlive the chain height it tried to win.
    // Before replaying its exact bytes, sample the canonical block at that
    // height. A different canonical hash makes submission futile, and an equal
    // hash still needs an exact AuxPoW-witness comparison before submission.
    // Neither result invents a Wcash lifecycle state: the different-block path
    // remains pending for a later recheck, while an exact or conflicting proof
    // uses canonical observation or the existing quarantine path.
    let before = native_chain_tip_on_node(wcash_node)
        .map_err(|error| PoolWinnerReconciliationError::new(error, should_submit))?;
    let preflight = if should_submit {
        wcash_canonical_replay_preflight(
            wcash_node,
            before,
            winner,
            &expected_hash,
            snapshot.block_bytes(),
        )
        .map_err(|error| PoolWinnerReconciliationError::new(error, true))?
    } else {
        WcashCanonicalReplayPreflight::BelowTip
    };
    if matches!(preflight, WcashCanonicalReplayPreflight::DifferentBlock) {
        // This makes no lifecycle or accounting claim. If the tip raced the
        // lookup, the next paced pass simply evaluates the canonical hash again.
        return Ok(None);
    }

    let submission =
        if should_submit && matches!(preflight, WcashCanonicalReplayPreflight::BelowTip) {
            // `submitblock` is idempotent and remains valid after the candidate
            // cache expires. The exact bytes were validated above and were durable
            // before this reconciliation pass began.
            let result = classify_wcash_submission(
                wcash_node.call_value("submitblock", json!([hex::encode(snapshot.block_bytes())])),
            );
            let outcome = match &result {
                Ok(()) => "rpc_accepted",
                Err(MinerError::WinnerSubmissionDeferred { .. }) => "incomplete",
                Err(MinerError::RpcTransport(_) | MinerError::Io(_)) => "unavailable",
                Err(MinerError::InvalidParentTemplate(_)) => "rejected",
                Err(_) => "rpc_error",
            };
            crate::diagnostics::submission(snapshot, "winner_submission_result", outcome, None);
            Some(result)
        } else {
            None
        };

    let observation = match preflight {
        WcashCanonicalReplayPreflight::ConflictingWitness => WinnerObservation::ConflictingWitness,
        WcashCanonicalReplayPreflight::BelowTip => wcash_confirmation_depth_checked(
            wcash_node,
            winner.height,
            &expected_hash,
            snapshot.block_bytes(),
            should_submit,
        )
        .map_err(|error| PoolWinnerReconciliationError::new(error, should_submit))?,
        WcashCanonicalReplayPreflight::Exact => {
            // Exact canonical bytes are stronger evidence than the volatile
            // auxiliary-candidate cache. Its status may already have expired,
            // so derive depth from the same tip that fenced the raw-block
            // comparison. Candidate release waits for the after-tip fence.
            let confirmations = before
                .height
                .checked_sub(winner.height)
                .and_then(|depth| depth.checked_add(1))
                .ok_or_else(|| {
                    PoolWinnerReconciliationError::new(
                        MinerError::RpcProtocol(
                            "Wcash canonical replay preflight has an impossible confirmation depth"
                                .to_string(),
                        ),
                        should_submit,
                    )
                })?;
            WinnerObservation::Present { confirmations }
        }
        WcashCanonicalReplayPreflight::DifferentBlock => unreachable!("returned above"),
    };
    let after = native_chain_tip_on_node(wcash_node)
        .map_err(|error| PoolWinnerReconciliationError::new(error, should_submit))?;
    if before != after {
        if submission.is_some() {
            return Err(PoolWinnerReconciliationError::new(
                MinerError::WinnerSubmissionDeferred { chain: "Wcash" },
                true,
            ));
        }
        return Ok(None);
    }
    if matches!(preflight, WcashCanonicalReplayPreflight::Exact) {
        release_wcash_candidate_best_effort(wcash_node, &expected_hash, snapshot.block_bytes());
    }
    let tip = pool_chain_tip(before);
    let observation = match observation {
        WinnerObservation::Unavailable => PoolWinnerObservation::Unavailable,
        WinnerObservation::Absent => PoolWinnerObservation::Absent { tip },
        WinnerObservation::ConflictingWitness => PoolWinnerObservation::ConflictingWitness { tip },
        WinnerObservation::Present { confirmations } => {
            PoolWinnerObservation::Present { tip, confirmations }
        }
    };
    require_wcash_submission_progress(&observation, submission)
        .map_err(|error| PoolWinnerReconciliationError::new(error, should_submit))?;
    pool_winner_transition(snapshot.lifecycle(), winner, observation)
        .map_err(|error| PoolWinnerReconciliationError::new(error, should_submit))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WcashCanonicalReplayPreflight {
    /// The candidate height has not yet entered the sampled best chain.
    BelowTip,
    /// A different canonical block already occupies the candidate height.
    DifferentBlock,
    /// The exact retained Wcash bytes are the canonical block at that height.
    Exact,
    /// The canonical block ID matches, but its AuxPoW witness differs.
    ConflictingWitness,
}

/// Attempts to drop an obsolete native candidate after exact canonical bytes
/// proved the retained witness is already on the best chain. This is strictly
/// housekeeping: canonical observation must not depend on a volatile cache.
///
/// `submitauxblock` can begin a submission before it reports whether its
/// cache entry is stale. Therefore only invoke it after its non-mutating exact
/// witness status also says `best_chain`; a stale status never causes a replay.
fn release_wcash_candidate_best_effort(
    node: &ZebraRpcClient,
    expected_hash: &str,
    expected_block_bytes: &[u8],
) {
    let Ok(expected_block) = expected_block_bytes.zcash_deserialize_into::<Block>() else {
        return;
    };
    let Some(witness) = expected_block.header.solution.as_wcash() else {
        return;
    };
    let witness_hex = hex::encode(witness.as_bytes());
    let Ok(WcashAuxBlockStatus::BestChain { .. }) =
        node.call::<WcashAuxBlockStatus>("getauxblockstatus", json!([expected_hash, witness_hex]))
    else {
        return;
    };
    let _release = node.call_value(
        "submitauxblock",
        json!([expected_hash, hex::encode(witness.as_bytes())]),
    );
}

fn wcash_canonical_replay_preflight(
    node: &ZebraRpcClient,
    tip: NativeChainTip,
    winner: &WinnerDescriptor,
    expected_hash: &str,
    expected_block_bytes: &[u8],
) -> Result<WcashCanonicalReplayPreflight, MinerError> {
    if tip.height < winner.height {
        return Ok(WcashCanonicalReplayPreflight::BelowTip);
    }
    let canonical_hash_display: String = node.call("getblockhash", json!([winner.height]))?;
    let canonical_hash =
        parse_display_hash(&canonical_hash_display, "Wcash canonical winner hash")?;
    if canonical_hash != *winner.block_hash_le.as_bytes() {
        return Ok(WcashCanonicalReplayPreflight::DifferentBlock);
    }
    let canonical_bytes_hex: String = node.call("getblock", json!([canonical_hash_display, 0]))?;
    let canonical_bytes = decode_bounded_hex(
        &canonical_bytes_hex,
        "Wcash canonical winner block",
        MAX_CHILD_BLOCK_BYTES,
    )?;
    match classify_wcash_best_chain_block(
        &canonical_bytes,
        expected_block_bytes,
        expected_hash,
        winner.height,
    )? {
        WcashBestChainMatch::Exact => Ok(WcashCanonicalReplayPreflight::Exact),
        WcashBestChainMatch::ConflictingWitness => {
            Ok(WcashCanonicalReplayPreflight::ConflictingWitness)
        }
        WcashBestChainMatch::DifferentBlock => Err(MinerError::RpcProtocol(
            "Wcash getblockhash and getblock disagree about the canonical winner".to_string(),
        )),
    }
}

fn reconcile_zcash_pool_winner(
    zcash: &NativeZcashProvider,
    snapshot: &PoolBackendWinnerSnapshot,
) -> Result<Option<PoolBackendWinnerTransition>, PoolWinnerReconciliationError> {
    let reconciliation_started = Instant::now();
    let winner = snapshot.winner();
    let expected_hash = display_hash(*winner.block_hash_le.as_bytes());
    let requires_submission = snapshot.lifecycle().requires_submission();
    // Local observation does not prove external delivery. Existing durable
    // bytes keep young canonical Zcash winners eligible for paced re-admission,
    // including after node/backend restarts. This is not independent public
    // receipt, and never changes the accounting lifecycle or Wcash behavior.
    let observed_redelivery = matches!(
        snapshot.lifecycle(),
        JournalWinnerLifecycle::Observed { .. }
    );
    let previous_hash =
        validate_pool_winner_material(snapshot, PersistedWinnerBlockKind::Zcash, &expected_hash)
            .map_err(|error| PoolWinnerReconciliationError::new(error, requires_submission))?;
    // No shared RPC preflight may precede this fanout. Each writable worker
    // binds its own identity and exact predecessor/canonical winner before
    // submission. A stalled template, validator or observer cannot withhold a
    // valid winner from another healthy recipient. Observed re-admission has
    // the stricter per-recipient canonical/depth gate and the shared cooldown.
    let redeliver = observed_redelivery
        && zcash.claim_observed_parent_redelivery(*winner.block_hash_le.as_bytes(), Instant::now());
    let submission = if requires_submission || redeliver {
        let timing =
            crate::diagnostics::ZecWinnerAttempt::for_snapshot(snapshot, reconciliation_started);
        let report = match zcash.replay_pool_parent_bytes(
            snapshot.block_bytes(),
            winner.height,
            &expected_hash,
            observed_redelivery.then_some(winner.maturity_confirmations),
            timing.clone(),
        ) {
            Ok(report) => report,
            Err(error) => {
                timing.failed(&error);
                return Err(PoolWinnerReconciliationError::new(
                    error,
                    requires_submission,
                ));
            }
        };
        let mut counts = [0; 6];
        for outcome in report.outcomes() {
            let index = match outcome {
                ParentNodeOutcome::Accepted { .. } => 0,
                ParentNodeOutcome::KnownSideChain { .. } => 1,
                ParentNodeOutcome::Unconfirmed { .. } => 2,
                ParentNodeOutcome::Rejected { .. } => 3,
                ParentNodeOutcome::Unavailable { .. } => 4,
                ParentNodeOutcome::InvalidResponse { .. } => 5,
            };
            counts[index] += 1;
        }
        let outcome =
            if report.is_confirmed() && report.delivery_admitted() && report.relays_succeeded() {
                "best_chain_admitted"
            } else if report.is_known_side_chain() {
                "side_chain"
            } else {
                "incomplete"
            };
        timing.completed(outcome, Some(counts));
        Some(report)
    } else {
        None
    };
    let mut submission_blocked = requires_submission
        && !submission.as_ref().is_some_and(|report| {
            report.is_known_side_chain()
                || (report.is_confirmed()
                    && report.delivery_admitted()
                    && report.relays_succeeded())
        });

    // Delivery is independent; accounting is not. Keep every configured node's
    // network/capability identity and exact stable tip mandatory after writes,
    // including read-only observers. No local success alone advances lifecycle.
    zcash
        .require_pool_observation_identity()
        .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?;
    let observation_before = zcash
        .consistent_chain_tip()
        .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?;
    let tip_position = if requires_submission {
        let exact_winner_on_template = zcash
            .template_winner_is_canonical(
                observation_before,
                winner.height,
                *winner.block_hash_le.as_bytes(),
            )
            .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?;
        parent_winner_tip_position(
            observation_before,
            winner.height,
            previous_hash,
            exact_winner_on_template,
        )
        .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?
    } else {
        ParentWinnerTipPosition::Overtaken
    };
    let noncanonical = requires_submission
        && (matches!(tip_position, ParentWinnerTipPosition::Overtaken)
            || submission
                .as_ref()
                .is_some_and(ParentSubmissionReport::is_known_side_chain));
    if noncanonical {
        submission_blocked = false;
    } else if requires_submission {
        if matches!(tip_position, ParentWinnerTipPosition::DependencyBehind) {
            return Err(PoolWinnerReconciliationError::new(
                MinerError::WinnerSubmissionDeferred { chain: "Zcash" },
                true,
            ));
        }
        if submission.as_ref().is_some_and(|report| {
            !report.relays_succeeded() || (report.is_confirmed() && !report.delivery_admitted())
        }) {
            return Err(PoolWinnerReconciliationError::new(
                MinerError::WinnerSubmissionDeferred { chain: "Zcash" },
                true,
            ));
        }
        submission_blocked = parent_winner_submission_required(snapshot.lifecycle(), tip_position)
            && submission_blocked;
        if !parent_submission_completed_on_stable_tip(
            observation_before,
            observation_before,
            submission.as_ref(),
        )
        .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?
        {
            return Err(PoolWinnerReconciliationError::new(
                MinerError::WinnerSubmissionDeferred { chain: "Zcash" },
                submission_blocked,
            ));
        }
    }

    let confirmations = if noncanonical
        || matches!(
            snapshot.lifecycle(),
            JournalWinnerLifecycle::SideChain { .. }
        ) {
        zcash
            .parent_confirmation_depth_strict(winner.height, &expected_hash)
            .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?
    } else {
        zcash
            .parent_confirmation_depth(winner.height, &expected_hash)
            .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?
    };
    let after = zcash
        .consistent_chain_tip()
        .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))?;
    if observation_before != after {
        if submission_blocked {
            return Err(PoolWinnerReconciliationError::new(
                MinerError::WinnerSubmissionDeferred { chain: "Zcash" },
                true,
            ));
        }
        return Ok(None);
    }
    let tip = pool_chain_tip(observation_before);
    let observation = confirmations.map_or(
        if noncanonical {
            PoolWinnerObservation::SideChain { tip: tip.clone() }
        } else {
            PoolWinnerObservation::Absent { tip: tip.clone() }
        },
        |confirmations| PoolWinnerObservation::Present { tip, confirmations },
    );
    pool_winner_transition(snapshot.lifecycle(), winner, observation)
        .map_err(|error| PoolWinnerReconciliationError::new(error, submission_blocked))
}

fn parent_winner_tip_position(
    tip: NativeChainTip,
    winner_height: u32,
    previous_hash_le: [u8; 32],
    exact_winner_on_template: bool,
) -> Result<ParentWinnerTipPosition, MinerError> {
    let predecessor_height = winner_height.checked_sub(1).ok_or_else(|| {
        MinerError::InvalidRequest("a parent winner cannot have height zero".to_string())
    })?;
    if tip.height < predecessor_height {
        return Ok(ParentWinnerTipPosition::DependencyBehind);
    }
    if tip.height == predecessor_height && tip.block_hash_le == previous_hash_le {
        return Ok(ParentWinnerTipPosition::ReadyForSubmission);
    }
    if tip.height >= winner_height && exact_winner_on_template {
        return Ok(ParentWinnerTipPosition::ExactWinnerOnTemplateChain);
    }
    Ok(ParentWinnerTipPosition::Overtaken)
}

fn parent_winner_submission_required(
    lifecycle: &JournalWinnerLifecycle,
    tip_position: ParentWinnerTipPosition,
) -> bool {
    lifecycle.requires_submission()
        && matches!(
            tip_position,
            ParentWinnerTipPosition::ReadyForSubmission
                | ParentWinnerTipPosition::ExactWinnerOnTemplateChain
        )
}

fn parent_submission_completed_on_stable_tip(
    before: NativeChainTip,
    after: NativeChainTip,
    submission: Option<&ParentSubmissionReport>,
) -> Result<bool, MinerError> {
    if submission.is_some_and(|report| report.is_confirmed() || report.is_known_side_chain()) {
        return Ok(true);
    }
    if before != after {
        return Ok(false);
    }
    if let Some(submission) = submission {
        require_parent_submission_progress(submission)?;
    }
    Ok(true)
}

fn classify_wcash_submission(
    response: Result<serde_json::Value, MinerError>,
) -> Result<(), MinerError> {
    match response {
        Ok(serde_json::Value::Null) => Ok(()),
        Ok(serde_json::Value::String(reason)) => {
            if submitblock_reason_is_inconclusive(&reason) {
                Err(MinerError::WinnerSubmissionDeferred { chain: "Wcash" })
            } else {
                Err(MinerError::InvalidParentTemplate(
                    "Wcash node authoritatively rejected exact durable winner bytes".to_string(),
                ))
            }
        }
        Ok(_) => Err(MinerError::RpcProtocol(
            "Wcash submitblock returned an unexpected result type".to_string(),
        )),
        Err(error) => Err(error),
    }
}

fn require_wcash_submission_progress(
    observation: &PoolWinnerObservation,
    submission: Option<Result<(), MinerError>>,
) -> Result<(), MinerError> {
    let Some(submission) = submission else {
        return Ok(());
    };
    if matches!(
        observation,
        PoolWinnerObservation::Present { .. } | PoolWinnerObservation::ConflictingWitness { .. }
    ) {
        return Ok(());
    }
    submission?;
    Err(MinerError::WinnerSubmissionDeferred { chain: "Wcash" })
}

fn require_parent_submission_progress(report: &ParentSubmissionReport) -> Result<(), MinerError> {
    if report.is_confirmed() || report.is_known_side_chain() {
        return Ok(());
    }
    if report
        .outcomes()
        .iter()
        .any(|outcome| matches!(outcome, ParentNodeOutcome::InvalidResponse { .. }))
    {
        return Err(MinerError::RpcProtocol(
            "a pinned parent node returned a permanent submitblock RPC failure".to_string(),
        ));
    }
    if !report.outcomes().is_empty()
        && report
            .outcomes()
            .iter()
            .all(|outcome| matches!(outcome, ParentNodeOutcome::Rejected { .. }))
    {
        return Err(MinerError::InvalidParentTemplate(
            "every pinned parent node authoritatively rejected exact durable winner bytes"
                .to_string(),
        ));
    }
    Err(MinerError::WinnerSubmissionDeferred { chain: "Zcash" })
}

fn validate_pool_winner_material(
    snapshot: &PoolBackendWinnerSnapshot,
    kind: PersistedWinnerBlockKind,
    expected_hash: &str,
) -> Result<[u8; 32], MinerError> {
    let recovered_parent = validate_persisted_winner_block(
        snapshot.block_bytes(),
        expected_hash,
        snapshot.winner().height,
        kind,
    )?;
    if recovered_parent != *snapshot.parent_hash_le().as_bytes() {
        return Err(MinerError::InvalidRequest(
            "backend winner bytes do not bind their durable parent header hash".to_string(),
        ));
    }
    match kind {
        PersistedWinnerBlockKind::Wcash => {
            let block: Block =
                snapshot
                    .block_bytes()
                    .zcash_deserialize_into()
                    .map_err(|error| {
                        MinerError::InvalidRequest(format!(
                            "backend Wcash winner became undecodable after validation: {error}"
                        ))
                    })?;
            Ok(block.header.previous_block_hash.0)
        }
        PersistedWinnerBlockKind::Zcash => {
            use wcash_zec_parent_nu8::chain::{
                block::Block as ParentBlock,
                serialization::ZcashDeserializeInto as ParentDeserialize,
            };
            let block: ParentBlock = ParentDeserialize::zcash_deserialize_into(
                snapshot.block_bytes(),
            )
            .map_err(|error| {
                MinerError::InvalidRequest(format!(
                    "backend Zcash winner became undecodable after validation: {error}"
                ))
            })?;
            Ok(block.header.previous_block_hash.0)
        }
    }
}

fn pool_chain_tip(tip: NativeChainTip) -> ChainTip {
    ChainTip {
        block_hash_le: Hex32::new(tip.block_hash_le),
        height: tip.height,
    }
}

fn pool_winner_transition(
    lifecycle: &JournalWinnerLifecycle,
    winner: &WinnerDescriptor,
    observation: PoolWinnerObservation,
) -> Result<Option<PoolBackendWinnerTransition>, MinerError> {
    // A reorganization entirely above a winner can shorten the best chain while
    // leaving that exact block canonical. Persist the resulting confirmation
    // regression instead of treating it as an RPC inconsistency. In particular,
    // a matured winner that falls below its immutable threshold must return to
    // observed so the pool can revoke spendability before acknowledging the
    // event. Only an authoritative absence moves the winner to orphaned.
    match observation {
        PoolWinnerObservation::Unavailable => Ok(None),
        PoolWinnerObservation::SideChain { tip } => {
            if winner.chain != MergedChain::Zcash
                || !matches!(lifecycle, JournalWinnerLifecycle::Pending)
            {
                return Err(MinerError::RpcProtocol(
                    "only a pending Zcash proof can enter side-chain monitoring".to_string(),
                ));
            }
            Ok(Some(PoolBackendWinnerTransition::SideChain { tip }))
        }
        PoolWinnerObservation::Absent { tip } => match lifecycle {
            JournalWinnerLifecycle::Observed { .. } | JournalWinnerLifecycle::Matured { .. } => {
                Ok(Some(PoolBackendWinnerTransition::Orphaned { tip }))
            }
            JournalWinnerLifecycle::Quarantined { .. } => {
                Ok(Some(PoolBackendWinnerTransition::Requeued { tip }))
            }
            JournalWinnerLifecycle::Pending
            | JournalWinnerLifecycle::SideChain { .. }
            | JournalWinnerLifecycle::Orphaned { .. }
            | JournalWinnerLifecycle::Requeued { .. } => Ok(None),
        },
        PoolWinnerObservation::ConflictingWitness { tip } => {
            if winner.chain != MergedChain::Wcash {
                return Err(MinerError::RpcProtocol(
                    "a Zcash winner cannot have a proof-independent witness conflict".to_string(),
                ));
            }
            if matches!(lifecycle, JournalWinnerLifecycle::Quarantined { .. }) {
                Ok(None)
            } else {
                Ok(Some(PoolBackendWinnerTransition::Quarantined { tip }))
            }
        }
        PoolWinnerObservation::Present { tip, confirmations } => {
            let expected_confirmations = tip
                .height
                .checked_sub(winner.height)
                .and_then(|depth| depth.checked_add(1))
                .ok_or_else(|| {
                    MinerError::RpcProtocol(
                        "winner confirmation tip is below its block height".to_string(),
                    )
                })?;
            if confirmations != expected_confirmations {
                return Err(MinerError::RpcProtocol(
                    "winner confirmations do not match the stable chain-tip snapshot".to_string(),
                ));
            }
            match lifecycle {
                JournalWinnerLifecycle::Matured { .. } => {
                    if confirmations < winner.maturity_confirmations {
                        Ok(Some(PoolBackendWinnerTransition::Observed {
                            tip,
                            confirmations,
                        }))
                    } else {
                        Ok(None)
                    }
                }
                JournalWinnerLifecycle::Observed {
                    tip: previous_tip,
                    confirmations: previous,
                } => {
                    if confirmations >= winner.maturity_confirmations {
                        Ok(Some(PoolBackendWinnerTransition::Matured {
                            tip,
                            confirmations,
                        }))
                    } else if confirmations == *previous && &tip == previous_tip {
                        Ok(None)
                    } else {
                        Ok(Some(PoolBackendWinnerTransition::Observed {
                            tip,
                            confirmations,
                        }))
                    }
                }
                JournalWinnerLifecycle::Pending
                | JournalWinnerLifecycle::SideChain { .. }
                | JournalWinnerLifecycle::Orphaned { .. }
                | JournalWinnerLifecycle::Quarantined { .. }
                | JournalWinnerLifecycle::Requeued { .. } => {
                    Ok(Some(PoolBackendWinnerTransition::Observed {
                        tip,
                        confirmations,
                    }))
                }
            }
        }
    }
}

fn retry_pending_winners_with(
    wcash_node: &ZebraRpcClient,
    zcash: &NativeZcashProvider,
    journal: &ShareJournal,
    winners: Vec<PendingWinner>,
) -> Result<(), MinerError> {
    for batch in winners.chunks(2) {
        let results = thread::scope(|scope| {
            batch
                .iter()
                .map(|winner| {
                    (
                        winner,
                        scope.spawn(move || {
                            reconcile_pending_winner_with(wcash_node, zcash, journal, winner)
                        }),
                    )
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|(winner, worker)| {
                    (
                        winner,
                        worker.join().unwrap_or(Ok(WinnerObservation::Unavailable)),
                    )
                })
                .collect::<Vec<_>>()
        });
        for (winner, observation) in results {
            let observation = observation?;
            match observation {
                WinnerObservation::Present { confirmations } => {
                    journal.mark_status(winner, WinnerStatus::Observed)?;
                    if confirmations >= WINNER_RETENTION_CONFIRMATIONS {
                        journal.mark_status(winner, WinnerStatus::Matured)?;
                    } else if !winner.observed_on_best_chain
                        && !native_backend_outbox_notice(winner, "observed", Some(confirmations))
                    {
                        eprintln!(
                            "{} winner {} at height {} is on the best chain with {confirmations} confirmation(s); retaining exact bytes until {}",
                            winner.key.chain.as_str(),
                            winner.block_hash_display,
                            winner.height,
                            WINNER_RETENTION_CONFIRMATIONS,
                        );
                    }
                }
                WinnerObservation::Absent if winner.observed_on_best_chain => {
                    journal.mark_status(winner, WinnerStatus::Orphaned)?;
                    if !native_backend_outbox_notice(winner, "orphaned", None) {
                        eprintln!(
                        "{} winner {} at height {} left the observed best chain; exact bytes remain queued for replay",
                        winner.key.chain.as_str(),
                        winner.block_hash_display,
                        winner.height,
                    );
                    }
                }
                WinnerObservation::ConflictingWitness => {
                    journal.mark_status(winner, WinnerStatus::Conflicting)?;
                    if !native_backend_outbox_notice(winner, "conflicting_witness", None) {
                        eprintln!(
                        "wcash winner {} at height {} conflicts with a different AuxPoW witness for the same block ID; exact bytes remain queued and operator intervention is required",
                        winner.block_hash_display,
                        winner.height,
                    );
                    }
                }
                WinnerObservation::Absent | WinnerObservation::Unavailable => {
                    if !native_backend_outbox_notice(winner, "pending", None) {
                        eprintln!(
                        "{} winner {} at height {} is not yet confirmed; exact bytes remain in the durable outbox",
                        winner.key.chain.as_str(),
                        winner.block_hash_display,
                        winner.height,
                    );
                    }
                }
            }
        }
    }
    Ok(())
}

fn reconcile_pending_winner_with(
    wcash_node: &ZebraRpcClient,
    zcash: &NativeZcashProvider,
    journal: &ShareJournal,
    winner: &PendingWinner,
) -> Result<WinnerObservation, MinerError> {
    if winner.key.chain == WinnerChain::Wcash {
        // Journals can predate this consensus upgrade. Recheck current funding
        // rules before either submitting exact bytes or crediting an observation.
        validate_recovered_wcash_winner(
            &winner.block_bytes,
            winner.height,
            &winner.block_hash_display,
        )?;
    }
    if winner.observed_on_best_chain || winner.conflicting_witness {
        let observation =
            observe_pending_winner_with(wcash_node, zcash, winner, winner.conflicting_witness);
        match observation {
            observation @ (WinnerObservation::Present { .. }
            | WinnerObservation::Unavailable
            | WinnerObservation::ConflictingWitness) => return Ok(observation),
            WinnerObservation::Absent => {
                // Persist the authoritative reorg observation before making a
                // new external submission. A crash after this point leaves a
                // truthful unobserved outbox entry that the next retry submits.
                journal.mark_status(winner, WinnerStatus::Orphaned)?;
            }
        }
    }

    Ok(submit_pending_winner_with(wcash_node, zcash, winner))
}

fn submit_pending_winner_with(
    wcash_node: &ZebraRpcClient,
    zcash: &NativeZcashProvider,
    winner: &PendingWinner,
) -> WinnerObservation {
    match winner.key.chain {
        WinnerChain::Wcash => {
            let _submission =
                wcash_node.call_value("submitblock", json!([hex::encode(&winner.block_bytes)]));
            wcash_confirmation_depth(
                wcash_node,
                winner.height,
                &winner.block_hash_display,
                &winner.block_bytes,
                true,
            )
        }
        WinnerChain::Zcash => {
            let submission = zcash.submit_parent_bytes(
                &winner.block_bytes,
                winner.height,
                &winner.block_hash_display,
            );
            if !matches!(submission, Ok(ref report) if report.relays_succeeded()) {
                return WinnerObservation::Unavailable;
            }
            match zcash.parent_confirmation_depth(winner.height, &winner.block_hash_display) {
                Ok(Some(confirmations)) => WinnerObservation::Present { confirmations },
                Ok(None) => WinnerObservation::Absent,
                Err(_) => WinnerObservation::Unavailable,
            }
        }
    }
}

fn observe_pending_winner_with(
    wcash_node: &ZebraRpcClient,
    zcash: &NativeZcashProvider,
    winner: &PendingWinner,
    release_wcash_candidate: bool,
) -> WinnerObservation {
    match winner.key.chain {
        WinnerChain::Wcash => wcash_confirmation_depth(
            wcash_node,
            winner.height,
            &winner.block_hash_display,
            &winner.block_bytes,
            release_wcash_candidate,
        ),
        WinnerChain::Zcash => {
            match zcash.parent_confirmation_depth(winner.height, &winner.block_hash_display) {
                Ok(Some(confirmations)) => WinnerObservation::Present { confirmations },
                Ok(None) => WinnerObservation::Absent,
                Err(_) => WinnerObservation::Unavailable,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WinnerObservation {
    Unavailable,
    Absent,
    ConflictingWitness,
    Present { confirmations: u32 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WcashBestChainMatch {
    DifferentBlock,
    ConflictingWitness,
    Exact,
}

#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum WcashAuxBlockStatus {
    BestChain { confirmations: u32 },
    SideChain,
    ConflictingWitness,
    Pending,
    Unknown,
}

fn wcash_confirmation_depth(
    node: &ZebraRpcClient,
    height: u32,
    expected_hash: &str,
    expected_block_bytes: &[u8],
    release_candidate: bool,
) -> WinnerObservation {
    wcash_confirmation_depth_checked(
        node,
        height,
        expected_hash,
        expected_block_bytes,
        release_candidate,
    )
    .unwrap_or(WinnerObservation::Unavailable)
}

fn wcash_confirmation_depth_checked(
    node: &ZebraRpcClient,
    height: u32,
    expected_hash: &str,
    expected_block_bytes: &[u8],
    release_candidate: bool,
) -> Result<WinnerObservation, MinerError> {
    let expected_block: Block = expected_block_bytes
        .zcash_deserialize_into()
        .map_err(|error| {
            MinerError::InvalidRequest(format!(
                "durable Wcash winner is not a canonical block: {error}"
            ))
        })?;
    let expected_hash_raw = parse_display_hash(expected_hash, "Wcash winner block hash")?;
    let canonical = expected_block.zcash_serialize_to_vec()?;
    if canonical != expected_block_bytes
        || expected_block.hash().0 != expected_hash_raw
        || expected_block.coinbase_height().map(u32::from) != Some(height)
    {
        return Err(MinerError::InvalidRequest(
            "durable Wcash winner bytes do not match their immutable metadata".to_string(),
        ));
    }
    validate_recovered_wcash_funding(&expected_block)?;
    let witness = expected_block.header.solution.as_wcash().ok_or_else(|| {
        MinerError::InvalidRequest(
            "durable Wcash winner does not contain an auxiliary proof".to_string(),
        )
    })?;
    let status = node.call::<WcashAuxBlockStatus>(
        "getauxblockstatus",
        json!([expected_hash, hex::encode(witness.as_bytes())]),
    )?;
    Ok(match status {
        WcashAuxBlockStatus::BestChain { confirmations } => {
            // Durable outbox replay uses `submitblock` so it remains valid after
            // the node's proof-free candidate cache expires or the node
            // restarts. Once authoritative status proves the exact witness is
            // on the best chain for the first time, repeat the same witness
            // through `submitauxblock`. Its idempotent best-chain path releases
            // the now-obsolete active candidate; status-only maturity polling
            // must not keep replaying the submission.
            if release_candidate {
                let _release = node.call_value(
                    "submitauxblock",
                    json!([expected_hash, hex::encode(witness.as_bytes())]),
                );
            }
            WinnerObservation::Present { confirmations }
        }
        WcashAuxBlockStatus::SideChain | WcashAuxBlockStatus::Unknown => WinnerObservation::Absent,
        WcashAuxBlockStatus::ConflictingWitness => WinnerObservation::ConflictingWitness,
        WcashAuxBlockStatus::Pending => WinnerObservation::Unavailable,
    })
}

fn classify_wcash_best_chain_block(
    actual_block_bytes: &[u8],
    expected_block_bytes: &[u8],
    expected_hash_display: &str,
    expected_height: u32,
) -> Result<WcashBestChainMatch, MinerError> {
    let actual: Block = actual_block_bytes
        .zcash_deserialize_into()
        .map_err(|error| {
            MinerError::RpcProtocol(format!("getblock returned an invalid Wcash block: {error}"))
        })?;
    if actual.zcash_serialize_to_vec()? != actual_block_bytes
        || actual.coinbase_height().map(u32::from) != Some(expected_height)
    {
        return Err(MinerError::RpcProtocol(
            "getblock returned non-canonical Wcash bytes or a mismatched coinbase height"
                .to_string(),
        ));
    }
    let expected_hash = parse_display_hash(expected_hash_display, "Wcash winner block hash")?;
    if actual.hash().0 != expected_hash {
        return Ok(WcashBestChainMatch::DifferentBlock);
    }
    if actual_block_bytes != expected_block_bytes {
        return Ok(WcashBestChainMatch::ConflictingWitness);
    }
    Ok(WcashBestChainMatch::Exact)
}

impl NativeMiningCoordinator {
    fn process_with_attribution(
        &self,
        worker: &str,
        authentication: JournalWorkerAuthentication,
        share: &ValidatedNativeShare,
    ) -> Result<(), MinerError> {
        let is_network_winner = share.wcash_candidate().is_some() || share.parent_block().is_some();

        // A tip check on one chain must never suppress a valid winner for the
        // other chain. Persist exact winner bytes first, then let each chain's
        // consensus submission RPC make the authoritative decision.
        if is_network_winner {
            self.journal
                .record(worker, authentication, self.job.job().job_id(), share)?;
            // The client ACK depends only on durable accounting. The dedicated
            // health monitor sees this release-store on its next one-second
            // cycle and performs submission without retaining the ASIC's
            // connection permit across node RPC outages.
            self.request_outbox_retry();
            return Ok(());
        }

        self.assert_current()?;
        self.journal
            .record(worker, authentication, self.job.job().job_id(), share)?;
        Ok(())
    }
}

impl ShareProcessor for NativeMiningCoordinator {
    fn process(&self, worker: &str, share: &ValidatedNativeShare) -> Result<(), MinerError> {
        self.process_with_attribution(worker, JournalWorkerAuthentication::Operator, share)
    }

    fn process_authenticated(
        &self,
        worker: &AuthenticatedWorker,
        share: &ValidatedNativeShare,
    ) -> Result<(), MinerError> {
        self.process_with_attribution(worker.name(), worker.provenance().into(), share)
    }

    fn check_job_health(&self) -> Result<(), MinerError> {
        self.retry_pending_if_due()?;
        self.assert_current()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildTemplate {
    hash: String,
    #[serde(rename = "retiretoken")]
    retire_token: String,
    data: String,
    #[serde(rename = "chainid")]
    chain_id: u32,
    target: String,
    height: u32,
    #[serde(rename = "previousblockhash")]
    previous_block_hash: String,
    bits: String,
    #[serde(rename = "longpollid", default)]
    long_poll_id: Option<String>,
    #[allow(dead_code)]
    #[serde(rename = "coinbasevalue")]
    coinbase_value: i64,
}

struct ShareJournal {
    state: Mutex<JournalState>,
    path: PathBuf,
}

#[derive(Clone)]
struct ActiveJournalJob {
    job_id: String,
    child_hash_display: String,
    child_height: u32,
    parent_height: u32,
    child_candidate_bytes: Arc<[u8]>,
}

struct JournalState {
    file: File,
    bytes_written: u64,
    /// Set after an append or durability failure. A subsequent append could
    /// otherwise terminate a partial JSON line and make crash recovery parse
    /// attacker-controlled concatenated data as a complete record.
    poisoned: bool,
    active_job: Option<Arc<ActiveJournalJob>>,
    seen_job_ids: HashSet<[u8; 32]>,
    active_job_attributions: HashMap<[u8; 32], ShareReplayIdentity>,
    active_winner_attributions: HashMap<[u8; 32], ShareReplayIdentity>,
    pending_winners: HashMap<WinnerKey, PendingWinner>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ShareAttribution {
    worker: String,
    authentication: JournalWorkerAuthentication,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ShareReplayIdentity {
    attribution: ShareAttribution,
    /// Retained so two persisted records cannot rewrite acceptance history.
    /// Live idempotent retries compare the remaining deterministic fields.
    accepted_at: Option<u64>,
    /// Binds every immutable share/winner field except `accepted_at`, which is
    /// generated on first acceptance and cannot be reproduced by a retry.
    immutable_fingerprint: [u8; 32],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum JournalWorkerAuthentication {
    Operator,
    ExactCredential,
    SharedSecret,
    LegacyUnknown,
}

impl JournalWorkerAuthentication {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Operator => "operator",
            Self::ExactCredential => "exact_credential",
            Self::SharedSecret => "shared_secret",
            Self::LegacyUnknown => "legacy_unknown",
        }
    }

    fn from_persisted(value: Option<&str>) -> Result<Self, MinerError> {
        match value {
            Some("operator") => Ok(Self::Operator),
            Some("exact_credential") => Ok(Self::ExactCredential),
            Some("shared_secret") => Ok(Self::SharedSecret),
            None => Ok(Self::LegacyUnknown),
            Some(value) => Err(MinerError::InvalidRequest(format!(
                "share journal contains unknown worker authentication provenance {value:?}"
            ))),
        }
    }
}

impl From<WorkerAuthenticationProvenance> for JournalWorkerAuthentication {
    fn from(provenance: WorkerAuthenticationProvenance) -> Self {
        match provenance {
            WorkerAuthenticationProvenance::ExactCredential => Self::ExactCredential,
            WorkerAuthenticationProvenance::SharedSecret => Self::SharedSecret,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum WinnerChain {
    Wcash,
    Zcash,
}

impl WinnerChain {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Wcash => "wcash",
            Self::Zcash => "zcash",
        }
    }

    fn parse(value: &str) -> Result<Self, MinerError> {
        match value {
            "wcash" => Ok(Self::Wcash),
            "zcash" => Ok(Self::Zcash),
            _ => Err(MinerError::InvalidRequest(format!(
                "share journal contains unknown winner chain {value:?}"
            ))),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct WinnerKey {
    share_id: [u8; 32],
    chain: WinnerChain,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PendingWinner {
    key: WinnerKey,
    job_id: String,
    block_hash_display: String,
    height: u32,
    block_bytes: Vec<u8>,
    observed_on_best_chain: bool,
    conflicting_witness: bool,
}

fn winner_requires_urgent_retry(winner: &PendingWinner) -> bool {
    !winner.observed_on_best_chain && !winner.conflicting_witness
}

fn pending_winners_for_retry(
    pending: Vec<PendingWinner>,
    urgent_job_id: Option<&str>,
    include_maintenance: bool,
    maintenance_cursor: usize,
) -> Vec<PendingWinner> {
    let (mut urgent, mut maintenance): (Vec<_>, Vec<_>) = pending.into_iter().partition(|winner| {
        urgent_job_id
            .is_some_and(|job_id| winner.job_id == job_id && winner_requires_urgent_retry(winner))
    });
    if !include_maintenance || maintenance.is_empty() {
        return urgent;
    }

    maintenance.sort_by(|left, right| {
        left.key
            .chain
            .as_str()
            .cmp(right.key.chain.as_str())
            .then_with(|| left.height.cmp(&right.height))
            .then_with(|| left.key.share_id.cmp(&right.key.share_id))
    });
    let start = maintenance_cursor % maintenance.len();
    let count = OUTBOX_MAINTENANCE_BATCH_SIZE.min(maintenance.len());
    urgent.reserve(count);
    for offset in 0..count {
        urgent.push(maintenance[(start + offset) % maintenance.len()].clone());
    }
    urgent
}

const MAX_SHARES_PER_JOB: usize = 100_000;
const MAX_PENDING_WINNERS: usize = 4_096;
const MAX_REPLAYED_WINNER_SHARES: usize = 1_000_000;
pub(crate) const MAX_JOURNAL_GENERATIONS: usize = 1_000_000;
const MAX_JOURNAL_RECORD_BYTES: usize = 10 * 1024 * 1024;
const MAX_JOURNAL_BYTES: u64 = 1024 * 1024 * 1024;
const JOURNAL_VERSION: u8 = 2;

impl ShareJournal {
    fn open(path: impl AsRef<Path>) -> Result<Self, MinerError> {
        let path = path.as_ref();
        if path.as_os_str().is_empty() {
            return Err(MinerError::InvalidRequest(
                "share journal path is empty".to_string(),
            ));
        }
        reject_existing_journal_symlink(path)?;
        let mut options = OpenOptions::new();
        options.create(true).append(true).read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        fs2::FileExt::try_lock_exclusive(&file).map_err(|error| {
            MinerError::InvalidRequest(format!(
                "share journal {} is already locked or cannot be locked: {error}",
                path.display()
            ))
        })?;
        if !file.metadata()?.is_file() {
            return Err(MinerError::InvalidRequest(format!(
                "share journal {} is not a regular file",
                path.display()
            )));
        }
        reject_existing_journal_symlink(path)?;
        verify_locked_journal_path(&file, path)?;
        let journal_bytes = file.metadata()?.len();
        if journal_bytes > MAX_JOURNAL_BYTES {
            return Err(MinerError::InvalidRequest(format!(
                "share journal {} exceeds the {MAX_JOURNAL_BYTES}-byte safety limit",
                path.display()
            )));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = file.metadata()?.permissions().mode();
            if mode & 0o077 != 0 {
                return Err(MinerError::InvalidRequest(format!(
                    "share journal {} must not be accessible by group or other users",
                    path.display()
                )));
            }
            let parent = journal_parent_directory(path);
            let parent_mode = fs::metadata(parent)?.permissions().mode();
            if parent_mode & 0o022 != 0 {
                return Err(MinerError::InvalidRequest(format!(
                    "share journal parent directory {} must not be writable by group or other users",
                    parent.display()
                )));
            }
        }
        sync_journal_parent_directory(path)?;
        let active_job_attributions = HashMap::new();
        let active_winner_attributions = HashMap::new();
        let mut pending_winners = HashMap::new();
        let mut replayed_winner_identities = HashMap::new();
        let mut seen_job_ids = HashSet::new();
        // The accounting report is the authoritative interpretation of journal
        // history. Run that exact parser before accepting any new share so the
        // online outbox can never continue from a ledger that accounting would
        // later reject. Rewind the cloned descriptor because `File::try_clone`
        // can share its seek position with the locked handle.
        let mut reader = BufReader::new(file.try_clone()?);
        read_accounting_snapshot_from_reader(&mut reader)?;
        let mut replay_file = reader.into_inner();
        replay_file.seek(SeekFrom::Start(0))?;
        let mut reader = BufReader::new(replay_file);
        let mut complete_bytes = 0u64;
        while let Some((line, terminated, consumed)) = read_bounded_journal_line(&mut reader)? {
            if !terminated {
                // A crash can leave one unacknowledged partial append. Discard
                // only that unterminated tail before any new records are added.
                file.set_len(complete_bytes)?;
                file.sync_all()?;
                break;
            }
            complete_bytes = complete_bytes.checked_add(consumed).ok_or_else(|| {
                MinerError::InvalidRequest("share journal length overflowed".to_string())
            })?;
            let record: PersistedShareKey = serde_json::from_slice(&line).map_err(|error| {
                MinerError::InvalidRequest(format!("share journal is corrupted: {error}"))
            })?;
            if record.version != JOURNAL_VERSION {
                return Err(MinerError::InvalidRequest(format!(
                    "share journal contains unsupported version {} record {:?}",
                    record.version, record.record
                )));
            }
            let job_id = parse_job_id(&record.job_id)?;
            match record.record.as_str() {
                "job_activated" => {
                    validate_persisted_job_activation(&record)?;
                    if seen_job_ids.contains(&job_id) {
                        return Err(MinerError::InvalidRequest(
                            "share journal activates a previously used job ID".to_string(),
                        ));
                    }
                    insert_seen_job_id(&mut seen_job_ids, job_id)?;
                }
                "accepted_share" => {
                    required_share_id(&record)?;
                    // A legacy v2 journal might predate explicit activation
                    // records. Its job IDs remain permanently reserved.
                    insert_seen_job_id(&mut seen_job_ids, job_id)?;
                }
                "winner_outbox" => {
                    let share_id = required_share_id(&record)?;
                    insert_seen_job_id(&mut seen_job_ids, job_id)?;
                    let identity = persisted_journal_record_fingerprint(&record);
                    if let Some(previous) = replayed_winner_identities.get(&share_id) {
                        if previous != &identity {
                            return Err(MinerError::InvalidRequest(
                                "share journal redefines a winner share ID with different immutable data"
                                    .to_string(),
                            ));
                        }
                        // An exact duplicate append is idempotent. In
                        // particular, it must not resurrect an already-matured
                        // outbox entry later in the same journal.
                        continue;
                    } else {
                        replayed_winner_identities.insert(share_id, identity);
                        if replayed_winner_identities.len() > MAX_REPLAYED_WINNER_SHARES {
                            return Err(MinerError::InvalidRequest(format!(
                                "share journal contains more than {MAX_REPLAYED_WINNER_SHARES} distinct winner shares"
                            )));
                        }
                    }
                    let winners = persisted_winners(&record, share_id)?;
                    if winners.is_empty() {
                        return Err(MinerError::InvalidRequest(
                            "winner_outbox record contains no network winner".to_string(),
                        ));
                    }
                    for winner in winners {
                        if let Some(previous) = pending_winners.get(&winner.key) {
                            if previous != &winner {
                                return Err(MinerError::InvalidRequest(
                                    "share journal redefines an existing winner with different immutable data"
                                        .to_string(),
                                ));
                            }
                            continue;
                        }
                        pending_winners.insert(winner.key, winner);
                        if pending_winners.len() > MAX_PENDING_WINNERS {
                            return Err(MinerError::InvalidRequest(format!(
                                "share journal contains more than {MAX_PENDING_WINNERS} unconfirmed network winners"
                            )));
                        }
                    }
                }
                "winner_observed" | "winner_orphaned" | "winner_conflicting" | "winner_matured"
                | "winner_confirmed" => {
                    let share_id = required_share_id(&record)?;
                    let chain = WinnerChain::parse(record.chain.as_deref().ok_or_else(|| {
                        MinerError::InvalidRequest("winner status record has no chain".to_string())
                    })?)?;
                    let key = WinnerKey { share_id, chain };
                    let pending = pending_winners.get_mut(&key).ok_or_else(|| {
                        MinerError::InvalidRequest(
                            "share journal updates an unknown or already-matured winner"
                                .to_string(),
                        )
                    })?;
                    let confirmed_hash = record.block_hash.as_deref().ok_or_else(|| {
                        MinerError::InvalidRequest(
                            "winner status record has no block_hash".to_string(),
                        )
                    })?;
                    let confirmed_height = record.height.ok_or_else(|| {
                        MinerError::InvalidRequest("winner status record has no height".to_string())
                    })?;
                    if pending.job_id != record.job_id
                        || !pending
                            .block_hash_display
                            .eq_ignore_ascii_case(confirmed_hash)
                        || pending.height != confirmed_height
                    {
                        return Err(MinerError::InvalidRequest(
                            "winner status metadata does not match its immutable outbox entry"
                                .to_string(),
                        ));
                    }
                    match record.record.as_str() {
                        "winner_observed" | "winner_confirmed" => {
                            if pending.observed_on_best_chain {
                                return Err(MinerError::InvalidRequest(
                                    "share journal observes the same winner twice without an intervening orphan transition"
                                        .to_string(),
                                ));
                            }
                            pending.observed_on_best_chain = true;
                            pending.conflicting_witness = false;
                        }
                        "winner_orphaned" => {
                            if !pending.observed_on_best_chain && !pending.conflicting_witness {
                                return Err(MinerError::InvalidRequest(
                                    "share journal orphans a winner that was neither observed nor quarantined"
                                        .to_string(),
                                ));
                            }
                            pending.observed_on_best_chain = false;
                            pending.conflicting_witness = false;
                        }
                        "winner_conflicting" => {
                            if chain != WinnerChain::Wcash {
                                return Err(MinerError::InvalidRequest(
                                    "only a Wcash winner can enter conflicting-witness quarantine"
                                        .to_string(),
                                ));
                            }
                            if pending.conflicting_witness {
                                return Err(MinerError::InvalidRequest(
                                    "share journal quarantines the same conflicting witness twice without exact best-chain observation"
                                        .to_string(),
                                ));
                            }
                            pending.observed_on_best_chain = false;
                            pending.conflicting_witness = true;
                        }
                        "winner_matured" => {
                            if !pending.observed_on_best_chain || pending.conflicting_witness {
                                return Err(MinerError::InvalidRequest(
                                    "share journal matures a winner before best-chain observation"
                                        .to_string(),
                                ));
                            }
                            pending_winners.remove(&key);
                        }
                        _ => unreachable!("status records are filtered by the outer match"),
                    }
                }
                _ => {
                    return Err(MinerError::InvalidRequest(format!(
                        "share journal contains unsupported version {} record {:?}",
                        record.version, record.record
                    )));
                }
            }
        }
        Ok(Self {
            state: Mutex::new(JournalState {
                file,
                bytes_written: complete_bytes,
                poisoned: false,
                active_job: None,
                seen_job_ids,
                active_job_attributions,
                active_winner_attributions,
                pending_winners,
            }),
            path: path.to_path_buf(),
        })
    }

    fn activate_job(&self, active_job: ActiveJournalJob) -> Result<(), MinerError> {
        let job_id = parse_job_id(&active_job.job_id)?;
        parse_canonical_journal_hex(&active_job.child_hash_display, "activated Wcash block hash")?;
        if active_job.child_height == 0 || active_job.parent_height == 0 {
            return Err(MinerError::InvalidRequest(
                "activated native job heights must be positive".to_string(),
            ));
        }
        let mut state = self.lock_state()?;
        if state.seen_job_ids.contains(&job_id) {
            return Err(MinerError::StaleNativeJob(format!(
                "native job ID {} was already activated or recorded; refusing unsafe reuse",
                active_job.job_id
            )));
        }
        ensure_job_generation_capacity(state.seen_job_ids.len(), false)?;
        let record = json!({
            "version": JOURNAL_VERSION,
            "record": "job_activated",
            "recorded_at": unix_timestamp()?,
            "job_id": &active_job.job_id,
            "wcash_block_hash": &active_job.child_hash_display,
            "wcash_height": active_job.child_height,
            "zcash_height": active_job.parent_height,
        });
        let mut encoded = serde_json::to_vec(&record)?;
        encoded.push(b'\n');
        append_synced_journal_record(&mut state, &self.path, &encoded)?;
        state.seen_job_ids.insert(job_id);
        state.active_job_attributions.clear();
        state.active_winner_attributions.clear();
        state.active_job = Some(Arc::new(active_job));
        Ok(())
    }

    fn generation_count(&self) -> Result<u64, MinerError> {
        let state = self.lock_state()?;
        u64::try_from(state.seen_job_ids.len()).map_err(|_| {
            MinerError::InvalidRequest(
                "the durable mining generation count exceeds 64 bits".to_string(),
            )
        })
    }

    fn record(
        &self,
        worker: &str,
        authentication: JournalWorkerAuthentication,
        job_id: &str,
        share: &ValidatedNativeShare,
    ) -> Result<[u8; 32], MinerError> {
        validate_attribution_worker(worker)?;
        let mut state = self.lock_state()?;
        let active_job = active_job_for_share(&state, job_id)?;
        let share_id = share_id(job_id, share);
        let is_network_winner = share.wcash_candidate().is_some() || share.parent_block().is_some();
        let wcash_block = share
            .wcash_candidate()
            .map(|winner| {
                complete_wcash_candidate(
                    active_job.child_candidate_bytes.as_ref(),
                    &active_job.child_hash_display,
                    winner.encoded_proof(),
                )
            })
            .transpose()?;
        let zcash_block = share.parent_block().map(<[u8]>::to_vec);
        let timestamp = unix_timestamp()?;
        let record = json!({
            "version": JOURNAL_VERSION,
            "record": if is_network_winner { "winner_outbox" } else { "accepted_share" },
            "accepted_at": timestamp,
            "share_id": hex::encode(share_id),
            "worker": worker,
            "worker_authentication": authentication.as_str(),
            "job_id": job_id,
            "parent_hash_le": hex::encode(share.parent_block_hash().into_le_bytes()),
            "share_target": display_target(share.accepted_target()),
            "wcash_candidate": share.wcash_candidate().is_some(),
            "zcash_candidate": share.parent_block().is_some(),
            "wcash_block_hash": &active_job.child_hash_display,
            "wcash_height": active_job.child_height,
            "zcash_height": active_job.parent_height,
            "wcash_block": wcash_block.as_deref().map(hex::encode),
            "zcash_block": zcash_block.as_deref().map(hex::encode),
        });
        let persisted_record: PersistedShareKey = serde_json::from_value(record.clone())?;
        let identity = persisted_share_identity(&persisted_record)?;
        if is_matching_replay(&state, share_id, &identity)? {
            return Ok(share_id);
        }
        if !is_network_winner && state.active_job_attributions.len() >= MAX_SHARES_PER_JOB {
            return Err(MinerError::InvalidRequest(format!(
                "share journal reached the {MAX_SHARES_PER_JOB}-share per-job safety limit; rotate work before accepting more shares"
            )));
        }
        if is_network_winner {
            let additional_winners = [
                (WinnerChain::Wcash, wcash_block.is_some()),
                (WinnerChain::Zcash, zcash_block.is_some()),
            ]
            .into_iter()
            .filter(|(chain, present)| {
                *present
                    && !state.pending_winners.contains_key(&WinnerKey {
                        share_id,
                        chain: *chain,
                    })
            })
            .count();
            ensure_pending_winner_capacity(state.pending_winners.len(), additional_winners)?;
        }
        let mut encoded = serde_json::to_vec(&record)?;
        encoded.push(b'\n');
        append_synced_journal_record(&mut state, &self.path, &encoded)?;
        if is_network_winner {
            state.active_winner_attributions.insert(share_id, identity);
            if let Some(block_bytes) = wcash_block {
                let key = WinnerKey {
                    share_id,
                    chain: WinnerChain::Wcash,
                };
                state.pending_winners.insert(
                    key,
                    PendingWinner {
                        key,
                        job_id: job_id.to_string(),
                        block_hash_display: active_job.child_hash_display.clone(),
                        height: active_job.child_height,
                        block_bytes,
                        observed_on_best_chain: false,
                        conflicting_witness: false,
                    },
                );
            }
            if let Some(block_bytes) = zcash_block {
                let key = WinnerKey {
                    share_id,
                    chain: WinnerChain::Zcash,
                };
                state.pending_winners.insert(
                    key,
                    PendingWinner {
                        key,
                        job_id: job_id.to_string(),
                        block_hash_display: display_hash(share.parent_block_hash().into_le_bytes()),
                        height: active_job.parent_height,
                        block_bytes,
                        observed_on_best_chain: false,
                        conflicting_witness: false,
                    },
                );
            }
        } else {
            state.active_job_attributions.insert(share_id, identity);
        }
        Ok(share_id)
    }

    fn all_pending(&self) -> Result<Vec<PendingWinner>, MinerError> {
        Ok(self
            .lock_state()?
            .pending_winners
            .values()
            .cloned()
            .collect())
    }

    fn has_pending_wcash_winner(&self, job_id: &str) -> Result<bool, MinerError> {
        Ok(self
            .lock_state()?
            .pending_winners
            .values()
            .any(|winner| winner.key.chain == WinnerChain::Wcash && winner.job_id == job_id))
    }

    fn status(&self) -> Result<WinnerOutboxStatus, MinerError> {
        let state = self.lock_state()?;
        let mut status = WinnerOutboxStatus {
            retention_confirmations: WINNER_RETENTION_CONFIRMATIONS,
            ..WinnerOutboxStatus::default()
        };
        for winner in state.pending_winners.values() {
            match winner.key.chain {
                WinnerChain::Wcash => status.pending_wcash += 1,
                WinnerChain::Zcash => status.pending_zcash += 1,
            }
            status.observed += usize::from(winner.observed_on_best_chain);
            status.quarantined += usize::from(winner.conflicting_witness);
        }
        Ok(status)
    }

    fn mark_status(&self, winner: &PendingWinner, status: WinnerStatus) -> Result<(), MinerError> {
        let mut state = self.lock_state()?;
        let Some(current) = state.pending_winners.get(&winner.key) else {
            return Ok(());
        };
        if current.job_id != winner.job_id
            || current.block_hash_display != winner.block_hash_display
            || current.height != winner.height
            || current.block_bytes != winner.block_bytes
        {
            return Err(MinerError::InvalidRequest(
                "winner status does not match the durable outbox entry".to_string(),
            ));
        }
        match status {
            WinnerStatus::Observed
                if current.observed_on_best_chain && !current.conflicting_witness =>
            {
                return Ok(())
            }
            WinnerStatus::Orphaned
                if !current.observed_on_best_chain && !current.conflicting_witness =>
            {
                return Ok(())
            }
            WinnerStatus::Conflicting if current.key.chain != WinnerChain::Wcash => {
                return Err(MinerError::InvalidRequest(
                    "only a Wcash winner can enter conflicting-witness quarantine".to_string(),
                ))
            }
            WinnerStatus::Conflicting if current.conflicting_witness => return Ok(()),
            WinnerStatus::Matured
                if !current.observed_on_best_chain || current.conflicting_witness =>
            {
                return Err(MinerError::InvalidRequest(
                    "cannot mature a winner before best-chain observation".to_string(),
                ))
            }
            _ => {}
        }
        let timestamp = unix_timestamp()?;
        let record = json!({
            "version": JOURNAL_VERSION,
            "record": status.as_record(),
            "recorded_at": timestamp,
            "share_id": hex::encode(winner.key.share_id),
            "job_id": &winner.job_id,
            "chain": winner.key.chain.as_str(),
            "block_hash": &winner.block_hash_display,
            "height": winner.height,
        });
        let mut encoded = serde_json::to_vec(&record)?;
        encoded.push(b'\n');
        append_synced_journal_record(&mut state, &self.path, &encoded)?;
        match status {
            WinnerStatus::Observed => {
                let current = state
                    .pending_winners
                    .get_mut(&winner.key)
                    .expect("winner existence was checked while holding the journal lock");
                current.observed_on_best_chain = true;
                current.conflicting_witness = false;
            }
            WinnerStatus::Orphaned => {
                let current = state
                    .pending_winners
                    .get_mut(&winner.key)
                    .expect("winner existence was checked while holding the journal lock");
                current.observed_on_best_chain = false;
                current.conflicting_witness = false;
            }
            WinnerStatus::Conflicting => {
                let current = state
                    .pending_winners
                    .get_mut(&winner.key)
                    .expect("winner existence was checked while holding the journal lock");
                current.observed_on_best_chain = false;
                current.conflicting_witness = true;
            }
            WinnerStatus::Matured => {
                state.pending_winners.remove(&winner.key);
            }
        }
        Ok(())
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, JournalState>, MinerError> {
        self.state.lock().map_err(|_| journal_mutex_error())
    }
}

fn native_backend_outbox_notice(
    winner: &PendingWinner,
    result: &'static str,
    confirmations: Option<u32>,
) -> bool {
    if !crate::diagnostics::native_backend_mode() {
        return false;
    }
    crate::diagnostics::native_backend_outbox(
        winner.key.chain.as_str(),
        &winner.block_hash_display,
        &winner.job_id,
        winner.height,
        result,
        confirmations,
    );
    true
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WinnerStatus {
    Observed,
    Orphaned,
    Conflicting,
    Matured,
}

impl WinnerStatus {
    const fn as_record(self) -> &'static str {
        match self {
            Self::Observed => "winner_observed",
            Self::Orphaned => "winner_orphaned",
            Self::Conflicting => "winner_conflicting",
            Self::Matured => "winner_matured",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedShareKey {
    version: u8,
    record: String,
    job_id: String,
    #[serde(default)]
    share_id: Option<String>,
    #[serde(default)]
    accepted_at: Option<u64>,
    #[serde(default)]
    recorded_at: Option<u64>,
    #[serde(default)]
    worker: Option<String>,
    #[serde(default)]
    worker_authentication: Option<String>,
    #[serde(default)]
    wcash_candidate: bool,
    #[serde(default)]
    zcash_candidate: bool,
    #[serde(default)]
    parent_hash_le: Option<String>,
    #[serde(default)]
    share_target: Option<String>,
    #[serde(default)]
    wcash_block_hash: Option<String>,
    #[serde(default)]
    wcash_height: Option<u32>,
    #[serde(default)]
    zcash_height: Option<u32>,
    #[serde(default)]
    wcash_block: Option<String>,
    #[serde(default)]
    zcash_block: Option<String>,
    #[serde(default)]
    chain: Option<String>,
    #[serde(default)]
    block_hash: Option<String>,
    #[serde(default)]
    height: Option<u32>,
}

fn required_share_id(record: &PersistedShareKey) -> Result<[u8; 32], MinerError> {
    parse_share_id(required_journal_field(
        record.share_id.as_deref(),
        "share_id",
    )?)
}

fn validate_persisted_job_activation(record: &PersistedShareKey) -> Result<(), MinerError> {
    parse_job_id(&record.job_id)?;
    if record.recorded_at == Some(0)
        || record.recorded_at.is_none()
        || record.accepted_at.is_some()
        || record.share_id.is_some()
        || record.worker.is_some()
        || record.worker_authentication.is_some()
        || record.parent_hash_le.is_some()
        || record.share_target.is_some()
        || record.wcash_candidate
        || record.zcash_candidate
        || record.wcash_block.is_some()
        || record.zcash_block.is_some()
        || record.chain.is_some()
        || record.block_hash.is_some()
        || record.height.is_some()
    {
        return Err(MinerError::InvalidRequest(
            "share journal contains malformed job activation metadata".to_string(),
        ));
    }
    let child_hash = required_journal_field(
        record.wcash_block_hash.as_deref(),
        "job_activated.wcash_block_hash",
    )?;
    parse_canonical_journal_hex(child_hash, "job_activated.wcash_block_hash")?;
    if record.wcash_height.is_none_or(|height| height == 0)
        || record.zcash_height.is_none_or(|height| height == 0)
    {
        return Err(MinerError::InvalidRequest(
            "share journal job activation has no positive chain heights".to_string(),
        ));
    }
    Ok(())
}

fn active_job_for_share(
    state: &JournalState,
    job_id: &str,
) -> Result<Arc<ActiveJournalJob>, MinerError> {
    let active_job = state.active_job.as_ref().ok_or_else(|| {
        MinerError::InvalidRequest("share journal has no active mining job".to_string())
    })?;
    if active_job.job_id != job_id {
        return Err(MinerError::InvalidRequest(
            "share belongs to a different or retired journal generation".to_string(),
        ));
    }
    Ok(Arc::clone(active_job))
}

fn persisted_share_attribution(record: &PersistedShareKey) -> Result<ShareAttribution, MinerError> {
    let worker = required_journal_field(record.worker.as_deref(), "share.worker")?;
    validate_attribution_worker(worker)?;
    Ok(ShareAttribution {
        worker: worker.to_string(),
        authentication: JournalWorkerAuthentication::from_persisted(
            record.worker_authentication.as_deref(),
        )?,
    })
}

fn persisted_share_identity(record: &PersistedShareKey) -> Result<ShareReplayIdentity, MinerError> {
    if record.accepted_at == Some(0) {
        return Err(MinerError::InvalidRequest(
            "share journal has an invalid zero acceptance timestamp".to_string(),
        ));
    }
    Ok(ShareReplayIdentity {
        attribution: persisted_share_attribution(record)?,
        accepted_at: record.accepted_at,
        immutable_fingerprint: persisted_share_fingerprint(record),
    })
}

fn persisted_journal_record_fingerprint(record: &PersistedShareKey) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"Wcash/share-journal/exact-record/v1\0");
    update_fingerprint_optional_u64(&mut digest, record.accepted_at);
    digest.update(persisted_share_fingerprint(record));
    digest.finalize().into()
}

fn persisted_share_fingerprint(record: &PersistedShareKey) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"Wcash/share-journal/immutable-replay/v1\0");
    update_fingerprint_bytes(&mut digest, record.record.as_bytes());
    update_fingerprint_bytes(&mut digest, record.job_id.as_bytes());
    update_fingerprint_optional(&mut digest, record.worker.as_deref());
    update_fingerprint_optional(&mut digest, record.worker_authentication.as_deref());
    update_fingerprint_optional(&mut digest, record.parent_hash_le.as_deref());
    update_fingerprint_optional(&mut digest, record.share_target.as_deref());
    digest.update([
        u8::from(record.wcash_candidate),
        u8::from(record.zcash_candidate),
    ]);
    update_fingerprint_optional(&mut digest, record.wcash_block_hash.as_deref());
    update_fingerprint_optional_u32(&mut digest, record.wcash_height);
    update_fingerprint_optional_u32(&mut digest, record.zcash_height);
    update_fingerprint_optional(&mut digest, record.wcash_block.as_deref());
    update_fingerprint_optional(&mut digest, record.zcash_block.as_deref());
    digest.finalize().into()
}

fn update_fingerprint_bytes(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u64).to_le_bytes());
    digest.update(value);
}

fn update_fingerprint_optional(digest: &mut Sha256, value: Option<&str>) {
    digest.update([u8::from(value.is_some())]);
    if let Some(value) = value {
        update_fingerprint_bytes(digest, value.as_bytes());
    }
}

fn update_fingerprint_optional_u32(digest: &mut Sha256, value: Option<u32>) {
    digest.update([u8::from(value.is_some())]);
    if let Some(value) = value {
        digest.update(value.to_le_bytes());
    }
}

fn update_fingerprint_optional_u64(digest: &mut Sha256, value: Option<u64>) {
    digest.update([u8::from(value.is_some())]);
    if let Some(value) = value {
        digest.update(value.to_le_bytes());
    }
}

fn validate_attribution_worker(worker: &str) -> Result<(), MinerError> {
    if worker.is_empty()
        || worker.len() > 128
        || !worker
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-' | b'_' | b':'))
    {
        return Err(MinerError::InvalidRequest(
            "share worker must contain 1..=128 ASCII letters, digits, '.', '-', '_', or ':'"
                .to_string(),
        ));
    }
    Ok(())
}

fn is_matching_replay(
    state: &JournalState,
    share_id: [u8; 32],
    identity: &ShareReplayIdentity,
) -> Result<bool, MinerError> {
    let existing = state
        .active_job_attributions
        .get(&share_id)
        .or_else(|| state.active_winner_attributions.get(&share_id));
    match existing {
        None => Ok(false),
        Some(existing)
            if existing.attribution == identity.attribution
                && existing.immutable_fingerprint == identity.immutable_fingerprint =>
        {
            Ok(true)
        }
        Some(_) => Err(MinerError::InvalidRequest(
            "share replay conflicts with immutable data in the durable journal entry".to_string(),
        )),
    }
}

fn persisted_winners(
    record: &PersistedShareKey,
    share_id: [u8; 32],
) -> Result<Vec<PendingWinner>, MinerError> {
    let expected_parent_hash = parse_raw_hash(
        required_journal_field(
            record.parent_hash_le.as_deref(),
            "winner_outbox.parent_hash_le",
        )?,
        "winner_outbox.parent_hash_le",
    )?;
    let mut winners = Vec::with_capacity(2);
    if record.wcash_candidate {
        let block_hash_display = required_journal_field(
            record.wcash_block_hash.as_deref(),
            "winner_outbox.wcash_block_hash",
        )?
        .to_string();
        parse_display_hash(&block_hash_display, "winner_outbox.wcash_block_hash")?;
        let height = record.wcash_height.ok_or_else(|| {
            MinerError::InvalidRequest("winner_outbox has no Wcash height".to_string())
        })?;
        let block_bytes = decode_bounded_hex(
            required_journal_field(record.wcash_block.as_deref(), "winner_outbox.wcash_block")?,
            "winner_outbox.wcash_block",
            MAX_CHILD_BLOCK_BYTES,
        )?;
        let recovered_parent_hash = validate_persisted_winner_block(
            &block_bytes,
            &block_hash_display,
            height,
            PersistedWinnerBlockKind::Wcash,
        )?;
        if recovered_parent_hash != expected_parent_hash {
            return Err(MinerError::InvalidRequest(
                "share journal Wcash winner is bound to a different parent header".to_string(),
            ));
        }
        let key = WinnerKey {
            share_id,
            chain: WinnerChain::Wcash,
        };
        winners.push(PendingWinner {
            key,
            job_id: record.job_id.clone(),
            block_hash_display,
            height,
            block_bytes,
            observed_on_best_chain: false,
            conflicting_witness: false,
        });
    }
    if record.zcash_candidate {
        let block_hash_display = display_hash(expected_parent_hash);
        let height = record.zcash_height.ok_or_else(|| {
            MinerError::InvalidRequest("winner_outbox has no Zcash height".to_string())
        })?;
        let block_bytes = decode_bounded_hex(
            required_journal_field(record.zcash_block.as_deref(), "winner_outbox.zcash_block")?,
            "winner_outbox.zcash_block",
            MAX_CHILD_BLOCK_BYTES,
        )?;
        let recovered_parent_hash = validate_persisted_winner_block(
            &block_bytes,
            &block_hash_display,
            height,
            PersistedWinnerBlockKind::Zcash,
        )?;
        if recovered_parent_hash != expected_parent_hash {
            return Err(MinerError::InvalidRequest(
                "share journal Zcash winner is bound to a different parent header".to_string(),
            ));
        }
        let key = WinnerKey {
            share_id,
            chain: WinnerChain::Zcash,
        };
        winners.push(PendingWinner {
            key,
            job_id: record.job_id.clone(),
            block_hash_display,
            height,
            block_bytes,
            observed_on_best_chain: false,
            conflicting_witness: false,
        });
    }
    Ok(winners)
}

fn required_journal_field<'a>(value: Option<&'a str>, field: &str) -> Result<&'a str, MinerError> {
    value.ok_or_else(|| MinerError::InvalidRequest(format!("share journal has no {field}")))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PersistedWinnerBlockKind {
    Wcash,
    Zcash,
}

/// Validates canonical winner bytes, immutable metadata and real proof-of-work.
/// Full contextual consensus remains the validating node's responsibility.
pub(crate) fn validate_persisted_winner_block(
    block_bytes: &[u8],
    expected_hash_display: &str,
    expected_height: u32,
    kind: PersistedWinnerBlockKind,
) -> Result<[u8; 32], MinerError> {
    if kind == PersistedWinnerBlockKind::Zcash {
        return validate_persisted_zcash_winner_block(
            block_bytes,
            expected_hash_display,
            expected_height,
        );
    }
    let block: Block = block_bytes.zcash_deserialize_into().map_err(|error| {
        MinerError::InvalidRequest(format!("share journal contains an invalid block: {error}"))
    })?;
    if block.zcash_serialize_to_vec()? != block_bytes {
        return Err(MinerError::InvalidRequest(
            "share journal contains a non-canonical block".to_string(),
        ));
    }
    let expected_hash = parse_display_hash(expected_hash_display, "winner_outbox block hash")?;
    if block.hash().0 != expected_hash
        || block.coinbase_height().map(u32::from) != Some(expected_height)
        || block.header.version != WCASH_BLOCK_WIRE_VERSION
    {
        return Err(MinerError::InvalidRequest(
            "share journal winner metadata does not match its exact block".to_string(),
        ));
    }
    // This shared gate also covers accounting reads and backend-journal
    // recovery, so old no-fund winners cannot become trusted after upgrade.
    validate_recovered_wcash_funding(&block)?;
    if block
        .header
        .solution
        .as_wcash()
        .is_none_or(|witness| witness.is_empty())
    {
        return Err(MinerError::InvalidRequest(
            "share journal Wcash winner has no AuxPoW witness".to_string(),
        ));
    }
    let expanded = block
        .header
        .difficulty_threshold
        .to_expanded()
        .ok_or_else(|| {
            MinerError::InvalidRequest(
                "share journal Wcash winner has an invalid compact target".to_string(),
            )
        })?;
    if expanded.to_compact() != block.header.difficulty_threshold {
        return Err(MinerError::InvalidRequest(
            "share journal Wcash winner has a non-canonical compact target".to_string(),
        ));
    }
    let expanded_value: U256 = expanded.into();
    let target = Target::from_le_bytes(expanded_value.to_little_endian()).map_err(|error| {
        MinerError::InvalidRequest(format!(
            "share journal winner has an invalid target: {error}"
        ))
    })?;

    let witness = block
        .header
        .solution
        .as_wcash()
        .expect("the Wcash witness variant and non-empty bytes were checked above");
    let proof = AuxPowProof::decode(witness.as_bytes()).map_err(|error| {
        MinerError::InvalidRequest(format!(
            "share journal Wcash winner contains malformed AuxPoW: {error}"
        ))
    })?;
    let network = recovered_wcash_network(&block)?;
    let rules = ParentCoinbaseRules::for_candidate_height_with_nu8(
        expected_height,
        network.wcash_nu7_parent_activation_height().map(u32::from),
        network.wcash_nu8_parent_activation_height().map(u32::from),
    )?;
    proof
        .validate_with_parent_rules(block.hash().0, target, rules)
        .map_err(|error| {
            MinerError::InvalidRequest(format!(
                "share journal Wcash winner contains invalid AuxPoW: {error}"
            ))
        })?;
    Ok(proof.parent_header().block_hash().into_le_bytes())
}

/// Decode Zcash with its independently pinned modern codec, while retaining
/// every exact-byte, identity, target and real Equihash replay check.
fn validate_persisted_zcash_winner_block(
    block_bytes: &[u8],
    expected_hash_display: &str,
    expected_height: u32,
) -> Result<[u8; 32], MinerError> {
    use wcash_zec_parent_nu8::chain::{
        block::Block as ParentBlock,
        serialization::{ZcashDeserializeInto as ParentDeserialize, ZcashSerialize as _},
        work::difficulty::U256 as ParentU256,
    };

    let block: ParentBlock =
        ParentDeserialize::zcash_deserialize_into(block_bytes).map_err(|error| {
            MinerError::InvalidRequest(format!(
                "share journal contains an invalid Zcash block: {error}"
            ))
        })?;
    if block.zcash_serialize_to_vec().map_err(|error| {
        MinerError::InvalidRequest(format!(
            "share journal Zcash block cannot be serialized: {error}"
        ))
    })? != block_bytes
    {
        return Err(MinerError::InvalidRequest(
            "share journal contains a non-canonical Zcash block".to_string(),
        ));
    }
    let expected_hash = parse_display_hash(expected_hash_display, "winner_outbox block hash")?;
    if block.hash().0 != expected_hash
        || block.coinbase_height().map(u32::from) != Some(expected_height)
    {
        return Err(MinerError::InvalidRequest(
            "share journal winner metadata does not match its exact block".to_string(),
        ));
    }
    let expanded = block
        .header
        .difficulty_threshold
        .to_expanded()
        .ok_or_else(|| {
            MinerError::InvalidRequest(
                "share journal Zcash winner has an invalid compact target".to_string(),
            )
        })?;
    if expanded.to_compact() != block.header.difficulty_threshold {
        return Err(MinerError::InvalidRequest(
            "share journal Zcash winner has a non-canonical compact target".to_string(),
        ));
    }
    let expanded: ParentU256 = expanded.into();
    let target = Target::from_le_bytes(expanded.to_little_endian()).map_err(|error| {
        MinerError::InvalidRequest(format!(
            "share journal winner has an invalid target: {error}"
        ))
    })?;
    if !target.is_met_by_le_hash(block.hash().0) {
        return Err(MinerError::InvalidRequest(
            "share journal Zcash winner does not meet its compact target".to_string(),
        ));
    }
    block
        .header
        .solution
        .check(&block.header)
        .map_err(|error| {
            MinerError::InvalidRequest(format!(
                "share journal Zcash winner contains invalid Equihash: {error}"
            ))
        })?;
    Ok(block.hash().0)
}

fn validate_recovered_wcash_winner(
    block_bytes: &[u8],
    height: u32,
    hash: &str,
) -> Result<(), MinerError> {
    let block: Block = block_bytes.zcash_deserialize_into().map_err(|error| {
        MinerError::InvalidRequest(format!("retained Wcash winner is undecodable: {error}"))
    })?;
    if block.zcash_serialize_to_vec()? != block_bytes
        || block.hash().0 != parse_display_hash(hash, "retained Wcash winner hash")?
        || block.coinbase_height().map(u32::from) != Some(height)
        || block.header.version != WCASH_BLOCK_WIRE_VERSION
    {
        return Err(MinerError::InvalidRequest(
            "retained Wcash winner bytes do not match their immutable metadata".to_string(),
        ));
    }
    validate_recovered_wcash_funding(&block)
}

/// Derives the historical child network from the preserved transaction domain,
/// never from the current parent tip or today's payout configuration.
fn recovered_wcash_network(block: &Block) -> Result<Network, MinerError> {
    use zcash_protocol::consensus::BranchId;

    let coinbase = block.transactions.first().ok_or_else(|| {
        MinerError::InvalidRequest("retained Wcash winner has no coinbase".to_string())
    })?;
    match coinbase
        .embedded_consensus_branch_id()
        .and_then(|branch| BranchId::try_from(u32::from(branch)).ok())
    {
        Some(BranchId::WcashMainnetV1) => Network::try_new_wcash_mainnet().map_err(|error| {
            MinerError::InvalidRequest(format!("cannot inspect retained Mainnet winner: {error}"))
        }),
        Some(BranchId::WcashTestnetV3) => Ok(Network::new_wcash_testnet()),
        Some(BranchId::WcashRegtestV1) => Ok(Network::new_wcash_regtest()),
        _ => Err(MinerError::InvalidRequest(
            "retained Wcash winner has an unknown transaction domain; preserve the journal for operator review".to_string(),
        )),
    }
}

/// Validate current funding rules independently of an older journal's attestation.
///
/// Historical payout authorities can differ from today's configured miner. Their
/// original attribution remains bound to immutable coinbase bytes and job metadata;
/// this check neither substitutes a new recipient nor rewrites retained winners.
fn validate_recovered_wcash_funding(block: &Block) -> Result<(), MinerError> {
    let height = block.coinbase_height().ok_or_else(|| {
        MinerError::InvalidRequest("retained Wcash winner has no coinbase height".to_string())
    })?;
    if height == Height::MIN {
        return Ok(());
    }
    let coinbase = block.transactions.first().ok_or_else(|| {
        MinerError::InvalidRequest("retained Wcash winner has no coinbase".to_string())
    })?;
    let network = recovered_wcash_network(block)?;
    if WCASH_FOUNDATION_TEST_FIXTURE_ENABLED && !network.is_wcash_regtest() {
        return Err(MinerError::InvalidRequest(
            "funding-test-fixture cannot recover public-network Wcash winners".to_string(),
        ));
    }
    let gross = block_subsidy(height, &network).map_err(|error| {
        MinerError::InvalidRequest(format!("retained Wcash subsidy is invalid: {error}"))
    })?;
    let outputs = coinbase.outputs();
    let fund_index = wcash_foundation_fund_output_index(height, &network, gross, &outputs)
        .map_err(|error| MinerError::InvalidRequest(format!(
            "retained Wcash winner violates the foundation policy: {error}; preserve the journal and use an upgraded validating node; incompatible winner bytes must not be replayed or credited"
        )))?;
    let has_miner_transparent = outputs.len() > usize::from(fund_index.is_some());
    let has_ironwood = coinbase.ironwood_actions().next().is_some();
    if coinbase.has_sapling_shielded_data()
        || coinbase.has_orchard_shielded_data()
        || has_miner_transparent == has_ironwood
    {
        return Err(MinerError::InvalidRequest(
            "retained Wcash winner violates the miner payout-mode rules".to_string(),
        ));
    }
    let transparent_value = outputs
        .iter()
        .try_fold(0i64, |sum, output| sum.checked_add(output.value.zatoshis()))
        .ok_or_else(|| {
            MinerError::InvalidRequest("retained Wcash output value overflows".to_string())
        })?;
    let ironwood_balance = coinbase
        .ironwood_value_balance()
        .ironwood_amount()
        .zatoshis();
    let total = transparent_value
        .checked_sub(ironwood_balance)
        .ok_or_else(|| {
            MinerError::InvalidRequest("retained Wcash total coinbase value overflows".to_string())
        })?;
    if total < gross.zatoshis() || total > MAX_WCASH_COINBASE_VALUE {
        return Err(MinerError::InvalidRequest(
            "retained Wcash winner has an invalid total coinbase value".to_string(),
        ));
    }
    if has_ironwood
        && (ironwood_balance > 0
            || !zebra_chain::primitives::zcash_note_encryption::ironwood_outputs_are_private_from_zero_ovk(
                coinbase, &network, height,
            ))
    {
        return Err(MinerError::InvalidRequest(
            "retained Wcash winner violates the private Ironwood payout rules".to_string(),
        ));
    }
    Ok(())
}

fn read_bounded_journal_line<R: BufRead>(
    reader: &mut R,
) -> Result<Option<(Vec<u8>, bool, u64)>, MinerError> {
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            let consumed = u64::try_from(line.len()).map_err(|_| {
                MinerError::InvalidRequest("share journal line length overflowed".to_string())
            })?;
            return Ok((!line.is_empty()).then_some((line, false, consumed)));
        }
        let (chunk_len, terminated) = match available.iter().position(|byte| *byte == b'\n') {
            Some(position) => (position, true),
            None => (available.len(), false),
        };
        if line.len().saturating_add(chunk_len) > MAX_JOURNAL_RECORD_BYTES {
            return Err(MinerError::InvalidRequest(format!(
                "share journal contains a record larger than {MAX_JOURNAL_RECORD_BYTES} bytes"
            )));
        }
        line.extend_from_slice(&available[..chunk_len]);
        let consumed_now = chunk_len + usize::from(terminated);
        reader.consume(consumed_now);
        if terminated {
            let consumed = u64::try_from(line.len().saturating_add(1)).map_err(|_| {
                MinerError::InvalidRequest("share journal line length overflowed".to_string())
            })?;
            return Ok(Some((line, true, consumed)));
        }
    }
}

fn share_id(job_id: &str, share: &ValidatedNativeShare) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"Wcash/share-journal/v2\0");
    hash.update(
        u64::try_from(job_id.len())
            .expect("usize lengths fit in u64 on supported platforms")
            .to_le_bytes(),
    );
    hash.update(job_id.as_bytes());
    hash.update(share.parent_block_hash().into_le_bytes());
    hash.finalize().into()
}

fn unix_timestamp() -> Result<u64, MinerError> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| {
            MinerError::InvalidRequest(format!("system clock precedes Unix epoch: {error}"))
        })?
        .as_secs())
}

fn journal_length_after_append(
    state: &JournalState,
    record_bytes: usize,
) -> Result<u64, MinerError> {
    if state.poisoned {
        return Err(MinerError::InvalidRequest(
            "share journal is poisoned after an append or durability failure; restart the coordinator to recover its unterminated tail"
                .to_string(),
        ));
    }
    if record_bytes > MAX_JOURNAL_RECORD_BYTES {
        return Err(MinerError::InvalidRequest(format!(
            "share journal record exceeds the {MAX_JOURNAL_RECORD_BYTES}-byte safety limit"
        )));
    }
    let record_bytes = u64::try_from(record_bytes).map_err(|_| {
        MinerError::InvalidRequest("share journal record length overflowed".to_string())
    })?;
    let new_length = state
        .bytes_written
        .checked_add(record_bytes)
        .ok_or_else(|| MinerError::InvalidRequest("share journal length overflowed".to_string()))?;
    if new_length > MAX_JOURNAL_BYTES {
        return Err(MinerError::InvalidRequest(format!(
            "share journal reached the {MAX_JOURNAL_BYTES}-byte safety limit; stop and archive it before accepting more work"
        )));
    }
    Ok(new_length)
}

fn append_synced_journal_record(
    state: &mut JournalState,
    path: &Path,
    encoded: &[u8],
) -> Result<(), MinerError> {
    let new_length = journal_length_after_append(state, encoded.len())?;
    if let Err(error) = verify_locked_journal_path(&state.file, path) {
        state.poisoned = true;
        return Err(error);
    }
    if let Err(error) = state
        .file
        .write_all(encoded)
        .and_then(|()| state.file.sync_data())
    {
        state.poisoned = true;
        return Err(MinerError::Io(error));
    }
    if let Err(error) = verify_locked_journal_path(&state.file, path) {
        state.poisoned = true;
        return Err(error);
    }
    state.bytes_written = new_length;
    Ok(())
}

#[cfg(unix)]
fn verify_locked_journal_path(file: &File, path: &Path) -> Result<(), MinerError> {
    use std::os::unix::fs::MetadataExt;

    let locked = file.metadata()?;
    let path_metadata = fs::symlink_metadata(path).map_err(|_| {
        MinerError::InvalidRequest(format!(
            "share journal path {} no longer refers to the locked file; stop the coordinator before rotating it",
            path.display()
        ))
    })?;
    if path_metadata.file_type().is_symlink() || !path_metadata.is_file() {
        return Err(MinerError::InvalidRequest(format!(
            "share journal path {} must remain a regular non-symbolic-link file",
            path.display()
        )));
    }
    let current = fs::metadata(path).map_err(|_| {
        MinerError::InvalidRequest(format!(
            "share journal path {} no longer refers to the locked file; stop the coordinator before rotating it",
            path.display()
        ))
    })?;
    if locked.dev() != current.dev() || locked.ino() != current.ino() {
        return Err(MinerError::InvalidRequest(format!(
            "share journal path {} was replaced while the coordinator was running",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(not(unix))]
fn verify_locked_journal_path(_file: &File, path: &Path) -> Result<(), MinerError> {
    let metadata = fs::symlink_metadata(path).map_err(|_| {
        MinerError::InvalidRequest(format!(
            "share journal path {} no longer refers to the locked file",
            path.display()
        ))
    })?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(MinerError::InvalidRequest(format!(
            "share journal path {} is no longer a regular non-symbolic-link file",
            path.display()
        )));
    }
    Ok(())
}

fn reject_existing_journal_symlink(path: &Path) -> Result<(), MinerError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            Err(MinerError::InvalidRequest(format!(
                "share journal {} must not be a symbolic link",
                path.display()
            )))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(MinerError::Io(error)),
    }
}

fn journal_mutex_error() -> MinerError {
    MinerError::InvalidRequest(
        "share journal mutex is poisoned after an internal panic; restart the coordinator before accepting more work"
            .to_string(),
    )
}

fn coordinator_mutex_error(component: &str) -> MinerError {
    MinerError::InvalidRequest(format!(
        "{component} mutex is poisoned after an internal panic; restart the coordinator"
    ))
}

const MAX_WCASH_IVK_FILE_BYTES: usize = 129;

fn read_private_wcash_ivk(path: &Path) -> Result<WcashIncomingViewingKey, MinerError> {
    if !path.is_absolute()
        || path.file_name().is_none()
        || path.components().any(|component| {
            matches!(
                component,
                std::path::Component::CurDir | std::path::Component::ParentDir
            )
        })
        || PathBuf::from_iter(path.components()).as_os_str() != path.as_os_str()
    {
        return Err(MinerError::InvalidRequest(
            "Wcash payout IVK credential path must be absolute and lexically canonical".to_string(),
        ));
    }
    let named = fs::symlink_metadata(path)?;
    if named.file_type().is_symlink() || !named.is_file() {
        return Err(MinerError::InvalidRequest(
            "Wcash payout IVK credential must be a regular non-symbolic-link file".to_string(),
        ));
    }
    let mut file = File::open(path)?;
    validate_opened_private_wcash_ivk(&file, path)?;
    let maximum =
        u64::try_from(MAX_WCASH_IVK_FILE_BYTES).expect("the IVK credential byte limit fits in u64");
    if file.metadata()?.len() > maximum {
        return Err(MinerError::InvalidRequest(format!(
            "Wcash payout IVK credential exceeds {MAX_WCASH_IVK_FILE_BYTES} bytes"
        )));
    }
    let mut encoded = Zeroizing::new(Vec::with_capacity(MAX_WCASH_IVK_FILE_BYTES));
    (&mut file).take(maximum + 1).read_to_end(&mut encoded)?;
    if encoded.len() > MAX_WCASH_IVK_FILE_BYTES {
        return Err(MinerError::InvalidRequest(format!(
            "Wcash payout IVK credential exceeds {MAX_WCASH_IVK_FILE_BYTES} bytes"
        )));
    }
    validate_opened_private_wcash_ivk(&file, path)?;
    if encoded.last() == Some(&b'\n') {
        encoded.pop();
    }
    if encoded.len() != 128 || !encoded.iter().all(u8::is_ascii_hexdigit) {
        return Err(MinerError::InvalidRequest(
            "Wcash payout IVK credential must contain exactly 128 hexadecimal characters"
                .to_string(),
        ));
    }
    let mut decoded = Zeroizing::new([0_u8; 64]);
    hex::decode_to_slice(encoded.as_slice(), decoded.as_mut()).map_err(|_| {
        MinerError::InvalidRequest(
            "Wcash payout IVK credential contains malformed hexadecimal data".to_string(),
        )
    })?;
    WcashIncomingViewingKey::from_raw_bytes(*decoded)
}

fn validate_opened_private_wcash_ivk(file: &File, path: &Path) -> Result<(), MinerError> {
    let opened = file.metadata()?;
    if !opened.is_file() {
        return Err(MinerError::InvalidRequest(
            "Wcash payout IVK credential is not a regular file".to_string(),
        ));
    }
    let named = fs::symlink_metadata(path)?;
    if named.file_type().is_symlink() || !named.is_file() {
        return Err(MinerError::InvalidRequest(
            "Wcash payout IVK credential path changed while it was opened".to_string(),
        ));
    }
    let parent = path.parent().ok_or_else(|| {
        MinerError::InvalidRequest(
            "Wcash payout IVK credential has no parent directory".to_string(),
        )
    })?;
    let parent_metadata = fs::symlink_metadata(parent)?;
    if parent_metadata.file_type().is_symlink() || !parent_metadata.is_dir() {
        return Err(MinerError::InvalidRequest(
            "Wcash payout IVK credential parent must be a non-symbolic-link directory".to_string(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let effective_uid = nix::unistd::geteuid().as_raw();
        if opened.uid() != effective_uid || parent_metadata.uid() != effective_uid {
            return Err(MinerError::InvalidRequest(
                "Wcash payout IVK credential and parent must be owned by the effective user"
                    .to_string(),
            ));
        }
        if opened.permissions().mode() & 0o077 != 0 {
            return Err(MinerError::InvalidRequest(
                "Wcash payout IVK credential must not be accessible by group or other users"
                    .to_string(),
            ));
        }
        if opened.nlink() != 1 {
            return Err(MinerError::InvalidRequest(
                "Wcash payout IVK credential must have exactly one hard link".to_string(),
            ));
        }
        if parent_metadata.permissions().mode() & 0o022 != 0 {
            return Err(MinerError::InvalidRequest(
                "Wcash payout IVK credential parent must not be writable by group or other users"
                    .to_string(),
            ));
        }
        if opened.dev() != named.dev() || opened.ino() != named.ino() {
            return Err(MinerError::InvalidRequest(
                "Wcash payout IVK credential path was replaced while it was opened".to_string(),
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn sync_journal_parent_directory(path: &Path) -> Result<(), MinerError> {
    File::open(journal_parent_directory(path))?.sync_all()?;
    Ok(())
}

fn journal_parent_directory(path: &Path) -> &Path {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

#[cfg(not(unix))]
fn sync_journal_parent_directory(_path: &Path) -> Result<(), MinerError> {
    Ok(())
}

fn ensure_pending_winner_capacity(current: usize, additional: usize) -> Result<(), MinerError> {
    let resulting = current
        .checked_add(additional)
        .ok_or_else(|| MinerError::InvalidRequest("pending winner count overflowed".to_string()))?;
    if resulting > MAX_PENDING_WINNERS {
        return Err(MinerError::InvalidRequest(format!(
            "winner outbox reached the {MAX_PENDING_WINNERS}-entry safety limit; stop mining and restore child/parent RPC availability before accepting more winning shares"
        )));
    }
    Ok(())
}

fn complete_wcash_candidate(
    candidate_bytes: &[u8],
    expected_hash_display: &str,
    proof: &[u8],
) -> Result<Vec<u8>, MinerError> {
    wcash_zcash_aux::AuxPowProof::decode(proof)?;
    let mut block: Block = candidate_bytes.zcash_deserialize_into().map_err(|error| {
        MinerError::InvalidParentTemplate(format!("preserved Wcash candidate is invalid: {error}"))
    })?;
    Arc::make_mut(&mut block.header).solution =
        Solution::for_wcash(proof.to_vec()).map_err(MinerError::WcashWitnessEncoding)?;
    let expected_hash = parse_display_hash(expected_hash_display, "Wcash winner block hash")?;
    if block.hash().0 != expected_hash {
        return Err(MinerError::ChildHeaderMismatch);
    }
    let completed = block.zcash_serialize_to_vec()?;
    if completed.len() > MAX_CHILD_BLOCK_BYTES {
        return Err(MinerError::InvalidParentTemplate(format!(
            "completed Wcash block is {} bytes, maximum is {MAX_CHILD_BLOCK_BYTES}",
            completed.len()
        )));
    }
    Ok(completed)
}

fn retire_child_candidate(
    node: &ZebraRpcClient,
    lease: &ChildCandidateLease,
) -> Result<GenerationRetirement, MinerError> {
    parse_display_hash(&lease.hash, "retired Wcash candidate hash")?;
    parse_canonical_capability(&lease.retire_token, "Wcash candidate retire token")?;
    let response: RetireAuxBlockResponse =
        node.call("retireauxblock", json!([lease.hash, lease.retire_token]))?;
    match response {
        RetireAuxBlockResponse::Retired | RetireAuxBlockResponse::AlreadyAbsent => {
            Ok(GenerationRetirement::Retired)
        }
        RetireAuxBlockResponse::SubmissionStarted => {
            Ok(GenerationRetirement::RetainedForSubmission)
        }
    }
}

fn parse_canonical_capability(encoded: &str, field: &'static str) -> Result<[u8; 32], MinerError> {
    let decoded = parse_raw_hash(encoded, field)?;
    if encoded != hex::encode(decoded) {
        return Err(MinerError::InvalidHexField {
            field,
            reason: "expected canonical lowercase hexadecimal".to_string(),
        });
    }
    Ok(decoded)
}

fn parse_job_id(encoded: &str) -> Result<[u8; 32], MinerError> {
    parse_journal_id(encoded, "job")
}

fn insert_seen_job_id(
    seen_job_ids: &mut HashSet<[u8; 32]>,
    job_id: [u8; 32],
) -> Result<(), MinerError> {
    let already_seen = seen_job_ids.contains(&job_id);
    ensure_job_generation_capacity(seen_job_ids.len(), already_seen)?;
    seen_job_ids.insert(job_id);
    Ok(())
}

fn ensure_job_generation_capacity(count: usize, already_seen: bool) -> Result<(), MinerError> {
    if !already_seen && count >= MAX_JOURNAL_GENERATIONS {
        return Err(MinerError::InvalidRequest(format!(
            "share journal contains more than {MAX_JOURNAL_GENERATIONS} mining generations"
        )));
    }
    Ok(())
}

fn parse_share_id(encoded: &str) -> Result<[u8; 32], MinerError> {
    parse_journal_id(encoded, "share")
}

fn parse_canonical_journal_hex(encoded: &str, field: &'static str) -> Result<[u8; 32], MinerError> {
    let decoded = parse_raw_hash(encoded, field)?;
    if encoded != hex::encode(decoded) {
        return Err(MinerError::InvalidRequest(format!(
            "share journal {field} is not canonical lowercase hexadecimal"
        )));
    }
    Ok(decoded)
}

fn parse_journal_id(encoded: &str, kind: &str) -> Result<[u8; 32], MinerError> {
    if encoded.len() != 64 {
        return Err(MinerError::InvalidRequest(format!(
            "share journal contains a non-32-byte {kind} ID"
        )));
    }
    let decoded: [u8; 32] = hex::decode(encoded)
        .map_err(|error| {
            MinerError::InvalidRequest(format!("share journal contains invalid {kind} ID: {error}"))
        })?
        .try_into()
        .map_err(|bytes: Vec<u8>| {
            MinerError::InvalidRequest(format!(
                "share journal {kind} ID decoded to {} bytes, expected 32",
                bytes.len()
            ))
        })?;
    if encoded != hex::encode(decoded) {
        return Err(MinerError::InvalidRequest(format!(
            "share journal {kind} ID is not canonical lowercase hexadecimal"
        )));
    }
    Ok(decoded)
}

fn parse_raw_hash(encoded: &str, field: &'static str) -> Result<[u8; 32], MinerError> {
    if encoded.len() != 64 {
        return Err(MinerError::InvalidHexField {
            field,
            reason: format!("expected 64 hexadecimal characters, got {}", encoded.len()),
        });
    }
    hex::decode(encoded)
        .map_err(|error| MinerError::InvalidHexField {
            field,
            reason: error.to_string(),
        })?
        .try_into()
        .map_err(|bytes: Vec<u8>| MinerError::InvalidHexField {
            field,
            reason: format!("decoded to {} bytes, expected 32", bytes.len()),
        })
}

fn display_hash(mut raw_little_endian: [u8; 32]) -> String {
    raw_little_endian.reverse();
    hex::encode(raw_little_endian)
}

fn display_target(target: Target) -> String {
    display_hash(target.to_le_bytes())
}

fn parse_display_hash(encoded: &str, field: &'static str) -> Result<[u8; 32], MinerError> {
    if encoded.len() != 64 {
        return Err(MinerError::InvalidHexField {
            field,
            reason: format!("expected 64 hexadecimal characters, got {}", encoded.len()),
        });
    }
    let mut bytes: [u8; 32] = hex::decode(encoded)
        .map_err(|error| MinerError::InvalidHexField {
            field,
            reason: error.to_string(),
        })?
        .try_into()
        .map_err(|bytes: Vec<u8>| MinerError::InvalidHexField {
            field,
            reason: format!("decoded to {} bytes, expected 32", bytes.len()),
        })?;
    bytes.reverse();
    Ok(bytes)
}

fn parse_display_target(encoded: &str) -> Result<Target, MinerError> {
    let bytes = parse_display_hash(encoded, "createauxblock target")?;
    Ok(Target::from_le_bytes(bytes)?)
}

fn decode_bounded_hex(
    encoded: &str,
    field: &'static str,
    maximum_bytes: usize,
) -> Result<Vec<u8>, MinerError> {
    let maximum_chars =
        maximum_bytes
            .checked_mul(2)
            .ok_or_else(|| MinerError::InvalidHexField {
                field,
                reason: "configured size bound overflowed".to_string(),
            })?;
    if encoded.len() > maximum_chars || !encoded.len().is_multiple_of(2) {
        return Err(MinerError::InvalidHexField {
            field,
            reason: format!(
                "expected complete bytes totalling at most {maximum_bytes} bytes, got {} hexadecimal characters",
                encoded.len()
            ),
        });
    }
    hex::decode(encoded).map_err(|error| MinerError::InvalidHexField {
        field,
        reason: error.to_string(),
    })
}

#[cfg(test)]
pub(crate) mod tests {
    #[path = "prefetch_tests.rs"]
    mod prefetch_tests;
    use std::{
        fs,
        io::{ErrorKind, Read},
        net::TcpListener,
    };

    use hex::FromHex;
    use tempfile::tempdir;
    use zcash_address::unified::Encoding;
    use zcash_protocol::consensus::{BranchId, NetworkType};
    use zebra_chain::{
        amount::{Amount, NonNegative},
        block::genesis::wcash_regtest_genesis_block,
        parameters::{NetworkKind, NetworkUpgrade},
        transaction::{LockTime, Transaction},
        transparent,
    };

    use super::*;
    use crate::NativeZcashNetwork;

    fn parent_tip_mismatch() -> MinerError {
        MinerError::ParentTipMismatch {
            expected: "11".repeat(32),
            endpoint: "parent-test".to_string(),
            actual: "22".repeat(32),
        }
    }

    fn child_tip_mismatch() -> MinerError {
        MinerError::ChildTipMismatch {
            expected: "33".repeat(32),
            endpoint: "child-test".to_string(),
            actual: "44".repeat(32),
        }
    }

    #[test]
    fn pool_generation_retains_work_while_exactly_one_chain_is_current() {
        assert_eq!(
            classify_pool_generation_currentness((Ok(()), Ok(())))
                .expect("both current tips remain usable"),
            PoolGenerationCurrentness::Current
        );
        assert_eq!(
            classify_pool_generation_currentness((Ok(()), Err(parent_tip_mismatch())))
                .expect("current child work remains usable"),
            PoolGenerationCurrentness::OneChainUnavailable
        );
        assert_eq!(
            classify_pool_generation_currentness((Err(child_tip_mismatch()), Ok(())))
                .expect("current parent work remains usable"),
            PoolGenerationCurrentness::OneChainUnavailable
        );
        assert!(matches!(
            classify_pool_generation_currentness((
                Err(child_tip_mismatch()),
                Err(parent_tip_mismatch())
            )),
            Err(MinerError::ChildTipMismatch { .. })
        ));
    }

    fn mainnet_genesis_block() -> Block {
        Vec::from_hex(include_str!("../../zebra-test/src/vectors/block-main-0-000-000.txt").trim())
            .expect("mainnet genesis fixture is hex")
            .zcash_deserialize_into()
            .expect("mainnet genesis fixture is a block")
    }

    fn mainnet_block_one() -> Block {
        Vec::from_hex(include_str!("../../zebra-test/src/vectors/block-main-0-000-001.txt").trim())
            .expect("mainnet block fixture is hex")
            .zcash_deserialize_into()
            .expect("mainnet block fixture is a block")
    }

    fn valid_wcash_materialization_fixture(
    ) -> (Vec<u8>, [u8; 32], [u8; 32], crate::SolvedAuxPow, Vec<u8>) {
        let completed_bytes =
            Vec::from_hex(include_str!("vectors/wcash-valid-auxpow-block-1.txt").trim())
                .expect("valid Wcash winner fixture is hex");
        let completed: Block = completed_bytes
            .as_slice()
            .zcash_deserialize_into()
            .expect("valid Wcash winner fixture is a block");
        let child_hash = completed.hash().0;
        let expanded_target: U256 = completed
            .header
            .difficulty_threshold
            .to_expanded()
            .expect("valid Wcash winner has an expanded target")
            .into();
        let child_target = Target::from_le_bytes(expanded_target.to_little_endian())
            .expect("valid Wcash winner target is nonzero");
        let proof_bytes = completed
            .header
            .solution
            .as_wcash()
            .expect("valid Wcash winner carries AuxPoW")
            .as_bytes()
            .to_vec();
        let proof = AuxPowProof::decode(&proof_bytes).expect("valid Wcash AuxPoW decodes");
        let validated = proof
            .validate(child_hash, child_target)
            .expect("valid Wcash AuxPoW passes every consensus check");
        let parent_header = proof.parent_header().as_bytes();
        let parent_header_input: [u8; 108] = parent_header[..108]
            .try_into()
            .expect("the valid parent header has 108 pre-nonce bytes");
        let prepared = crate::PreparedJob::from_live_template(
            child_hash,
            child_target,
            proof.coinbase_bytes().to_vec(),
            parent_header_input,
            proof.parent_merkle_branch().to_vec(),
            proof.auth_data_merkle_branch().to_vec(),
            proof.chain_history_root(),
            validated.commitment().nonce(),
        )
        .expect("the valid proof reconstructs its frozen parent job");
        let solved = prepared
            .finalize(&parent_header[108..140], &parent_header[143..])
            .expect("the valid parent proof finalizes through the production path");
        assert_eq!(
            solved.encoded_proof(),
            proof_bytes,
            "the reconstructed winner must retain the canonical proof bytes"
        );

        let mut proof_free = completed;
        Arc::make_mut(&mut proof_free.header).solution =
            Solution::for_wcash(Vec::new()).expect("an empty Wcash witness is canonical");
        assert_eq!(
            proof_free.hash().0,
            child_hash,
            "the Wcash block ID must remain proof-independent"
        );
        let candidate_bytes = proof_free
            .zcash_serialize_to_vec()
            .expect("proof-free Wcash candidate serializes");

        (
            candidate_bytes,
            prepared.job_id_bytes(),
            child_hash,
            solved,
            completed_bytes,
        )
    }

    fn wcash_reconciliation_fixture() -> PoolBackendWinnerSnapshot {
        let (_, _, block_hash, _, block_bytes) = valid_wcash_materialization_fixture();
        let expected_hash = display_hash(block_hash);
        let parent_hash = validate_persisted_winner_block(
            &block_bytes,
            &expected_hash,
            1,
            PersistedWinnerBlockKind::Wcash,
        )
        .expect("valid Wcash fixture binds its parent");
        PoolBackendWinnerSnapshot::from_test_state(
            crate::pool_backend_journal::JournalWinnerState {
                share_id: Hex32::new([0x54; 32]),
                job_id: Hex32::new([0x55; 32]),
                winner: WinnerDescriptor {
                    chain: MergedChain::Wcash,
                    block_hash_le: Hex32::new(block_hash),
                    height: 1,
                    coinbase_txid_le: Hex32::new([0x56; 32]),
                    reward_zat: 625_000_000,
                    maturity_confirmations: 100,
                },
                parent_hash_le: Hex32::new(parent_hash),
                block_bytes,
                lifecycle: JournalWinnerLifecycle::Pending,
                revision_event_seq: 1,
            },
        )
    }

    fn read_test_rpc_request(stream: &mut std::net::TcpStream) -> serde_json::Value {
        // Accepted sockets inherit the listener's nonblocking mode on some
        // platforms. These scripted servers use blocking request framing.
        stream
            .set_nonblocking(false)
            .expect("make test RPC stream blocking");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("set test RPC read timeout");
        let mut request = Vec::new();
        let mut buffer = [0u8; 4_096];
        let (body_start, content_length) = loop {
            let count = stream.read(&mut buffer).expect("read test RPC request");
            assert!(count > 0, "test RPC request ended before its body");
            request.extend_from_slice(&buffer[..count]);
            assert!(request.len() <= 64 * 1_024, "test RPC request is bounded");
            let Some(header_end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") else {
                continue;
            };
            let body_start = header_end + 4;
            let headers =
                std::str::from_utf8(&request[..header_end]).expect("test RPC headers are UTF-8");
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().expect("valid content length"))
                })
                .expect("test RPC request has a content length");
            if request.len() >= body_start + content_length {
                break (body_start, content_length);
            }
        };
        serde_json::from_slice(&request[body_start..body_start + content_length])
            .expect("test RPC body is JSON")
    }

    fn spawn_scripted_rpc_server(
        results: Vec<serde_json::Value>,
    ) -> (RpcEndpoint, thread::JoinHandle<Vec<serde_json::Value>>) {
        spawn_scripted_rpc_server_with_request_hook(results, |_, _| {})
    }

    fn spawn_scripted_rpc_server_with_request_hook<F>(
        results: Vec<serde_json::Value>,
        request_hook: F,
    ) -> (RpcEndpoint, thread::JoinHandle<Vec<serde_json::Value>>)
    where
        F: Fn(usize, &serde_json::Value) + Send + 'static,
    {
        spawn_scripted_rpc_reply_server(results.into_iter().map(Ok).collect(), request_hook)
    }

    fn spawn_scripted_rpc_reply_server<F>(
        results: Vec<Result<serde_json::Value, serde_json::Value>>,
        request_hook: F,
    ) -> (RpcEndpoint, thread::JoinHandle<Vec<serde_json::Value>>)
    where
        F: Fn(usize, &serde_json::Value) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind test RPC server");
        listener
            .set_nonblocking(true)
            .expect("make test RPC listener nonblocking");
        let endpoint = RpcEndpoint::new(
            format!(
                "http://{}/",
                listener.local_addr().expect("test RPC address")
            ),
            None,
            None,
        )
        .expect("loopback test RPC endpoint");
        let server = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut requests = Vec::new();
            for (request_index, result) in results.into_iter().enumerate() {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == ErrorKind::WouldBlock => {
                            assert!(
                                Instant::now() < deadline,
                                "scripted test RPC request timed out"
                            );
                            thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => panic!("test RPC accept failed: {error}"),
                    }
                };
                let request = read_test_rpc_request(&mut stream);
                request_hook(request_index, &request);
                let response = serde_json::to_vec(&match result {
                    Ok(value) => json!({"jsonrpc":"2.0", "id":request["id"], "result":value}),
                    Err(error) => json!({"jsonrpc":"2.0", "id":request["id"], "error":error}),
                })
                .expect("serialize test RPC response");
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    response.len()
                )
                .expect("write test RPC headers");
                stream
                    .write_all(&response)
                    .expect("write test RPC response");
                requests.push(request);
            }
            let quiet_deadline = Instant::now() + Duration::from_millis(100);
            while Instant::now() < quiet_deadline {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let request = read_test_rpc_request(&mut stream);
                        let response = serde_json::to_vec(&json!({
                            "jsonrpc": "2.0",
                            "id": request["id"],
                            "result": null,
                        }))
                        .expect("serialize unexpected test RPC response");
                        write!(
                            stream,
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            response.len()
                        )
                        .expect("write unexpected test RPC headers");
                        stream
                            .write_all(&response)
                            .expect("write unexpected test RPC response");
                        requests.push(request);
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(error) => panic!("test RPC accept failed: {error}"),
                }
            }
            requests
        });
        (endpoint, server)
    }

    fn journal_share_id(job_id: &str, parent_hash_le: [u8; 32]) -> String {
        let mut hash = Sha256::new();
        hash.update(b"Wcash/share-journal/v2\0");
        hash.update(
            u64::try_from(job_id.len())
                .expect("fixture job length fits u64")
                .to_le_bytes(),
        );
        hash.update(job_id.as_bytes());
        hash.update(parent_hash_le);
        hex::encode(<[u8; 32]>::from(hash.finalize()))
    }

    fn accepted_share_fixture(
        job_id: &str,
        parent_hash_le: [u8; 32],
        worker: &str,
        authentication: Option<&str>,
    ) -> serde_json::Value {
        let mut record = json!({
            "version": JOURNAL_VERSION,
            "record": "accepted_share",
            "accepted_at": 1,
            "job_id": job_id,
            "share_id": journal_share_id(job_id, parent_hash_le),
            "worker": worker,
            "parent_hash_le": hex::encode(parent_hash_le),
            "share_target": "ff".repeat(32),
            "wcash_candidate": false,
            "zcash_candidate": false,
            "wcash_block_hash": "42".repeat(32),
            "wcash_height": 1,
            "zcash_height": 1,
        });
        if let Some(authentication) = authentication {
            record["worker_authentication"] = json!(authentication);
        }
        record
    }

    fn valid_wcash_winner_outbox_fixture() -> serde_json::Value {
        let block_bytes =
            Vec::from_hex(include_str!("vectors/wcash-valid-auxpow-block-1.txt").trim())
                .expect("valid Wcash winner fixture is hex");
        let block: Block = block_bytes
            .zcash_deserialize_into()
            .expect("valid Wcash winner fixture is a block");
        let block_hash = display_hash(block.hash().0);
        let parent_hash_le = validate_persisted_winner_block(
            &block_bytes,
            &block_hash,
            1,
            PersistedWinnerBlockKind::Wcash,
        )
        .expect("Wcash winner fixture has valid AuxPoW");
        let job_id = "73".repeat(32);
        json!({
            "version": JOURNAL_VERSION,
            "record": "winner_outbox",
            "accepted_at": 1,
            "job_id": job_id,
            "share_id": journal_share_id(&job_id, parent_hash_le),
            "worker": "account.rig-01",
            "worker_authentication": "exact_credential",
            "parent_hash_le": hex::encode(parent_hash_le),
            "share_target": "ff".repeat(32),
            "wcash_candidate": true,
            "zcash_candidate": false,
            "wcash_block_hash": block_hash,
            "wcash_height": 1,
            "zcash_height": 1,
            "wcash_block": hex::encode(block_bytes),
        })
    }

    fn wcash_winner_status_fixture(
        outbox: &serde_json::Value,
        record: &'static str,
    ) -> serde_json::Value {
        json!({
            "version": JOURNAL_VERSION,
            "record": record,
            "recorded_at": 2,
            "job_id": outbox["job_id"].clone(),
            "share_id": outbox["share_id"].clone(),
            "chain": "wcash",
            "block_hash": outbox["wcash_block_hash"].clone(),
            "height": outbox["wcash_height"].clone(),
        })
    }

    fn active_job_fixture(byte: u8) -> ActiveJournalJob {
        ActiveJournalJob {
            job_id: format!("{byte:02x}").repeat(32),
            child_hash_display: format!("{:02x}", byte.wrapping_add(1)).repeat(32),
            child_height: 1,
            parent_height: 1,
            child_candidate_bytes: Arc::from([]),
        }
    }

    fn test_zcash_provider(
        template_node: RpcEndpoint,
        proposal_validator: RpcEndpoint,
    ) -> NativeZcashProvider {
        test_zcash_provider_with_delivery_nodes(template_node, proposal_validator, vec![], vec![])
    }

    fn test_zcash_provider_with_delivery_nodes(
        template_node: RpcEndpoint,
        proposal_validator: RpcEndpoint,
        broadcast_nodes: Vec<RpcEndpoint>,
        observer_nodes: Vec<RpcEndpoint>,
    ) -> NativeZcashProvider {
        let config = NativeZcashConfig::new(
            template_node,
            vec![proposal_validator],
            NativeZcashNetwork::Regtest,
            Network::new_regtest(Default::default())
                .genesis_hash()
                .to_string(),
            "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
                .parse()
                .expect("valid Zcash testnet address"),
        )
        .expect("valid test parent-node configuration")
        .with_broadcast_nodes(broadcast_nodes)
        .and_then(|config| config.with_observer_nodes(observer_nodes))
        .expect("delivery and observer endpoints are distinct");
        NativeZcashProvider::connect(config).expect("construct test parent clients")
    }

    fn unused_zcash_provider() -> NativeZcashProvider {
        test_zcash_provider(
            RpcEndpoint::new("http://127.0.0.1:1/", None, None)
                .expect("valid unused template endpoint"),
            RpcEndpoint::new("http://127.0.0.1:2/", None, None)
                .expect("valid unused validator endpoint"),
        )
    }

    #[test]
    fn parent_startup_requires_exact_status_capability_on_every_node() {
        let genesis = Network::new_regtest(Default::default())
            .genesis_hash()
            .to_string();
        let best = json!({
            "state":"best_chain", "hash":genesis, "height":0, "confirmations":1
        });
        let valid = vec![Ok(json!(genesis)), Ok(best.clone())];
        let (template, a) = spawn_scripted_rpc_reply_server(valid.clone(), |_, _| {});
        let (validator, b) = spawn_scripted_rpc_reply_server(valid.clone(), |_, _| {});
        test_zcash_provider(template, validator)
            .require_network_identity(&genesis)
            .expect("both parents prove the exact genesis and required status API");
        for requests in [a.join().unwrap(), b.join().unwrap()] {
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0]["method"], "getblockhash");
            assert_eq!(requests[0]["params"], json!([0]));
            assert_eq!(requests[1]["method"], "getblockstatus");
            assert_eq!(requests[1]["params"], json!([genesis]));
        }

        for invalid in [
            Err(json!({"code":-32601,"message":"Method not found"})),
            Ok(json!({"state":"unknown"})),
            Ok(json!({"state":"side_chain","hash":genesis,"height":0})),
            Ok(json!({"state":"best_chain","hash":"ab".repeat(32),"height":0,"confirmations":1})),
            Ok(json!({"state":"best_chain","hash":genesis,"height":1,"confirmations":1})),
            Ok(json!({"state":"best_chain","hash":genesis,"height":0,"confirmations":0})),
        ] {
            // A correct template node must not mask an incompatible validator;
            // the inverse also rejects before contacting the other node.
            for invalid_template in [false, true] {
                let bad = vec![Ok(json!(genesis)), invalid.clone()];
                let (template_replies, validator_replies) = if invalid_template {
                    (bad, vec![])
                } else {
                    (valid.clone(), bad)
                };
                let (template, a) = spawn_scripted_rpc_reply_server(template_replies, |_, _| {});
                let (validator, b) = spawn_scripted_rpc_reply_server(validator_replies, |_, _| {});
                assert!(test_zcash_provider(template, validator)
                    .require_network_identity(&genesis)
                    .is_err());
                assert_eq!(a.join().unwrap().len(), 2);
                assert_eq!(
                    b.join().unwrap().len(),
                    if invalid_template { 0 } else { 2 }
                );
            }
        }
    }

    fn wcash_winner(observed_on_best_chain: bool) -> PendingWinner {
        let mut block = wcash_regtest_genesis_block().as_ref().clone();
        Arc::make_mut(&mut block.header).solution =
            Solution::for_wcash(vec![0x51, 0x52, 0x53]).expect("test witness is bounded");
        PendingWinner {
            key: WinnerKey {
                share_id: [0x41; 32],
                chain: WinnerChain::Wcash,
            },
            job_id: "42".repeat(32),
            block_hash_display: display_hash(block.hash().0),
            height: 0,
            block_bytes: block
                .zcash_serialize_to_vec()
                .expect("test Wcash block serializes"),
            observed_on_best_chain,
            conflicting_witness: false,
        }
    }

    #[test]
    fn urgent_outbox_retry_does_not_rescan_every_observed_winner() {
        let mut urgent = wcash_winner(false);
        urgent.key.share_id = [0x10; 32];

        let mut historical_unobserved = wcash_winner(false);
        historical_unobserved.key.share_id = [0x15; 32];
        historical_unobserved.job_id = "99".repeat(32);
        historical_unobserved.height = 10;

        let mut first_observed = wcash_winner(true);
        first_observed.key.share_id = [0x20; 32];
        first_observed.height = 20;

        let mut second_observed = wcash_winner(true);
        second_observed.key.share_id = [0x30; 32];
        second_observed.height = 30;

        let mut conflicting = wcash_winner(false);
        conflicting.key.share_id = [0x40; 32];
        conflicting.height = 40;
        conflicting.conflicting_witness = true;

        let pending = vec![
            second_observed.clone(),
            conflicting.clone(),
            historical_unobserved.clone(),
            urgent.clone(),
            first_observed.clone(),
        ];
        assert_eq!(
            pending_winners_for_retry(pending.clone(), Some(&urgent.job_id), false, 0),
            vec![urgent.clone()],
            "a winner-triggered retry must submit only this generation's winner"
        );
        assert!(pending_winners_for_retry(pending.clone(), None, false, 0).is_empty());

        let first_maintenance =
            pending_winners_for_retry(pending.clone(), Some(&urgent.job_id), true, 0);
        assert_eq!(first_maintenance.len(), 3);
        assert!(first_maintenance.contains(&urgent));
        assert!(first_maintenance.contains(&historical_unobserved));
        assert!(first_maintenance.contains(&first_observed));
        assert!(!first_maintenance.contains(&second_observed));
        assert!(!first_maintenance.contains(&conflicting));

        let second_maintenance = pending_winners_for_retry(pending, Some(&urgent.job_id), true, 2);
        assert_eq!(second_maintenance.len(), 3);
        assert!(second_maintenance.contains(&urgent));
        assert!(second_maintenance.contains(&conflicting));
        assert!(second_maintenance.contains(&second_observed));
    }

    #[test]
    fn display_hash_and_target_are_reversed_exactly_once() {
        let display = (0u8..32)
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        let raw = parse_display_hash(&display, "hash").expect("valid display hash");
        assert_eq!(raw, std::array::from_fn(|index| 31 - index as u8));
        assert!(parse_display_target(&"00".repeat(32)).is_err());
        assert!(parse_display_hash("00", "hash").is_err());
    }

    #[test]
    fn parent_tip_snapshot_requires_every_pinned_node_to_agree() {
        let tip_hash = "53".repeat(32);
        let response = json!({
            "blocks": 73,
            "bestblockhash": tip_hash,
        });
        let (template, template_server) = spawn_scripted_rpc_server(vec![response.clone()]);
        let (validator, validator_server) = spawn_scripted_rpc_server(vec![response]);
        let provider = test_zcash_provider(template, validator);

        let tip = provider
            .consistent_chain_tip()
            .expect("matching atomic parent tips are accepted");
        assert_eq!(tip.height, 73);
        assert_eq!(display_hash(tip.block_hash_le), tip_hash);

        for server in [template_server, validator_server] {
            let requests = server.join().expect("test RPC server exits");
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["method"], "getblockchaininfo");
            assert_eq!(requests[0]["params"], json!([]));
        }
    }

    #[test]
    fn parent_tip_snapshot_rejects_a_split_pinned_node_set() {
        let (template, template_server) = spawn_scripted_rpc_server(vec![json!({
            "blocks": 73,
            "bestblockhash": "53".repeat(32),
        })]);
        let (validator, validator_server) = spawn_scripted_rpc_server(vec![json!({
            "blocks": 73,
            "bestblockhash": "54".repeat(32),
        })]);
        let provider = test_zcash_provider(template, validator);

        assert!(matches!(
            provider.consistent_chain_tip(),
            Err(MinerError::ParentTipMismatch { .. })
        ));
        template_server.join().expect("template server exits");
        validator_server.join().expect("validator server exits");
    }

    #[test]
    fn noncanonical_wcash_pending_winner_is_not_replayed() {
        let snapshot = wcash_reconciliation_fixture();
        let canonical_hash = display_hash([0x71; 32]);
        let tip = json!({"blocks": 1, "bestblockhash": canonical_hash});
        let (endpoint, server) = spawn_scripted_rpc_server(vec![tip, json!(canonical_hash)]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");

        assert_eq!(
            reconcile_wcash_pool_winner(&client, &snapshot)
                .expect("stable losing proof is retained"),
            None
        );

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(
            requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            ["getblockchaininfo", "getblockhash"]
        );
        assert_eq!(requests[1]["params"], json!([1]));
    }

    #[test]
    fn malformed_wcash_preflight_hash_fails_closed_without_submission() {
        let snapshot = wcash_reconciliation_fixture();
        let tip_hash = display_hash([0x71; 32]);
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            json!({"blocks": 1, "bestblockhash": tip_hash}),
            json!("malformed"),
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");

        let error = reconcile_wcash_pool_winner(&client, &snapshot)
            .expect_err("malformed canonical hash must block a replay");
        assert!(error.submission_blocked());

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(
            requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            ["getblockchaininfo", "getblockhash"]
        );
    }

    #[test]
    fn canonical_wcash_pending_winner_confirms_without_duplicate_submission() {
        let snapshot = wcash_reconciliation_fixture();
        let expected_hash = display_hash(*snapshot.winner().block_hash_le.as_bytes());
        let canonical_bytes = hex::encode(snapshot.block_bytes());
        let tip = json!({"blocks": 1, "bestblockhash": expected_hash});
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            tip.clone(),
            json!(expected_hash),
            json!(canonical_bytes),
            tip,
            json!({"state": "best_chain", "confirmations": 1}),
            json!(true),
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");

        assert!(matches!(
            reconcile_wcash_pool_winner(&client, &snapshot),
            Ok(Some(PoolBackendWinnerTransition::Observed {
                confirmations: 1,
                ..
            }))
        ));

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(
            requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            [
                "getblockchaininfo",
                "getblockhash",
                "getblock",
                "getblockchaininfo",
                "getauxblockstatus",
                "submitauxblock",
            ]
        );
    }

    #[test]
    fn canonical_wcash_pending_winner_confirms_when_candidate_status_is_unknown() {
        let snapshot = wcash_reconciliation_fixture();
        let expected_hash = display_hash(*snapshot.winner().block_hash_le.as_bytes());
        let canonical_bytes = hex::encode(snapshot.block_bytes());
        let tip = json!({"blocks": 1, "bestblockhash": expected_hash});
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            tip.clone(),
            json!(expected_hash),
            json!(canonical_bytes),
            tip,
            json!({"state": "unknown"}),
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");

        assert!(matches!(
            reconcile_wcash_pool_winner(&client, &snapshot),
            Ok(Some(PoolBackendWinnerTransition::Observed {
                confirmations: 1,
                ..
            }))
        ));

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(
            requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            [
                "getblockchaininfo",
                "getblockhash",
                "getblock",
                "getblockchaininfo",
                "getauxblockstatus",
            ]
        );
    }

    #[test]
    fn conflicting_canonical_wcash_witness_is_quarantined_without_submission() {
        let snapshot = wcash_reconciliation_fixture();
        let expected_hash = display_hash(*snapshot.winner().block_hash_le.as_bytes());
        let mut conflicting: Block = snapshot
            .block_bytes()
            .zcash_deserialize_into()
            .expect("fixture Wcash block parses");
        Arc::make_mut(&mut conflicting.header).solution =
            Solution::for_wcash([1, 2, 3]).expect("test witness serializes");
        assert_eq!(
            conflicting.hash().0,
            *snapshot.winner().block_hash_le.as_bytes()
        );
        let conflicting_bytes = hex::encode(
            conflicting
                .zcash_serialize_to_vec()
                .expect("conflicting Wcash block serializes"),
        );
        let tip = json!({"blocks": 1, "bestblockhash": expected_hash});
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            tip.clone(),
            json!(expected_hash),
            json!(conflicting_bytes),
            tip,
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");

        assert!(matches!(
            reconcile_wcash_pool_winner(&client, &snapshot),
            Ok(Some(PoolBackendWinnerTransition::Quarantined { .. }))
        ));

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(
            requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            [
                "getblockchaininfo",
                "getblockhash",
                "getblock",
                "getblockchaininfo",
            ]
        );
    }

    #[test]
    fn retained_wcash_submission_classifies_authoritative_rejection_without_echoing_reason() {
        assert!(classify_wcash_submission(Ok(serde_json::Value::Null)).is_ok());
        let error =
            classify_wcash_submission(Ok(json!("operator-controlled rejection diagnostic")))
                .expect_err("an explicit Wcash rejection is terminal");
        assert!(matches!(error, MinerError::InvalidParentTemplate(_)));
        assert!(!error.to_string().contains("operator-controlled"));
        assert!(matches!(
            classify_wcash_submission(Ok(json!("duplicate-inconclusive"))),
            Err(MinerError::WinnerSubmissionDeferred { chain: "Wcash" })
        ));
        assert!(matches!(
            classify_wcash_submission(Ok(json!(true))),
            Err(MinerError::RpcProtocol(_))
        ));

        let absent = PoolWinnerObservation::Absent {
            tip: pool_tip(10, 0x31),
        };
        assert!(matches!(
            require_wcash_submission_progress(&absent, Some(Ok(()))),
            Err(MinerError::WinnerSubmissionDeferred { chain: "Wcash" })
        ));
        let rejection = classify_wcash_submission(Ok(json!("rejected")));
        assert!(matches!(
            require_wcash_submission_progress(&absent, Some(rejection)),
            Err(MinerError::InvalidParentTemplate(_))
        ));
        let present = PoolWinnerObservation::Present {
            tip: pool_tip(10, 0x31),
            confirmations: 1,
        };
        assert!(require_wcash_submission_progress(
            &present,
            Some(classify_wcash_submission(Ok(json!("duplicate"))))
        )
        .is_ok());
    }

    #[test]
    fn retained_parent_side_chain_is_healthy_without_canonical_credit() {
        let block = mainnet_block_one();
        let bytes = block.zcash_serialize_to_vec().expect("fixture serializes");
        let hash = display_hash(block.hash().0);
        let absent_header = json!({"hash":hash,"height":1,"confirmations":0});
        let side_chain = json!({"state":"side_chain","hash":hash,"height":1});
        // Both first submission and idempotent retry require independently
        // verified committed status, never just null/duplicate acknowledgments.
        for (submission, header) in [
            (serde_json::Value::Null, Ok(absent_header.clone())),
            (json!("duplicate"), Ok(absent_header.clone())),
            (
                json!("duplicate"),
                Err(json!({"code":-5,"message":"block not in best chain"})),
            ),
        ] {
            let responses = vec![Ok(submission), header, Ok(side_chain.clone())];
            let (template, a) = spawn_scripted_rpc_reply_server(responses.clone(), |_, _| {});
            let (validator, b) = spawn_scripted_rpc_reply_server(responses, |_, _| {});
            let provider = test_zcash_provider(template, validator);
            let report = provider.replay_parent_bytes(&bytes, 1, &hash).unwrap();
            assert!(!report.is_confirmed());
            assert!(report.is_known_side_chain());
            assert!(require_parent_submission_progress(&report).is_ok());
            for requests in [a.join().unwrap(), b.join().unwrap()] {
                assert_eq!(
                    requests
                        .iter()
                        .map(|request| request["method"].as_str().unwrap())
                        .collect::<Vec<_>>(),
                    ["submitblock", "getblockheader", "getblockstatus"]
                );
                assert_eq!(requests[2]["params"], json!([hash]));
            }
        }
        let winner = pool_winner_fixture(MergedChain::Zcash);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Pending,
                &winner,
                PoolWinnerObservation::Absent {
                    tip: pool_tip(winner.height, 0x61)
                },
            )
            .unwrap(),
            None,
            "a known competing proof stays pending, with no orphan or reward event",
        );
        // A healthy side-chain node cannot hide an unknown or malformed peer.
        for other in [
            json!({"state":"unknown"}),
            json!({"state":"side_chain","hash":"cd".repeat(32),"height":1}),
        ] {
            let (template, a) = spawn_scripted_rpc_server(vec![
                serde_json::Value::Null,
                absent_header.clone(),
                side_chain.clone(),
            ]);
            let (validator, b) = spawn_scripted_rpc_server(vec![
                serde_json::Value::Null,
                absent_header.clone(),
                other.clone(),
            ]);
            let provider = test_zcash_provider(template, validator);
            let report = provider.replay_parent_bytes(&bytes, 1, &hash).unwrap();
            assert!(!report.is_known_side_chain());
            assert!(require_parent_submission_progress(&report).is_err());
            a.join().unwrap();
            b.join().unwrap();
        }
    }

    fn parent_reconciliation_fixture(block: &Block) -> PoolBackendWinnerSnapshot {
        parent_reconciliation_fixture_with_lifecycle(block, JournalWinnerLifecycle::Pending)
    }

    fn parent_reconciliation_fixture_with_lifecycle(
        block: &Block,
        lifecycle: JournalWinnerLifecycle,
    ) -> PoolBackendWinnerSnapshot {
        PoolBackendWinnerSnapshot::from_test_state(
            crate::pool_backend_journal::JournalWinnerState {
                share_id: Hex32::new([0x51; 32]),
                job_id: Hex32::new([0x52; 32]),
                winner: WinnerDescriptor {
                    block_hash_le: Hex32::new(block.hash().0),
                    height: 1,
                    ..pool_winner_fixture(MergedChain::Zcash)
                },
                parent_hash_le: Hex32::new(block.hash().0),
                block_bytes: block.zcash_serialize_to_vec().unwrap(),
                lifecycle,
                revision_event_seq: 1,
            },
        )
    }

    struct PoolRpcFixture {
        genesis: String,
        genesis_status: serde_json::Value,
        tip: serde_json::Value,
        after_submit_tip: Option<serde_json::Value>,
        tips: std::collections::VecDeque<serde_json::Value>,
        canonical: serde_json::Value,
        canonical_replies: std::collections::VecDeque<serde_json::Value>,
        header: serde_json::Value,
        headers: std::collections::VecDeque<serde_json::Value>,
        parent_status: Option<serde_json::Value>,
        submissions: std::collections::VecDeque<Result<serde_json::Value, serde_json::Value>>,
    }

    impl PoolRpcFixture {
        fn new(tip: serde_json::Value, hash: &str, confirmations: u32) -> Self {
            let genesis = Network::new_regtest(Default::default())
                .genesis_hash()
                .to_string();
            Self {
                genesis_status: json!({"state":"best_chain","hash":genesis,"height":0,"confirmations":1}),
                genesis,
                tip,
                after_submit_tip: None,
                tips: Default::default(),
                canonical: json!(hash),
                canonical_replies: Default::default(),
                header: json!({"hash":hash,"height":1,"confirmations":confirmations}),
                headers: Default::default(),
                parent_status: None,
                submissions: Default::default(),
            }
        }
    }

    struct PoolRpcServer {
        stop: Arc<AtomicBool>,
        worker: Option<thread::JoinHandle<Vec<serde_json::Value>>>,
    }

    impl PoolRpcServer {
        fn finish(mut self) -> Vec<serde_json::Value> {
            self.stop.store(true, Ordering::Release);
            self.worker
                .take()
                .unwrap()
                .join()
                .expect("pool RPC fixture exits")
        }
    }

    impl Drop for PoolRpcServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
        }
    }

    fn spawn_pool_rpc(fixture: PoolRpcFixture) -> (RpcEndpoint, PoolRpcServer) {
        spawn_pool_rpc_with_hook(fixture, |_| {})
    }

    /// Method-aware fake node: identity, delivery fences and accounting reads
    /// are all recorded. A response barrier can hold any endpoint independently.
    fn spawn_pool_rpc_with_hook<F>(
        mut fixture: PoolRpcFixture,
        mut request_hook: F,
    ) -> (RpcEndpoint, PoolRpcServer)
    where
        F: FnMut(&serde_json::Value) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = RpcEndpoint::new(
            format!("http://{}/", listener.local_addr().unwrap()),
            None,
            None,
        )
        .unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = Arc::clone(&stop);
        let worker = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(10);
            let mut requests = Vec::new();
            while !worker_stop.load(Ordering::Acquire) {
                assert!(Instant::now() < deadline, "pool RPC fixture is bounded");
                let mut stream = match listener.accept() {
                    Ok((stream, _)) => stream,
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                        continue;
                    }
                    Err(error) => panic!("pool RPC accept failed: {error}"),
                };
                let request = read_test_rpc_request(&mut stream);
                request_hook(&request);
                let response = match request["method"].as_str().unwrap() {
                    "getblockhash" if request["params"] == json!([0]) => Ok(json!(fixture.genesis)),
                    "getblockhash" => {
                        assert_eq!(request["params"], json!([1]));
                        Ok(fixture
                            .canonical_replies
                            .pop_front()
                            .unwrap_or_else(|| fixture.canonical.clone()))
                    }
                    "getblockstatus" if request["params"] == json!([fixture.genesis]) => {
                        Ok(fixture.genesis_status.clone())
                    }
                    "getblockstatus" => Ok(fixture
                        .parent_status
                        .clone()
                        .unwrap_or_else(|| json!({"state":"unknown"}))),
                    "getblockchaininfo" => Ok(fixture
                        .tips
                        .pop_front()
                        .unwrap_or_else(|| fixture.tip.clone())),
                    "getblockcount" => Ok(fixture.tip["blocks"].clone()),
                    "getbestblockhash" => Ok(fixture.tip["bestblockhash"].clone()),
                    "getblockheader" => Ok(fixture
                        .headers
                        .pop_front()
                        .unwrap_or_else(|| fixture.header.clone())),
                    "submitblock" => {
                        if let Some(tip) = fixture.after_submit_tip.as_ref() {
                            fixture.tip = tip.clone();
                        }
                        fixture
                            .submissions
                            .pop_front()
                            .unwrap_or(Ok(serde_json::Value::Null))
                    }
                    method => panic!("unexpected pool RPC method {method}"),
                };
                let response = serde_json::to_vec(&match response {
                    Ok(result) => json!({"jsonrpc":"2.0","id":request["id"],"result":result}),
                    Err(error) => json!({"jsonrpc":"2.0","id":request["id"],"error":error}),
                })
                .unwrap();
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).unwrap();
                stream.write_all(&response).unwrap();
                requests.push(request);
            }
            requests
        });
        (
            endpoint,
            PoolRpcServer {
                stop,
                worker: Some(worker),
            },
        )
    }

    fn pool_rpc_submissions(requests: &[serde_json::Value]) -> Vec<&serde_json::Value> {
        requests
            .iter()
            .filter(|request| request["method"] == "submitblock")
            .collect()
    }

    pub(crate) fn test_pool_supervisor(
        directory: &Path,
        wcash_node: RpcEndpoint,
        template: RpcEndpoint,
        validator: RpcEndpoint,
        relays: Vec<RpcEndpoint>,
        observers: Vec<RpcEndpoint>,
    ) -> NativeMiningSupervisor {
        let zcash = NativeZcashConfig::new(
            template,
            vec![validator],
            NativeZcashNetwork::Regtest,
            Network::new_regtest(Default::default())
                .genesis_hash()
                .to_string(),
            "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV".parse().unwrap(),
        )
        .unwrap()
        .with_broadcast_nodes(relays)
        .unwrap()
        .with_observer_nodes(observers)
        .unwrap();
        let (_, payout) = transparent_wcash_candidate([0x71; 20], 625_000_000);
        NativeMiningSupervisor::open(
            CoordinatorConfig {
                wcash_node,
                expected_wcash_genesis_hash: Network::new_wcash_regtest()
                    .genesis_hash()
                    .to_string(),
                zcash,
                wcash_payout_address: payout.encode(),
                wcash_payout_incoming_viewing_key: None,
                auxiliary_nonce: 0,
            },
            directory.join("native-share-journal.jsonl"),
        )
        .unwrap()
    }

    #[test]
    fn detached_zec_rpc_probes_continue_while_wec_is_held_and_ignore_closed_generations() {
        use crate::pool_backend_supervision::{
            NativePoolCurrentnessProbe, NativePoolCurrentnessWorkers,
        };
        let directory = tempdir().unwrap();
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let tip = json!({"blocks": 1, "bestblockhash": hash});
        let samples = Arc::new(AtomicUsize::new(0));
        let counted_samples = Arc::clone(&samples);
        let mut template_fixture = PoolRpcFixture::new(tip.clone(), &hash, 1);
        template_fixture.tips = [
            tip.clone(),
            json!({"blocks": 2, "bestblockhash": "77".repeat(32)}),
        ]
        .into();
        let (template, template_server) =
            spawn_pool_rpc_with_hook(template_fixture, move |request| {
                if request["method"] == "getblockchaininfo" {
                    counted_samples.fetch_add(1, Ordering::AcqRel);
                }
            });
        let (validator, validator_server) =
            spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, 1));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut release_rx = Some(release_rx);
        let mut child_fixture = PoolRpcFixture::new(tip, &hash, 1);
        child_fixture.genesis = Network::new_wcash_regtest().genesis_hash().to_string();
        let (child, child_server) = spawn_pool_rpc_with_hook(child_fixture, move |request| {
            if request["method"] == "getblockcount" {
                if let Some(release_rx) = release_rx.take() {
                    entered_tx.send(()).unwrap();
                    release_rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("release held WEC tip RPC");
                }
            }
        });
        let supervisor =
            test_pool_supervisor(directory.path(), child, template, validator, vec![], vec![]);
        let expected = crate::native::NativeChainTip {
            block_hash_le: block.hash().0,
            height: 1,
        };
        let probe = NativePoolCurrentnessProbe::new(
            supervisor.wcash_node.clone(),
            supervisor.zcash.clone(),
            expected,
            expected,
            Instant::now(),
        );
        let mut workers = NativePoolCurrentnessWorkers::spawn().unwrap();
        workers.tick(Some(&probe)).unwrap();
        let entered = entered_rx.recv_timeout(Duration::from_secs(2));
        if entered.is_err() {
            let _ = release_tx.send(());
            workers.request_shutdown().unwrap();
            panic!("WEC probe did not enter barrier");
        }
        let deadline = Instant::now() + Duration::from_secs(2);
        while (samples.load(Ordering::Acquire) < 2 || probe.is_zcash_current())
            && Instant::now() < deadline
        {
            workers.tick(Some(&probe)).unwrap();
            thread::sleep(Duration::from_millis(5));
        }
        let independent_samples = samples.load(Ordering::Acquire);
        let zec_parent_change_published = !probe.is_zcash_current();
        // Frequent controller ticks must not create additional stable-generation
        // RPCs before the 250ms completion-paced interval has elapsed.
        for _ in 0..30 {
            workers.tick(Some(&probe)).unwrap();
            thread::yield_now();
        }
        let paced_samples = samples.load(Ordering::Acquire);
        probe.close();
        let replacement = NativePoolCurrentnessProbe::new(
            supervisor.wcash_node.clone(),
            supervisor.zcash.clone(),
            expected,
            expected,
            Instant::now(),
        );
        workers.generation_changed();
        release_tx.send(()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(1);
        while Instant::now() < deadline {
            workers.tick(Some(&replacement)).unwrap();
            if !workers.wcash_is_busy_for_test() {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        workers.request_shutdown().unwrap();
        assert!(
            independent_samples >= 2,
            "ZEC RPC sampling advanced while WEC RPC was held"
        );
        assert!(
            zec_parent_change_published,
            "a new ZEC mismatch publishes before the held WEC response"
        );
        assert_eq!(
            paced_samples, independent_samples,
            "controller ticks do not amplify stable probe rate"
        );
        assert!(
            !probe.is_healthy(),
            "late WEC response cannot reopen the closed old generation"
        );
        assert!(!probe.is_zcash_current());
        assert!(
            replacement.is_zcash_current(),
            "old generation writes cannot change replacement state"
        );
        assert!(replacement.is_healthy());
        template_server.finish();
        validator_server.finish();
        child_server.finish();
    }

    #[test]
    fn retained_parent_winner_delivers_while_same_height_catchup_holds_preparation() {
        // These local RPC observations exercise supervisor thread isolation,
        // not consensus verification or fork-choice selection.
        let directory = tempdir().unwrap();
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        let competing_tip = json!({"blocks":1,"bestblockhash":"73".repeat(32)});
        let snapshot = parent_reconciliation_fixture(&block);
        let expected_bytes = hex::encode(snapshot.block_bytes());
        let (delivery_tx, delivery_rx) = std::sync::mpsc::channel();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();

        let (template, template_server) = spawn_pool_rpc_with_hook(
            PoolRpcFixture::new(own_tip.clone(), &hash, 1),
            move |request| {
                if request["method"] == "submitblock" {
                    delivery_tx.send(request["params"].clone()).unwrap();
                }
            },
        );
        let mut validator_fixture = PoolRpcFixture::new(competing_tip, &hash, 0);
        validator_fixture.parent_status =
            Some(json!({"state":"side_chain","hash":hash,"height":1}));
        let held_hash = hash.clone();
        let mut release_rx = Some(release_rx);
        let (validator, validator_server) =
            spawn_pool_rpc_with_hook(validator_fixture, move |request| {
                if request["method"] == "getblockstatus" && request["params"] == json!([held_hash])
                {
                    if let Some(release_rx) = release_rx.take() {
                        entered_tx.send(()).unwrap();
                        release_rx
                            .recv_timeout(Duration::from_secs(5))
                            .expect("test releases same-height catch-up RPC");
                    }
                }
            });
        let (observer, observer_server) =
            spawn_pool_rpc(PoolRpcFixture::new(own_tip.clone(), &hash, 1));
        let mut child_fixture = PoolRpcFixture::new(own_tip, &hash, 1);
        child_fixture.genesis = Network::new_wcash_regtest().genesis_hash().to_string();
        let (child, child_server) = spawn_pool_rpc(child_fixture);
        let supervisor = Arc::new(test_pool_supervisor(
            directory.path(),
            child,
            template,
            validator,
            vec![],
            vec![observer],
        ));
        let preparing = Arc::clone(&supervisor);
        let catchup_worker = thread::spawn(move || {
            let mut timing = NativePreparationTiming::new();
            let result = preparing.prepare_generation_timed(&mut timing);
            (result, timing)
        });
        let entered = entered_rx.recv_timeout(Duration::from_secs(2));
        if entered.is_err() {
            let _ = release_tx.send(());
            let _ = catchup_worker.join();
            panic!("same-height catch-up must enter its held status RPC");
        }
        assert!(
            supervisor.generation_preparation.try_lock().is_err(),
            "the actual generation-preparation lock remains held"
        );
        let submitting = Arc::clone(&supervisor);
        let winner_worker = thread::spawn(move || {
            let result = submitting.reconcile_pool_backend_winner(&snapshot);
            (result, snapshot)
        });
        let received = delivery_rx.recv_timeout(Duration::from_secs(2));
        // Release every held request before checking the delivery assertion.
        release_tx.send(()).unwrap();
        let (catchup_result, timing) = catchup_worker.join().unwrap();
        let (winner_result, snapshot) = winner_worker.join().unwrap();
        assert_eq!(
            received.expect("healthy template receives before catch-up is released"),
            json!([expected_bytes])
        );
        assert!(matches!(
            catchup_result,
            Err(MinerError::ParentTipMismatch { .. })
        ));
        let ((), preparation_reports) = crate::diagnostics::capture_preparation_timings(|| {
            let error = match &catchup_result {
                Err(error) => error,
                Ok(_) => panic!("held catch-up must end with the competing-tip error"),
            };
            timing.finish_error(error);
        });
        assert_eq!(preparation_reports.len(), 1);
        assert_eq!(
            preparation_reports[0]["preparation"]["finished_phase"],
            "observer_catchup"
        );
        assert_eq!(
            preparation_reports[0]["preparation"]["error_class"],
            "parent_tip_mismatch"
        );
        assert!(matches!(
            winner_result.unwrap_err().miner_error(),
            MinerError::ParentTipMismatch { .. }
        ));
        assert_eq!(snapshot.lifecycle(), &JournalWinnerLifecycle::Pending);
        assert_eq!(hex::encode(snapshot.block_bytes()), expected_bytes);
        let template_requests = template_server.finish();
        let submissions = pool_rpc_submissions(&template_requests);
        assert_eq!(submissions.len(), 1);
        assert_eq!(submissions[0]["params"], json!([expected_bytes]));
        for server in [validator_server, observer_server, child_server] {
            assert!(pool_rpc_submissions(&server.finish()).is_empty());
        }
    }

    #[test]
    fn retained_parent_winner_delivers_while_wcash_candidate_proof_response_is_blocked() {
        retained_parent_winner_delivers_while_wcash_candidate_response_is_held(-32_001);
    }

    #[test]
    fn retained_parent_winner_delivers_while_wcash_candidate_capacity_is_exhausted() {
        retained_parent_winner_delivers_while_wcash_candidate_response_is_held(-32_002);
    }

    fn retained_parent_winner_delivers_while_wcash_candidate_response_is_held(error_code: i64) {
        // A held loopback response models an unfinished Wcash candidate proof
        // or a capacity response while the independent winner is submitted.
        // This exercises the actual supervisor's transport/lock isolation, not
        // proof generation, consensus acceptance, or independent public receipt.
        let directory = tempdir().unwrap();
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture(&block);
        let expected_bytes = hex::encode(snapshot.block_bytes());
        let (delivery_tx, delivery_rx) = std::sync::mpsc::channel();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (template, template_server) = spawn_pool_rpc_with_hook(
            PoolRpcFixture::new(own_tip.clone(), &hash, 1),
            move |request| {
                if request["method"] == "submitblock" {
                    delivery_tx.send(request["params"].clone()).unwrap();
                }
            },
        );
        let (validator, validator_server) = spawn_pool_rpc(PoolRpcFixture::new(own_tip, &hash, 1));
        let (child, child_server) = spawn_scripted_rpc_reply_server(
            vec![
                Ok(json!(Network::new_wcash_regtest()
                    .genesis_hash()
                    .to_string())),
                Err(json!({"code":error_code,"message":"bounded fixture preparation stop"})),
            ],
            move |index, request| {
                if index == 1 {
                    assert_eq!(request["method"], "createauxblock");
                    entered_tx.send(request["params"].clone()).unwrap();
                    release_rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("test releases the held Wcash proof response");
                }
            },
        );
        let supervisor = Arc::new(test_pool_supervisor(
            directory.path(),
            child,
            template,
            validator,
            vec![],
            vec![],
        ));
        let expected_recipient = supervisor.config.wcash_payout_address.clone();
        let preparing = Arc::clone(&supervisor);
        let preparation_worker = thread::spawn(move || preparing.prepare_generation());
        let entered = entered_rx.recv_timeout(Duration::from_secs(2));
        if entered.is_err() {
            let _ = release_tx.send(());
            let _ = preparation_worker.join();
            let _ = child_server.join();
            let _ = template_server.finish();
            let _ = validator_server.finish();
            panic!("preparation must reach its held Wcash candidate RPC");
        }
        let preparation_lock_held = supervisor.generation_preparation.try_lock().is_err();
        let submitting = Arc::clone(&supervisor);
        let winner_worker = thread::spawn(move || {
            let result = submitting.reconcile_pool_backend_winner(&snapshot);
            (result, snapshot)
        });
        let delivered_before_release = delivery_rx.recv_timeout(Duration::from_secs(2));
        // Release every held request before assertions and thread cleanup.
        let _ = release_tx.send(());
        let preparation_result = preparation_worker.join().unwrap();
        let (winner_result, snapshot) = winner_worker.join().unwrap();
        let child_requests = child_server.join().unwrap();
        let template_requests = template_server.finish();
        let validator_requests = validator_server.finish();
        assert!(preparation_lock_held);
        assert_eq!(entered.unwrap(), json!([expected_recipient]));
        assert_eq!(
            delivered_before_release
                .expect("retained ZEC bytes arrive before the Wcash proof response is released"),
            json!([expected_bytes])
        );
        assert!(matches!(
            preparation_result,
            Err(MinerError::RpcError {
                code: Some(actual),
                ..
            }) if actual == error_code
        ));
        assert!(winner_result.is_ok());
        assert_eq!(hex::encode(snapshot.block_bytes()), expected_bytes);
        assert_eq!(
            child_requests
                .iter()
                .map(|request| request["method"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["getblockhash", "createauxblock"]
        );
        for requests in [&template_requests, &validator_requests] {
            let submissions = pool_rpc_submissions(requests);
            assert_eq!(submissions.len(), 1);
            assert_eq!(submissions[0]["params"], json!([expected_bytes]));
        }
    }

    #[test]
    fn outer_parent_delivery_reaches_healthy_recipient_before_any_stalled_role_is_released() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let previous =
            json!({"blocks":0,"bestblockhash":display_hash(block.header.previous_block_hash.0)});
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        // Template, validator, relay and read-only observer each get a turn as
        // the held endpoint. The held endpoint then proves wrong-network, so
        // status/accounting must still fail closed after other nodes received bytes.
        for held_role in 0..4 {
            let directory = tempdir().unwrap();
            let snapshot = parent_reconciliation_fixture(&block);
            let expected_bytes = hex::encode(snapshot.block_bytes());
            let delivered = Arc::new(AtomicBool::new(false));
            let (delivery_tx, delivery_rx) = std::sync::mpsc::channel();
            let (entered_tx, entered_rx) = std::sync::mpsc::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel();
            let mut release_rx = Some(release_rx);
            let mut endpoints = Vec::new();
            let mut servers = Vec::new();
            for role in 0..4 {
                let mut fixture = PoolRpcFixture::new(
                    if role == 3 {
                        own_tip.clone()
                    } else {
                        previous.clone()
                    },
                    &hash,
                    1,
                );
                fixture.after_submit_tip = Some(own_tip.clone());
                if role == held_role {
                    fixture.genesis = "00".repeat(32);
                }
                let release = if role == held_role {
                    release_rx.take()
                } else {
                    None
                };
                let delivered = Arc::clone(&delivered);
                let delivery_tx = delivery_tx.clone();
                let entered_tx = entered_tx.clone();
                let mut release = release;
                let (endpoint, server) = spawn_pool_rpc_with_hook(fixture, move |request| {
                    if role == 3 {
                        assert!(
                            delivered.load(Ordering::Acquire),
                            "observer must not gate initial dispatch"
                        );
                        assert_ne!(
                            request["method"], "submitblock",
                            "observer is never writable"
                        );
                    }
                    if let Some(release) = release.take() {
                        assert_eq!(request["method"], "getblockhash");
                        entered_tx.send(()).unwrap();
                        release
                            .recv_timeout(Duration::from_secs(5))
                            .expect("test releases held RPC");
                    }
                    if request["method"] == "submitblock" {
                        delivered.store(true, Ordering::Release);
                        delivery_tx.send(request["params"].clone()).unwrap();
                    }
                });
                endpoints.push(endpoint);
                servers.push(server);
            }
            let supervisor = test_pool_supervisor(
                directory.path(),
                RpcEndpoint::new("http://127.0.0.1:1/", None, None).unwrap(),
                endpoints.remove(0),
                endpoints.remove(0),
                vec![endpoints.remove(0)],
                vec![endpoints.remove(0)],
            );
            let worker = thread::spawn(move || {
                let result = supervisor.reconcile_pool_backend_winner(&snapshot);
                (result, snapshot)
            });
            entered_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("held role entered its RPC");
            let received = delivery_rx.recv_timeout(Duration::from_secs(2));
            // Always release before assertion so a failed test cannot strand a worker.
            release_tx.send(()).unwrap();
            assert_eq!(
                received.expect("healthy node receives before held RPC is released"),
                json!([expected_bytes])
            );
            let (result, snapshot) = worker.join().unwrap();
            assert!(matches!(
                result.unwrap_err().miner_error(),
                MinerError::NetworkIdentityMismatch { .. }
            ));
            assert_eq!(snapshot.lifecycle(), &JournalWinnerLifecycle::Pending);
            assert_eq!(hex::encode(snapshot.block_bytes()), expected_bytes);
            for (role, server) in servers.into_iter().enumerate() {
                let requests = server.finish();
                let submissions = pool_rpc_submissions(&requests);
                if role == held_role || role == 3 {
                    assert!(
                        submissions.is_empty(),
                        "wrong-network recipient and observer must not receive bytes"
                    );
                } else {
                    assert_eq!(submissions.len(), 1);
                    assert_eq!(submissions[0]["params"], json!([expected_bytes]));
                }
            }
        }
    }

    #[test]
    fn outer_parent_delivery_checks_status_capability_and_exact_predecessor_per_recipient() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let previous =
            json!({"blocks":0,"bestblockhash":display_hash(block.header.previous_block_hash.0)});
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        for invalid_capability in [false, true] {
            let directory = tempdir().unwrap();
            let snapshot = parent_reconciliation_fixture(&block);
            let mut healthy = PoolRpcFixture::new(previous.clone(), &hash, 1);
            healthy.after_submit_tip = Some(own_tip.clone());
            let (template, a) = spawn_pool_rpc(healthy);
            let mut unsuitable = PoolRpcFixture::new(
                json!({"blocks":0,"bestblockhash":"73".repeat(32)}),
                &hash,
                0,
            );
            if invalid_capability {
                unsuitable.genesis_status = json!({"state":"unknown"});
            }
            let (validator, b) = spawn_pool_rpc(unsuitable);
            let supervisor = test_pool_supervisor(
                directory.path(),
                RpcEndpoint::new("http://127.0.0.1:1/", None, None).unwrap(),
                template,
                validator,
                vec![],
                vec![],
            );
            assert!(
                supervisor.reconcile_pool_backend_winner(&snapshot).is_err(),
                "unsuitable status cannot authorize accounting"
            );
            let sent = a.finish();
            assert_eq!(
                pool_rpc_submissions(&sent)[0]["params"],
                json!([hex::encode(snapshot.block_bytes())])
            );
            assert!(
                pool_rpc_submissions(&b.finish()).is_empty(),
                "wrong predecessor or status API must not receive bytes"
            );
            assert_eq!(snapshot.lifecycle(), &JournalWinnerLifecycle::Pending);
        }
    }

    #[test]
    fn outer_wcash_submission_does_not_read_parent_nodes() {
        let directory = tempdir().unwrap();
        let snapshot = wcash_reconciliation_fixture();
        let tip = json!({"blocks":0,"bestblockhash":"73".repeat(32)});
        let (wcash, server) = spawn_scripted_rpc_server(vec![
            json!(Network::new_wcash_regtest().genesis_hash().to_string()),
            tip.clone(),
            serde_json::Value::Null,
            json!({"state":"unknown"}),
            tip,
        ]);
        let supervisor = test_pool_supervisor(
            directory.path(),
            wcash,
            RpcEndpoint::new("http://127.0.0.1:1/", None, None).unwrap(),
            RpcEndpoint::new("http://127.0.0.1:2/", None, None).unwrap(),
            vec![],
            vec![],
        );
        let error = supervisor
            .reconcile_pool_backend_winner(&snapshot)
            .unwrap_err();
        assert!(matches!(
            error.miner_error(),
            MinerError::WinnerSubmissionDeferred { chain: "Wcash" }
        ));
        let requests = server.join().unwrap();
        let sent = pool_rpc_submissions(&requests);
        assert_eq!(sent.len(), 1);
        assert_eq!(
            sent[0]["params"],
            json!([hex::encode(snapshot.block_bytes())])
        );
    }

    #[test]
    fn observed_parent_redelivery_cooldown_is_shared_bounded_and_restartable() {
        let provider = unused_zcash_provider();
        let now = Instant::now();
        for byte in 0..128u8 {
            assert!(provider.claim_observed_parent_redelivery([byte; 32], now));
        }
        assert!(!provider.claim_observed_parent_redelivery([128; 32], now));
        assert!(!provider
            .clone()
            .claim_observed_parent_redelivery([0; 32], now + Duration::from_secs(4)));
        assert!(provider.claim_observed_parent_redelivery([0; 32], now + Duration::from_secs(5)));
        assert!(unused_zcash_provider().claim_observed_parent_redelivery([0; 32], now));
    }

    #[test]
    fn zcash_recipient_timing_separates_submit_and_classification_after_results() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let snapshot = parent_reconciliation_fixture(&block);
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        let delayed_rpc = |request: &serde_json::Value| match request["method"].as_str() {
            Some("submitblock") => thread::sleep(Duration::from_millis(25)),
            Some("getblockheader") => thread::sleep(Duration::from_millis(25)),
            _ => {}
        };
        let (template, a) =
            spawn_pool_rpc_with_hook(PoolRpcFixture::new(own_tip.clone(), &hash, 1), delayed_rpc);
        let (validator, b) =
            spawn_pool_rpc_with_hook(PoolRpcFixture::new(own_tip, &hash, 1), delayed_rpc);
        let provider = test_zcash_provider(template, validator);
        let (result, rows) = crate::diagnostics::capture_zec_timings(|| {
            reconcile_zcash_pool_winner(&provider, &snapshot)
        });
        assert!(result.is_ok());
        let recipient_rows = rows
            .iter()
            .filter(|row| row["stage"] == "winner_recipient_result")
            .collect::<Vec<_>>();
        assert_eq!(recipient_rows.len(), 2);
        let mut roles = recipient_rows
            .iter()
            .map(|row| row["timing"]["recipient_role"].as_str().unwrap())
            .collect::<Vec<_>>();
        roles.sort_unstable();
        assert_eq!(roles, ["template", "validator"]);
        for row in recipient_rows {
            assert_eq!(row["winner"]["hash"], hash);
            assert_eq!(row["winner"]["height"], 1);
            assert_eq!(row["result"], "best_chain");
            assert_eq!(row["level"], "INFO");
            assert_eq!(row["timing"]["rpc_result"], "rpc_accepted");
            assert!(row["timing"]["submit_rpc_ms"].as_u64().unwrap() >= 20);
            assert!(row["timing"]["classification_ms"].as_u64().unwrap() >= 20);
            assert!(row["timing"]["reconciliation_to_submit_start_ms"].is_u64());
            assert!(
                row["timing"]["commit_to_submit_start_ms"].is_null(),
                "a restarted or uncaptured origin is not fabricated as zero"
            );
        }
        let aggregate = rows
            .iter()
            .find(|row| row["stage"] == "winner_submission_result")
            .unwrap();
        assert_eq!(aggregate["result"], "best_chain_admitted");
        assert!(aggregate["timing"]["fanout_elapsed_ms"].as_u64().unwrap() >= 45);
        for server in [a, b] {
            assert_eq!(pool_rpc_submissions(&server.finish()).len(), 1);
        }
    }

    #[test]
    fn observed_parent_readmits_exact_bytes_and_only_logs_after_the_result() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture_with_lifecycle(
            &block,
            JournalWinnerLifecycle::Observed {
                tip: pool_tip(1, 0),
                confirmations: 1,
            },
        );
        let mut fixture = PoolRpcFixture::new(own_tip.clone(), &hash, 1);
        fixture.submissions.push_back(Ok(json!("duplicate")));
        let (template, a) = spawn_pool_rpc(fixture);
        let mut fixture = PoolRpcFixture::new(own_tip, &hash, 1);
        fixture.submissions.push_back(Ok(json!("duplicate")));
        let (validator, b) = spawn_pool_rpc(fixture);
        let provider = test_zcash_provider(template, validator);
        let (_, events) = crate::diagnostics::capture(|| {
            for _ in 0..2 {
                assert!(matches!(
                    reconcile_zcash_pool_winner(&provider, &snapshot),
                    Ok(Some(PoolBackendWinnerTransition::Observed {
                        confirmations: 1,
                        ..
                    }))
                ));
            }
        });
        assert_eq!(
            events,
            vec![("winner_submission_result", "best_chain_admitted")]
        );
        for server in [a, b] {
            let requests = server.finish();
            let submissions = pool_rpc_submissions(&requests);
            assert_eq!(
                submissions.len(),
                1,
                "the second audit respects the cooldown"
            );
            assert_eq!(
                submissions[0]["params"],
                json!([hex::encode(snapshot.block_bytes())])
            );
            let first_submit = requests
                .iter()
                .position(|request| request["method"] == "submitblock")
                .unwrap();
            assert_eq!(requests[0]["method"], "getblockhash");
            assert!(requests[..first_submit]
                .iter()
                .any(|request| request["method"] == "getblockstatus"));
            assert!(requests[..first_submit]
                .iter()
                .any(|request| request["method"] == "getblockchaininfo"));
        }
    }

    #[test]
    fn observed_parent_ancestor_readmission_failure_does_not_block_accounting() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let tip = json!({"blocks":2,"bestblockhash":"73".repeat(32)});
        let snapshot = parent_reconciliation_fixture_with_lifecycle(
            &block,
            JournalWinnerLifecycle::Observed {
                tip: pool_tip(1, 0),
                confirmations: 1,
            },
        );
        for failed_submit in [
            Ok(json!("rejected")),
            Err(json!({"code":-28,"message":"temporarily unavailable"})),
        ] {
            let mut servers = Vec::new();
            let mut endpoints = Vec::new();
            for _ in 0..2 {
                let mut fixture = PoolRpcFixture::new(tip.clone(), &hash, 2);
                fixture.submissions.push_back(failed_submit.clone());
                fixture
                    .headers
                    .push_back(json!({"hash":hash,"height":1,"confirmations":0}));
                let (endpoint, server) = spawn_pool_rpc(fixture);
                endpoints.push(endpoint);
                servers.push(server);
            }
            let provider = test_zcash_provider(endpoints.remove(0), endpoints.remove(0));
            assert!(matches!(
                reconcile_zcash_pool_winner(&provider, &snapshot),
                Ok(Some(PoolBackendWinnerTransition::Observed {
                    confirmations: 2,
                    ..
                }))
            ));
            for server in servers {
                let requests = server.finish();
                assert_eq!(pool_rpc_submissions(&requests).len(), 1);
                assert_eq!(
                    requests
                        .iter()
                        .filter(|request| request["method"] == "getblockhash"
                            && request["params"] == json!([1]))
                        .count(),
                    1
                );
            }
        }
    }

    #[test]
    fn observed_parent_competing_or_deep_winner_is_status_only() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        for (height, canonical, confirmations) in [(0, false, 0), (1, false, 0), (100, true, 100)] {
            let tip = json!({"blocks":height,"bestblockhash":if height == 0 { display_hash(block.header.previous_block_hash.0) } else { "73".repeat(32) }});
            let (template, a) =
                spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, confirmations));
            let (validator, b) = spawn_pool_rpc(PoolRpcFixture::new(tip, &hash, confirmations));
            let snapshot = parent_reconciliation_fixture_with_lifecycle(
                &block,
                JournalWinnerLifecycle::Observed {
                    tip: pool_tip(1, 0),
                    confirmations: 1,
                },
            );
            let result =
                reconcile_zcash_pool_winner(&test_zcash_provider(template, validator), &snapshot)
                    .unwrap();
            assert!(if canonical {
                matches!(
                    result,
                    Some(PoolBackendWinnerTransition::Matured {
                        confirmations: 100,
                        ..
                    })
                )
            } else {
                matches!(result, Some(PoolBackendWinnerTransition::Orphaned { .. }))
            });
            for server in [a, b] {
                assert!(pool_rpc_submissions(&server.finish()).is_empty());
            }
        }
    }

    #[test]
    fn pending_parent_retries_identical_bytes_after_partial_delivery() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture(&block);
        let (template, a) = spawn_pool_rpc(PoolRpcFixture::new(own_tip.clone(), &hash, 1));
        let (validator, b) = spawn_pool_rpc(PoolRpcFixture::new(own_tip.clone(), &hash, 1));
        let mut relay = PoolRpcFixture::new(own_tip.clone(), &hash, 1);
        relay.submissions.extend([
            Err(json!({"code":-28,"message":"relay unavailable"})),
            Ok(serde_json::Value::Null),
        ]);
        let (relay, c) = spawn_pool_rpc(relay);
        let (observer, d) = spawn_pool_rpc(PoolRpcFixture::new(own_tip, &hash, 1));
        let provider = test_zcash_provider_with_delivery_nodes(
            template,
            validator,
            vec![relay],
            vec![observer],
        );
        assert!(reconcile_zcash_pool_winner(&provider, &snapshot)
            .unwrap_err()
            .submission_blocked());
        assert_eq!(snapshot.lifecycle(), &JournalWinnerLifecycle::Pending);
        assert!(matches!(
            reconcile_zcash_pool_winner(&provider, &snapshot),
            Ok(Some(PoolBackendWinnerTransition::Observed {
                confirmations: 1,
                ..
            }))
        ));
        for server in [a, b, c] {
            let requests = server.finish();
            let submissions = pool_rpc_submissions(&requests);
            assert_eq!(submissions.len(), 2);
            assert!(submissions
                .iter()
                .all(|request| request["params"] == json!([hex::encode(snapshot.block_bytes())])));
        }
        assert!(pool_rpc_submissions(&d.finish()).is_empty());
    }

    #[test]
    fn canonical_parent_without_gossip_admission_remains_pending_and_retries() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let own_tip = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture(&block);
        for failed in [
            Err(json!({"code":0,"message":"gossip channel unavailable"})),
            Ok(json!("duplicate-inconclusive")),
            Ok(json!("rejected")),
            Ok(json!({"unexpected":true})),
        ] {
            let mut a_fixture = PoolRpcFixture::new(own_tip.clone(), &hash, 1);
            a_fixture
                .submissions
                .extend([failed.clone(), Ok(json!("duplicate"))]);
            let (template, a) = spawn_pool_rpc(a_fixture);
            let mut b_fixture = PoolRpcFixture::new(own_tip.clone(), &hash, 1);
            b_fixture.submissions.extend([
                failed,
                Err(json!({"code":0,"message":"gossip channel unavailable"})),
            ]);
            let (validator, b) = spawn_pool_rpc(b_fixture);
            let provider = test_zcash_provider(template, validator);
            assert!(reconcile_zcash_pool_winner(&provider, &snapshot)
                .unwrap_err()
                .submission_blocked());
            assert_eq!(snapshot.lifecycle(), &JournalWinnerLifecycle::Pending);
            assert!(matches!(
                reconcile_zcash_pool_winner(&provider, &snapshot),
                Ok(Some(PoolBackendWinnerTransition::Observed {
                    confirmations: 1,
                    ..
                }))
            ));
            for server in [a, b] {
                let requests = server.finish();
                let submissions = pool_rpc_submissions(&requests);
                assert_eq!(submissions.len(), 2);
                assert!(submissions.iter().all(
                    |request| request["params"] == json!([hex::encode(snapshot.block_bytes())])
                ));
            }
        }
    }

    #[test]
    fn direct_parent_submission_distinguishes_canonical_status_from_gossip_admission() {
        let block = mainnet_block_one();
        let bytes = block.zcash_serialize_to_vec().unwrap();
        let hash = display_hash(block.hash().0);
        let header = json!({"hash":hash,"height":1,"confirmations":1});
        let unavailable = Err(json!({"code":0,"message":"gossip channel unavailable"}));
        let responses = vec![
            unavailable.clone(),
            Ok(header.clone()),
            unavailable.clone(),
            Ok(header.clone()),
        ];
        let (template, a) = spawn_scripted_rpc_reply_server(responses.clone(), |_, _| {});
        let (validator, b) = spawn_scripted_rpc_reply_server(responses, |_, _| {});
        let provider = test_zcash_provider(template, validator);
        let report = provider.replay_parent_bytes(&bytes, 1, &hash).unwrap();
        assert!(
            report.is_confirmed(),
            "canonical evidence remains available"
        );
        assert!(!report.delivery_admitted());
        assert!(matches!(
            provider.submit_parent_bytes(&bytes, 1, &hash),
            Err(MinerError::WinnerSubmissionDeferred { chain: "Zcash" })
        ));
        a.join().expect("template RPC fixture exits");
        b.join().expect("validator RPC fixture exits");
    }

    #[test]
    fn pending_parent_delivery_retries_when_own_winner_is_a_canonical_ancestor() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let tip = json!({"blocks":2,"bestblockhash":"73".repeat(32)});
        let snapshot = parent_reconciliation_fixture(&block);
        let (template, a) = spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, 2));
        let (validator, b) = spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, 2));
        let (relay, c) = spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, 2));
        let (observer, d) = spawn_pool_rpc(PoolRpcFixture::new(tip, &hash, 2));
        let provider = test_zcash_provider_with_delivery_nodes(
            template,
            validator,
            vec![relay],
            vec![observer],
        );
        assert!(matches!(
            reconcile_zcash_pool_winner(&provider, &snapshot),
            Ok(Some(PoolBackendWinnerTransition::Observed {
                confirmations: 2,
                ..
            }))
        ));
        for server in [a, b, c] {
            let requests = server.finish();
            let submissions = pool_rpc_submissions(&requests);
            assert_eq!(submissions.len(), 1);
            assert_eq!(
                submissions[0]["params"],
                json!([hex::encode(snapshot.block_bytes())])
            );
        }
        assert!(pool_rpc_submissions(&d.finish()).is_empty());
    }

    #[test]
    fn locally_accepted_parent_stays_pending_until_relay_confirmation() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let tip = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture(&block);
        for reply in [
            Ok(serde_json::Value::Null),
            Ok(json!({"unexpected":true})),
            Err(json!({"code":-28,"message":"relay unavailable"})),
        ] {
            let (template, a) = spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, 1));
            let (validator, b) = spawn_pool_rpc(PoolRpcFixture::new(tip.clone(), &hash, 1));
            let mut relay = PoolRpcFixture::new(tip.clone(), &hash, 0);
            relay.submissions.push_back(reply);
            let (relay, c) = spawn_pool_rpc(relay);
            let provider =
                test_zcash_provider_with_delivery_nodes(template, validator, vec![relay], vec![]);
            assert!(reconcile_zcash_pool_winner(&provider, &snapshot)
                .unwrap_err()
                .submission_blocked());
            assert_eq!(snapshot.lifecycle(), &JournalWinnerLifecycle::Pending);
            for server in [a, b, c] {
                assert_eq!(pool_rpc_submissions(&server.finish()).len(), 1);
            }
        }
    }

    #[test]
    fn parent_ancestry_races_and_malformed_hashes_defer_without_submission() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let tip = json!({"blocks":2,"bestblockhash":"73".repeat(32)});
        let snapshot = parent_reconciliation_fixture(&block);
        for (canonical, next) in [
            (
                json!(hash),
                json!({"blocks":3,"bestblockhash":"74".repeat(32)}),
            ),
            (
                json!(hash),
                json!({"blocks":2,"bestblockhash":"74".repeat(32)}),
            ),
            (json!("malformed"), tip.clone()),
        ] {
            let mut fixture = PoolRpcFixture::new(tip.clone(), &hash, 0);
            fixture.canonical = canonical;
            fixture.tips.extend([tip.clone(), next]);
            let (template, a) = spawn_pool_rpc(fixture);
            let provider = test_zcash_provider(
                template,
                RpcEndpoint::new("http://127.0.0.1:1/", None, None).unwrap(),
            );
            assert!(reconcile_zcash_pool_winner(&provider, &snapshot)
                .unwrap_err()
                .submission_blocked());
            assert!(pool_rpc_submissions(&a.finish()).is_empty());
        }
    }

    #[test]
    fn genuinely_competing_parent_is_status_only_at_its_height_and_above() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let snapshot = parent_reconciliation_fixture(&block);
        for height in [1, 2] {
            let tip = json!({"blocks":height,"bestblockhash":"73".repeat(32)});
            let mut endpoints = Vec::new();
            let mut servers = Vec::new();
            for _ in 0..4 {
                let mut fixture = PoolRpcFixture::new(tip.clone(), &hash, 0);
                fixture.canonical = json!("73".repeat(32));
                let (endpoint, server) = spawn_pool_rpc(fixture);
                endpoints.push(endpoint);
                servers.push(server);
            }
            let provider = test_zcash_provider_with_delivery_nodes(
                endpoints.remove(0),
                endpoints.remove(0),
                vec![endpoints.remove(0)],
                vec![endpoints.remove(0)],
            );
            assert!(matches!(
                reconcile_zcash_pool_winner(&provider, &snapshot),
                Ok(Some(PoolBackendWinnerTransition::SideChain { .. }))
            ));
            for server in servers {
                assert!(pool_rpc_submissions(&server.finish()).is_empty());
            }
        }
    }

    #[test]
    fn confirmed_parent_advancing_tip_does_not_pause_mining() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let previous =
            json!({"blocks":0,"bestblockhash":display_hash(block.header.previous_block_hash.0)});
        let advanced = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture(&block);
        let mut servers = Vec::new();
        let mut endpoints = Vec::new();
        for _ in 0..2 {
            let mut fixture = PoolRpcFixture::new(previous.clone(), &hash, 1);
            fixture.after_submit_tip = Some(advanced.clone());
            let (endpoint, server) = spawn_pool_rpc(fixture);
            endpoints.push(endpoint);
            servers.push(server);
        }
        let result = reconcile_zcash_pool_winner(
            &test_zcash_provider(endpoints.remove(0), endpoints.remove(0)),
            &snapshot,
        );
        assert!(
            matches!(
                result,
                Ok(Some(PoolBackendWinnerTransition::Observed {
                    confirmations: 1,
                    ..
                }))
            ),
            "successful own-tip advancement must be observed, got {result:?}"
        );
        for server in servers {
            let requests = server.finish();
            assert_eq!(pool_rpc_submissions(&requests).len(), 1);
            let methods = requests
                .iter()
                .map(|request| request["method"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                &methods[..4],
                [
                    "getblockhash",
                    "getblockstatus",
                    "getblockchaininfo",
                    "submitblock"
                ]
            );
        }
    }

    #[test]
    fn confirmed_parent_status_races_preserve_mining_without_credit() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let previous =
            json!({"blocks":0,"bestblockhash":display_hash(block.header.previous_block_hash.0)});
        let advanced = json!({"blocks":1,"bestblockhash":hash});
        let snapshot = parent_reconciliation_fixture(&block);
        for split_nodes in [false, true] {
            let mut fixtures = Vec::new();
            for validator in [false, true] {
                let mut fixture = PoolRpcFixture::new(advanced.clone(), &hash, 1);
                fixture.tips.push_back(previous.clone());
                fixture.tips.push_back(if split_nodes && validator {
                    previous.clone()
                } else {
                    advanced.clone()
                });
                if !split_nodes {
                    fixture
                        .tips
                        .push_back(json!({"blocks":2,"bestblockhash":"42".repeat(32)}));
                }
                fixtures.push(fixture);
            }
            let (template, a) = spawn_pool_rpc(fixtures.remove(0));
            let (validator, b) = spawn_pool_rpc(fixtures.remove(0));
            let result =
                reconcile_zcash_pool_winner(&test_zcash_provider(template, validator), &snapshot);
            if split_nodes {
                let error = result.unwrap_err();
                assert!(!error.submission_blocked());
                assert!(matches!(
                    error.miner_error(),
                    MinerError::ParentTipMismatch { .. }
                ));
            } else {
                assert_eq!(result.unwrap(), None);
            }
            a.finish();
            b.finish();
        }
    }

    #[test]
    fn parent_submission_failure_and_competing_tip_have_distinct_mining_health() {
        let block = mainnet_block_one();
        let hash = display_hash(block.hash().0);
        let previous =
            json!({"blocks":0,"bestblockhash":display_hash(block.header.previous_block_hash.0)});
        let competing = json!({"blocks":1,"bestblockhash":"43".repeat(32)});
        let snapshot = parent_reconciliation_fixture(&block);
        for (unconfirmed, raced) in [(false, false), (false, true), (true, false)] {
            let mut endpoints = Vec::new();
            let mut servers = Vec::new();
            for _ in 0..2 {
                let mut fixture = PoolRpcFixture::new(
                    if raced {
                        competing.clone()
                    } else {
                        previous.clone()
                    },
                    &hash,
                    0,
                );
                fixture.tips.push_back(previous.clone());
                fixture.canonical = json!("43".repeat(32));
                fixture.submissions.push_back(Ok(if unconfirmed {
                    serde_json::Value::Null
                } else {
                    json!("rejected")
                }));
                let (endpoint, server) = spawn_pool_rpc(fixture);
                endpoints.push(endpoint);
                servers.push(server);
            }
            let result = reconcile_zcash_pool_winner(
                &test_zcash_provider(endpoints.remove(0), endpoints.remove(0)),
                &snapshot,
            );
            if raced {
                assert!(matches!(
                    result,
                    Ok(Some(PoolBackendWinnerTransition::SideChain { .. }))
                ));
            } else {
                let error = result.unwrap_err();
                assert!(error.submission_blocked());
                assert!(if unconfirmed {
                    matches!(
                        error.miner_error(),
                        MinerError::WinnerSubmissionDeferred { .. }
                    )
                } else {
                    matches!(error.miner_error(), MinerError::InvalidParentTemplate(_))
                });
            }
            for server in servers {
                server.finish();
            }
        }
    }

    #[test]
    fn retained_parent_submission_distinguishes_rejection_from_deferred_propagation() {
        let block = mainnet_block_one();
        let block_bytes = block
            .zcash_serialize_to_vec()
            .expect("fixture block serializes");
        let block_hash = display_hash(block.hash().0);
        let absent_header = json!({
            "hash": block_hash,
            "confirmations": 0,
            "height": 1,
        });

        let (template, template_server) =
            spawn_scripted_rpc_server(vec![json!("template rejected"), absent_header.clone()]);
        let (validator, validator_server) =
            spawn_scripted_rpc_server(vec![json!("validator rejected"), absent_header.clone()]);
        let provider = test_zcash_provider(template, validator);
        let rejected = provider
            .replay_parent_bytes(&block_bytes, 1, &block_hash)
            .expect("per-node rejection report is returned");
        assert!(matches!(
            require_parent_submission_progress(&rejected),
            Err(MinerError::InvalidParentTemplate(_))
        ));
        let before = NativeChainTip {
            block_hash_le: [0x21; 32],
            height: 0,
        };
        let advanced = NativeChainTip {
            block_hash_le: [0x22; 32],
            height: 1,
        };
        assert!(
            !parent_submission_completed_on_stable_tip(before, advanced, Some(&rejected))
                .expect("a tip race defers the ambiguous rejection")
        );
        assert!(matches!(
            parent_submission_completed_on_stable_tip(before, before, Some(&rejected)),
            Err(MinerError::InvalidParentTemplate(_))
        ));
        template_server.join().expect("template server exits");
        validator_server.join().expect("validator server exits");

        let (template, template_server) =
            spawn_scripted_rpc_server(vec![json!("template rejected"), absent_header.clone()]);
        let (validator, validator_server) = spawn_scripted_rpc_server(vec![
            serde_json::Value::Null,
            absent_header,
            json!({"state":"unknown"}),
        ]);
        let provider = test_zcash_provider(template, validator);
        let deferred = provider
            .replay_parent_bytes(&block_bytes, 1, &block_hash)
            .expect("mixed unconfirmed report is returned");
        assert!(matches!(
            require_parent_submission_progress(&deferred),
            Err(MinerError::WinnerSubmissionDeferred { chain: "Zcash" })
        ));
        template_server.join().expect("template server exits");
        validator_server.join().expect("validator server exits");
    }

    #[test]
    fn pending_parent_delivery_retries_after_its_own_tip_advanced() {
        let own_tip = NativeChainTip {
            block_hash_le: [0x51; 32],
            height: 10,
        };
        let position = parent_winner_tip_position(own_tip, 10, [0x41; 32], true)
            .expect("the retained winner has a valid height");
        assert!(
            parent_winner_submission_required(&JournalWinnerLifecycle::Pending, position),
            "local acceptance must not suppress delivery retry to an independent relay"
        );
    }

    #[test]
    fn parent_winner_tip_position_distinguishes_exact_and_competing_blocks() {
        let previous_hash = [0x41; 32];
        let exact_predecessor = NativeChainTip {
            block_hash_le: previous_hash,
            height: 9,
        };
        assert_eq!(
            parent_winner_tip_position(exact_predecessor, 10, previous_hash, false).unwrap(),
            ParentWinnerTipPosition::ReadyForSubmission
        );
        assert_eq!(
            parent_winner_tip_position(
                NativeChainTip {
                    block_hash_le: [0x42; 32],
                    height: 9,
                },
                10,
                previous_hash,
                false,
            )
            .unwrap(),
            ParentWinnerTipPosition::Overtaken,
            "a different predecessor proves the candidate lost a fork race",
        );
        assert_eq!(
            parent_winner_tip_position(
                NativeChainTip {
                    block_hash_le: [0x43; 32],
                    height: 10,
                },
                10,
                previous_hash,
                false,
            )
            .unwrap(),
            ParentWinnerTipPosition::Overtaken,
            "a genuinely competing filled height must not be replayed",
        );
        assert_eq!(
            parent_winner_tip_position(
                NativeChainTip {
                    block_hash_le: [0x40; 32],
                    height: 8,
                },
                10,
                previous_hash,
                false,
            )
            .unwrap(),
            ParentWinnerTipPosition::DependencyBehind,
        );
        assert!(parent_winner_tip_position(exact_predecessor, 0, previous_hash, false).is_err());
    }

    #[test]
    fn parent_retry_health_tracks_the_actual_submission_path() {
        let tip = pool_tip(9, 0x71);
        assert!(parent_winner_submission_required(
            &JournalWinnerLifecycle::Pending,
            ParentWinnerTipPosition::ReadyForSubmission,
        ));
        assert!(parent_winner_submission_required(
            &JournalWinnerLifecycle::Requeued { tip: tip.clone() },
            ParentWinnerTipPosition::ReadyForSubmission,
        ));
        assert!(!parent_winner_submission_required(
            &JournalWinnerLifecycle::Pending,
            ParentWinnerTipPosition::Overtaken,
        ));
        assert!(!parent_winner_submission_required(
            &JournalWinnerLifecycle::SideChain { tip },
            ParentWinnerTipPosition::ReadyForSubmission,
        ));
    }

    #[test]
    fn candidate_retirement_is_authenticated_idempotent_and_submission_safe() {
        let results = vec![
            json!({"state": "retired"}),
            json!({"state": "already_absent"}),
            json!({"state": "submission_started"}),
        ];
        let (endpoint, server) = spawn_scripted_rpc_server(results);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        let lease = ChildCandidateLease {
            hash: "11".repeat(32),
            retire_token: "22".repeat(32),
        };
        let debug = format!("{lease:?}");
        assert!(debug.contains("[REDACTED]"));
        assert!(!debug.contains(&"22".repeat(32)));

        assert_eq!(
            retire_child_candidate(&client, &lease).expect("first retirement succeeds"),
            GenerationRetirement::Retired
        );
        assert_eq!(
            retire_child_candidate(&client, &lease).expect("retirement retry is idempotent"),
            GenerationRetirement::Retired
        );
        assert_eq!(
            retire_child_candidate(&client, &lease)
                .expect("a started submission is preserved without an RPC error"),
            GenerationRetirement::RetainedForSubmission
        );

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(requests.len(), 3);
        for request in requests {
            assert_eq!(request["method"], "retireauxblock");
            assert_eq!(request["params"], json!([lease.hash, lease.retire_token]));
        }
    }

    #[test]
    fn confirmed_wcash_winner_releases_the_exact_active_candidate() {
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            json!({"state": "best_chain", "confirmations": 1}),
            json!(true),
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        let mut block = wcash_regtest_genesis_block().as_ref().clone();
        let witness = vec![0x51, 0x52, 0x53];
        Arc::make_mut(&mut block.header).solution =
            Solution::for_wcash(witness.clone()).expect("test witness is bounded");
        let block_bytes = block
            .zcash_serialize_to_vec()
            .expect("test Wcash block serializes");
        let block_hash = display_hash(block.hash().0);

        assert_eq!(
            wcash_confirmation_depth(&client, 0, &block_hash, &block_bytes, true),
            WinnerObservation::Present { confirmations: 1 }
        );

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(
            requests.len(),
            2,
            "status must be followed by cache release"
        );
        assert_eq!(requests[0]["method"], "getauxblockstatus");
        assert_eq!(requests[1]["method"], "submitauxblock");
        let expected_params = json!([block_hash, hex::encode(witness)]);
        assert_eq!(requests[0]["params"], expected_params);
        assert_eq!(requests[1]["params"], expected_params);
    }

    #[test]
    fn observed_wcash_winner_checks_status_without_replaying_submissions() {
        let (endpoint, server) = spawn_scripted_rpc_server(vec![json!({
            "state": "best_chain",
            "confirmations": 7,
        })]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        let directory = tempdir().expect("temporary directory");
        let journal =
            ShareJournal::open(directory.path().join("shares.jsonl")).expect("open test journal");
        let winner = wcash_winner(true);

        assert_eq!(
            reconcile_pending_winner_with(&client, &unused_zcash_provider(), &journal, &winner,)
                .expect("observed winner reconciliation succeeds"),
            WinnerObservation::Present { confirmations: 7 },
        );

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0]["method"], "getauxblockstatus");
    }

    #[test]
    fn observed_zcash_winner_checks_all_nodes_without_replaying_submissions() {
        let block_hash = "53".repeat(32);
        let height = 7;
        let (template, template_server) = spawn_scripted_rpc_server(vec![json!({
            "hash": block_hash,
            "confirmations": 9,
            "height": height,
        })]);
        let (validator, validator_server) = spawn_scripted_rpc_server(vec![json!({
            "hash": block_hash,
            "confirmations": 7,
            "height": height,
        })]);
        let zcash = test_zcash_provider(template, validator);
        let wcash = ZebraRpcClient::new(
            RpcEndpoint::new("http://127.0.0.1:3/", None, None)
                .expect("valid unused Wcash endpoint"),
            Duration::from_secs(3),
        )
        .expect("construct unused Wcash client");
        let directory = tempdir().expect("temporary directory");
        let journal =
            ShareJournal::open(directory.path().join("shares.jsonl")).expect("open test journal");
        let winner = PendingWinner {
            key: WinnerKey {
                share_id: [0x52; 32],
                chain: WinnerChain::Zcash,
            },
            job_id: "54".repeat(32),
            block_hash_display: block_hash,
            height,
            block_bytes: Vec::new(),
            observed_on_best_chain: true,
            conflicting_witness: false,
        };

        assert_eq!(
            reconcile_pending_winner_with(&wcash, &zcash, &journal, &winner)
                .expect("observed parent winner reconciliation succeeds"),
            WinnerObservation::Present { confirmations: 7 },
        );

        for server in [template_server, validator_server] {
            let requests = server.join().expect("test RPC server exits");
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["method"], "getblockheader");
        }
    }

    #[test]
    fn unobserved_wcash_winner_submits_once_and_releases_its_candidate() {
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            json!(null),
            json!({"state": "best_chain", "confirmations": 1}),
            json!(true),
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        let directory = tempdir().expect("temporary directory");
        let journal =
            ShareJournal::open(directory.path().join("shares.jsonl")).expect("open test journal");
        let winner = wcash_winner(false);

        assert_eq!(
            reconcile_pending_winner_with(&client, &unused_zcash_provider(), &journal, &winner,)
                .expect("new winner reconciliation succeeds"),
            WinnerObservation::Present { confirmations: 1 },
        );

        let requests = server.join().expect("test RPC server exits");
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0]["method"], "submitblock");
        assert_eq!(requests[1]["method"], "getauxblockstatus");
        assert_eq!(requests[2]["method"], "submitauxblock");
    }

    #[test]
    fn ambiguous_or_conflicting_observed_wcash_winner_is_not_resubmitted() {
        for (state, expected) in [
            ("pending", WinnerObservation::Unavailable),
            ("conflicting_witness", WinnerObservation::ConflictingWitness),
        ] {
            let (endpoint, server) = spawn_scripted_rpc_server(vec![json!({"state": state})]);
            let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
                .expect("construct test RPC client");
            let directory = tempdir().expect("temporary directory");
            let journal = ShareJournal::open(directory.path().join("shares.jsonl"))
                .expect("open test journal");
            let winner = wcash_winner(true);

            assert_eq!(
                reconcile_pending_winner_with(
                    &client,
                    &unused_zcash_provider(),
                    &journal,
                    &winner,
                )
                .expect("status-only reconciliation succeeds"),
                expected,
            );

            let requests = server.join().expect("test RPC server exits");
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0]["method"], "getauxblockstatus");
        }
    }

    fn pool_winner_fixture(chain: MergedChain) -> WinnerDescriptor {
        WinnerDescriptor {
            chain,
            block_hash_le: Hex32::new([0x31; 32]),
            height: 10,
            coinbase_txid_le: Hex32::new([0x32; 32]),
            reward_zat: 625_000_000,
            maturity_confirmations: 100,
        }
    }

    fn pool_tip(height: u32, byte: u8) -> ChainTip {
        ChainTip {
            block_hash_le: Hex32::new([byte; 32]),
            height,
        }
    }

    #[test]
    fn side_chain_winner_survives_pruning_without_resubmission_or_credit() {
        let winner = pool_winner_fixture(MergedChain::Zcash);
        let tip = pool_tip(winner.height, 0x67);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Pending,
                &winner,
                PoolWinnerObservation::SideChain { tip: tip.clone() },
            )
            .unwrap(),
            Some(PoolBackendWinnerTransition::SideChain { tip: tip.clone() })
        );
        let retained = JournalWinnerLifecycle::SideChain { tip };
        assert!(!retained.requires_submission());
        // Standard header -5/absent after node fork eviction is interpreted as
        // absence of a previously validated proof, never as permission to send
        // its now-obsolete parent again or to create an orphan/reward event.
        for observation in [
            PoolWinnerObservation::Absent {
                tip: pool_tip(winner.height + 1000, 0x68),
            },
            PoolWinnerObservation::Unavailable,
        ] {
            assert_eq!(
                pool_winner_transition(&retained, &winner, observation).unwrap(),
                None
            );
        }
        assert_eq!(
            pool_winner_transition(
                &retained,
                &winner,
                PoolWinnerObservation::Present {
                    tip: pool_tip(winner.height + 1, 0x69),
                    confirmations: 2
                },
            )
            .unwrap(),
            Some(PoolBackendWinnerTransition::Observed {
                tip: pool_tip(winner.height + 1, 0x69),
                confirmations: 2,
            })
        );
        assert!(pool_winner_transition(
            &JournalWinnerLifecycle::Pending,
            &pool_winner_fixture(MergedChain::Wcash),
            PoolWinnerObservation::SideChain {
                tip: pool_tip(10, 0x67)
            },
        )
        .is_err());
    }

    #[test]
    fn orphaned_winner_is_status_only_until_it_reappears() {
        let winner = pool_winner_fixture(MergedChain::Zcash);
        let orphan_tip = pool_tip(12, 0x42);
        let orphaned = JournalWinnerLifecycle::Orphaned {
            tip: orphan_tip.clone(),
        };

        assert!(JournalWinnerLifecycle::Pending.requires_submission());
        assert!(JournalWinnerLifecycle::Requeued {
            tip: orphan_tip.clone(),
        }
        .requires_submission());
        assert!(!orphaned.requires_submission());

        assert_eq!(
            pool_winner_transition(
                &orphaned,
                &winner,
                PoolWinnerObservation::Absent {
                    tip: pool_tip(13, 0x43),
                },
            )
            .expect("an absent orphan remains durably orphaned"),
            None,
        );

        let resurrected_tip = pool_tip(14, 0x44);
        assert_eq!(
            pool_winner_transition(
                &orphaned,
                &winner,
                PoolWinnerObservation::Present {
                    tip: resurrected_tip.clone(),
                    confirmations: 5,
                },
            )
            .expect("a status observation can resurrect an orphaned winner"),
            Some(PoolBackendWinnerTransition::Observed {
                tip: resurrected_tip,
                confirmations: 5,
            }),
        );
    }

    #[test]
    fn backend_winner_transition_is_independent_idempotent_and_reorg_safe() {
        let wcash = pool_winner_fixture(MergedChain::Wcash);
        let first_tip = pool_tip(10, 0x31);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Pending,
                &wcash,
                PoolWinnerObservation::Present {
                    tip: first_tip.clone(),
                    confirmations: 1,
                },
            )
            .expect("pending Wcash observation is valid"),
            Some(PoolBackendWinnerTransition::Observed {
                tip: first_tip,
                confirmations: 1,
            })
        );

        let mature_tip = pool_tip(109, 0x40);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Observed {
                    tip: pool_tip(108, 0x3f),
                    confirmations: 99,
                },
                &wcash,
                PoolWinnerObservation::Present {
                    tip: mature_tip.clone(),
                    confirmations: 100,
                },
            )
            .expect("maturity boundary is valid"),
            Some(PoolBackendWinnerTransition::Matured {
                tip: mature_tip.clone(),
                confirmations: 100,
            })
        );
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Matured {
                    tip: mature_tip,
                    confirmations: 100,
                },
                &wcash,
                PoolWinnerObservation::Absent {
                    tip: pool_tip(111, 0x41),
                },
            )
            .expect("deep reorganization is valid"),
            Some(PoolBackendWinnerTransition::Orphaned {
                tip: pool_tip(111, 0x41),
            })
        );

        let conflict_tip = pool_tip(10, 0x31);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Matured {
                    tip: pool_tip(109, 0x40),
                    confirmations: 100,
                },
                &wcash,
                PoolWinnerObservation::ConflictingWitness {
                    tip: conflict_tip.clone(),
                },
            )
            .expect("a conflicting witness revokes mature Wcash state"),
            Some(PoolBackendWinnerTransition::Quarantined { tip: conflict_tip })
        );
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Quarantined {
                    tip: pool_tip(10, 0x31),
                },
                &wcash,
                PoolWinnerObservation::Absent {
                    tip: pool_tip(12, 0x42),
                },
            )
            .expect("an absent conflict can be durably requeued"),
            Some(PoolBackendWinnerTransition::Requeued {
                tip: pool_tip(12, 0x42),
            })
        );
    }

    #[test]
    fn canonical_depth_regression_dematures_and_can_remature() {
        let winner = pool_winner_fixture(MergedChain::Zcash);
        let regressed_tip = pool_tip(107, 0x45);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Observed {
                    tip: pool_tip(108, 0x44),
                    confirmations: 99,
                },
                &winner,
                PoolWinnerObservation::Present {
                    tip: regressed_tip.clone(),
                    confirmations: 98,
                },
            )
            .expect("a reorganization above an observed winner is valid"),
            Some(PoolBackendWinnerTransition::Observed {
                tip: regressed_tip,
                confirmations: 98,
            })
        );

        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Matured {
                    tip: pool_tip(129, 0x46),
                    confirmations: 120,
                },
                &winner,
                PoolWinnerObservation::Present {
                    tip: pool_tip(119, 0x47),
                    confirmations: 110,
                },
            )
            .expect("a depth regression above the threshold remains mature"),
            None,
        );

        let demature_tip = pool_tip(108, 0x48);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Matured {
                    tip: pool_tip(109, 0x49),
                    confirmations: 100,
                },
                &winner,
                PoolWinnerObservation::Present {
                    tip: demature_tip.clone(),
                    confirmations: 99,
                },
            )
            .expect("a canonical reward below its threshold must demature"),
            Some(PoolBackendWinnerTransition::Observed {
                tip: demature_tip,
                confirmations: 99,
            })
        );

        let remature_tip = pool_tip(109, 0x4a);
        assert_eq!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Observed {
                    tip: pool_tip(108, 0x48),
                    confirmations: 99,
                },
                &winner,
                PoolWinnerObservation::Present {
                    tip: remature_tip.clone(),
                    confirmations: 100,
                },
            )
            .expect("a dematured reward can regain maturity"),
            Some(PoolBackendWinnerTransition::Matured {
                tip: remature_tip,
                confirmations: 100,
            })
        );
    }

    #[test]
    fn backend_winner_transition_rejects_inconsistent_confirmation_snapshots() {
        let winner = pool_winner_fixture(MergedChain::Zcash);
        assert!(matches!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Pending,
                &winner,
                PoolWinnerObservation::Present {
                    tip: pool_tip(11, 0x44),
                    confirmations: 1,
                },
            ),
            Err(MinerError::RpcProtocol(_))
        ));
        assert!(matches!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Observed {
                    tip: pool_tip(11, 0x44),
                    confirmations: 2,
                },
                &winner,
                PoolWinnerObservation::Present {
                    tip: pool_tip(10, 0x31),
                    confirmations: 2,
                },
            ),
            Err(MinerError::RpcProtocol(_))
        ));
        assert!(matches!(
            pool_winner_transition(
                &JournalWinnerLifecycle::Pending,
                &winner,
                PoolWinnerObservation::ConflictingWitness {
                    tip: pool_tip(10, 0x31),
                },
            ),
            Err(MinerError::RpcProtocol(_))
        ));
    }

    #[test]
    fn conflicting_wcash_winner_stays_quarantined_across_retries_and_reopen() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let outbox = valid_wcash_winner_outbox_fixture();
        write_journal_records(&path, std::slice::from_ref(&outbox));
        let journal = ShareJournal::open(&path).expect("open valid Wcash winner journal");

        let (endpoint, first_server) =
            spawn_scripted_rpc_server(vec![json!(null), json!({"state": "conflicting_witness"})]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        retry_pending_winners_with(
            &client,
            &unused_zcash_provider(),
            &journal,
            journal.all_pending().expect("load first retry snapshot"),
        )
        .expect("first retry durably quarantines the conflict");
        let first_requests = first_server.join().expect("first RPC server exits");
        assert_eq!(
            first_requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            ["submitblock", "getauxblockstatus"],
        );
        assert_eq!(journal.status().expect("journal status").quarantined, 1);

        let (endpoint, second_server) = spawn_scripted_rpc_server(vec![json!({
            "state": "conflicting_witness",
        })]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        retry_pending_winners_with(
            &client,
            &unused_zcash_provider(),
            &journal,
            journal.all_pending().expect("load second retry snapshot"),
        )
        .expect("quarantined retry remains status-only");
        let second_requests = second_server.join().expect("second RPC server exits");
        assert_eq!(second_requests.len(), 1);
        assert_eq!(second_requests[0]["method"], "getauxblockstatus");
        drop(journal);

        let reopened = ShareJournal::open(&path).expect("reopen quarantined journal");
        let reopened_status = reopened.status().expect("reopened journal status");
        assert_eq!(reopened_status.pending_wcash, 1);
        assert_eq!(reopened_status.observed, 0);
        assert_eq!(reopened_status.quarantined, 1);
        let (endpoint, reopened_server) = spawn_scripted_rpc_server(vec![json!({
            "state": "conflicting_witness",
        })]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        retry_pending_winners_with(
            &client,
            &unused_zcash_provider(),
            &reopened,
            reopened
                .all_pending()
                .expect("load reopened retry snapshot"),
        )
        .expect("reopened quarantine remains status-only");
        let reopened_requests = reopened_server.join().expect("reopened RPC server exits");
        assert_eq!(reopened_requests.len(), 1);
        assert_eq!(reopened_requests[0]["method"], "getauxblockstatus");

        let records = fs::read_to_string(&path).expect("read quarantined journal");
        assert_eq!(
            records.matches("\"record\":\"winner_conflicting\"").count(),
            1
        );
        assert!(!records.contains("\"record\":\"winner_orphaned\""));
    }

    #[test]
    fn quarantined_wcash_absence_is_durable_before_exact_replay() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let outbox = valid_wcash_winner_outbox_fixture();
        let conflicting = wcash_winner_status_fixture(&outbox, "winner_conflicting");
        write_journal_records(&path, &[outbox, conflicting]);
        let journal = ShareJournal::open(&path).expect("open quarantined Wcash journal");
        assert_eq!(journal.status().expect("initial status").quarantined, 1);

        let journal_path = path.clone();
        let (endpoint, server) = spawn_scripted_rpc_server_with_request_hook(
            vec![
                json!({"state": "unknown"}),
                json!(null),
                json!({"state": "best_chain", "confirmations": 1}),
                json!(true),
            ],
            move |request_index, request| {
                if request_index == 1 {
                    assert_eq!(request["method"], "submitblock");
                    let durable = fs::read_to_string(&journal_path)
                        .expect("read journal before external replay");
                    let last: serde_json::Value =
                        serde_json::from_str(durable.lines().last().expect("durable status line"))
                            .expect("durable status is JSON");
                    assert_eq!(last["record"], "winner_orphaned");
                }
            },
        );
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        retry_pending_winners_with(
            &client,
            &unused_zcash_provider(),
            &journal,
            journal
                .all_pending()
                .expect("load quarantined retry snapshot"),
        )
        .expect("authoritative absence clears quarantine and replays exact bytes");
        let requests = server.join().expect("RPC server exits");
        assert_eq!(
            requests
                .iter()
                .map(|request| request["method"].as_str().expect("RPC method"))
                .collect::<Vec<_>>(),
            [
                "getauxblockstatus",
                "submitblock",
                "getauxblockstatus",
                "submitauxblock",
            ],
        );
        let status = journal.status().expect("recovered journal status");
        assert_eq!(status.quarantined, 0);
        assert_eq!(status.observed, 1);
        drop(journal);

        let reopened = ShareJournal::open(&path).expect("reopen recovered winner journal");
        let status = reopened.status().expect("reopened recovery status");
        assert_eq!(status.pending_wcash, 1);
        assert_eq!(status.quarantined, 0);
        assert_eq!(status.observed, 1);
        let records = fs::read_to_string(&path).expect("read recovery journal");
        let records = records
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("journal JSON"))
            .collect::<Vec<_>>();
        assert_eq!(records[2]["record"], "winner_orphaned");
        assert_eq!(records[3]["record"], "winner_observed");
    }

    #[test]
    fn exact_wcash_winner_clears_quarantine_without_generic_resubmission() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let outbox = valid_wcash_winner_outbox_fixture();
        let conflicting = wcash_winner_status_fixture(&outbox, "winner_conflicting");
        write_journal_records(&path, &[outbox, conflicting]);
        let journal = ShareJournal::open(&path).expect("open quarantined Wcash journal");
        let (endpoint, server) = spawn_scripted_rpc_server(vec![
            json!({"state": "best_chain", "confirmations": 2}),
            json!(true),
        ]);
        let client = ZebraRpcClient::new(endpoint, Duration::from_secs(3))
            .expect("construct test RPC client");
        retry_pending_winners_with(
            &client,
            &unused_zcash_provider(),
            &journal,
            journal
                .all_pending()
                .expect("load quarantined retry snapshot"),
        )
        .expect("exact status resolves quarantine");
        let requests = server.join().expect("test RPC server exits");
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0]["method"], "getauxblockstatus");
        assert_eq!(requests[1]["method"], "submitauxblock");
        let status = journal.status().expect("resolved journal status");
        assert_eq!(status.quarantined, 0);
        assert_eq!(status.observed, 1);
        drop(journal);

        let reopened = ShareJournal::open(path).expect("reopen resolved journal");
        let status = reopened.status().expect("reopened resolved status");
        assert_eq!(status.quarantined, 0);
        assert_eq!(status.observed, 1);
    }

    fn assert_invalid_wcash_payout(encoded: &str, genesis: &str, expected: &str) {
        match validate_wcash_payout_configuration(encoded, genesis, None) {
            Err(MinerError::InvalidRequest(message)) => assert!(
                message.contains(expected),
                "expected {expected:?} in rejection: {message}"
            ),
            Err(error) => panic!("unexpected payout rejection: {error}"),
            Ok(_) => panic!("unsupported payout was accepted: {encoded}"),
        }
    }

    fn ironwood_wcash_recipient(
        network: NetworkType,
        seed: u8,
    ) -> (WcashAddress, WcashIncomingViewingKey, OrchardAddress) {
        use orchard::keys::{FullViewingKey, Scope, SpendingKey};

        let spending_key = Option::<SpendingKey>::from(SpendingKey::from_bytes([seed; 32]))
            .expect("the fixture spending key is valid");
        let full_viewing_key = FullViewingKey::from(&spending_key);
        let incoming_viewing_key = full_viewing_key.to_ivk(Scope::External);
        let receiver = full_viewing_key.address_at(0u32, Scope::External);
        let unified = zcash_address::unified::Address::try_from_items(vec![Receiver::Orchard(
            receiver.to_raw_address_bytes(),
        )])
        .expect("the fixture receiver forms a Unified Address");
        (
            WcashAddress::from_unified(network, unified)
                .expect("the fixture is a valid Wcash Unified Address"),
            WcashIncomingViewingKey::from_raw_bytes(incoming_viewing_key.to_bytes())
                .expect("the fixture IVK is canonical"),
            receiver,
        )
    }

    #[test]
    fn wcash_payout_configuration_accepts_public_and_exact_private_test_network_modes() {
        for (network, network_type) in [
            (Network::new_wcash_testnet(), NetworkType::Test),
            (Network::new_wcash_regtest(), NetworkType::Regtest),
        ] {
            let genesis = network.genesis_hash().to_string();
            if WCASH_FOUNDATION_TEST_FIXTURE_ENABLED && !network.is_wcash_regtest() {
                let payout = WcashAddress::from_transparent_p2pkh(network_type, [0; 20]);
                assert_invalid_wcash_payout(
                    &payout.encode(),
                    &genesis,
                    "only isolated WcashRegtest",
                );
                continue;
            }
            for payout in [
                WcashAddress::from_transparent_p2pkh(network_type, [0; 20]),
                WcashAddress::from_transparent_p2sh(network_type, [1; 20]),
            ] {
                let encoded = payout.encode();
                let (selected_network, selected_payout, _) =
                    validate_wcash_payout_configuration(&encoded, &genesis, None)
                        .expect("the matching Wcash payout is accepted");
                assert_eq!(selected_network, network);
                assert_eq!(selected_payout, payout);
            }

            let (payout, ivk, _) = ironwood_wcash_recipient(network_type, 7);
            let (selected_network, selected_payout, authority) =
                validate_wcash_payout_configuration(&payout.encode(), &genesis, Some(ivk))
                    .expect("the matching private Wcash payout and IVK are accepted");
            assert_eq!(selected_network, network);
            assert_eq!(selected_payout, payout);
            assert!(matches!(authority, WcashPayoutAuthority::Ironwood { .. }));
        }
    }

    #[test]
    fn wcash_private_payout_configuration_rejects_missing_or_wrong_ivk_without_fallback() {
        let network = Network::new_wcash_regtest();
        let genesis = network.genesis_hash().to_string();
        let (payout, _, _) = ironwood_wcash_recipient(NetworkType::Regtest, 8);
        let (_, wrong_ivk, _) = ironwood_wcash_recipient(NetworkType::Regtest, 9);

        assert_invalid_wcash_payout(
            &payout.encode(),
            &genesis,
            "requires its read-only incoming viewing key",
        );
        match validate_wcash_payout_configuration(&payout.encode(), &genesis, Some(wrong_ivk)) {
            Err(MinerError::InvalidRequest(message)) => {
                assert!(message.contains("does not authorize"), "{message}")
            }
            Err(error) => panic!("unexpected payout rejection: {error}"),
            Ok(_) => panic!("a wrong IVK was accepted"),
        }

        let transparent = WcashAddress::from_transparent_p2pkh(NetworkType::Regtest, [0x44; 20]);
        let (_, unused_ivk, _) = ironwood_wcash_recipient(NetworkType::Regtest, 10);
        match validate_wcash_payout_configuration(&transparent.encode(), &genesis, Some(unused_ivk))
        {
            Err(MinerError::InvalidRequest(message)) => {
                assert!(message.contains("must not be configured"), "{message}")
            }
            Err(error) => panic!("unexpected payout rejection: {error}"),
            Ok(_) => panic!("an unused private authority was accepted"),
        }
    }

    #[test]
    fn wcash_payout_configuration_rejects_wrong_network_and_unsupported_types() {
        if WCASH_FOUNDATION_TEST_FIXTURE_ENABLED {
            return;
        }
        let testnet = Network::new_wcash_testnet();
        let regtest = Network::new_wcash_regtest();
        let testnet_genesis = testnet.genesis_hash().to_string();
        let regtest_genesis = regtest.genesis_hash().to_string();
        let testnet_transparent =
            WcashAddress::from_transparent_p2pkh(NetworkType::Test, [0; 20]).encode();

        assert_invalid_wcash_payout(
            &testnet_transparent,
            &regtest_genesis,
            "network does not match",
        );
        assert_invalid_wcash_payout(
            "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV",
            &testnet_genesis,
            "invalid Wcash payout address",
        );

        let tex = WcashAddress::from_tex(NetworkType::Test, [0; 20]);
        assert_invalid_wcash_payout(
            &tex.encode(),
            &testnet_genesis,
            "transparent or Unified with an Orchard receiver",
        );

        assert_invalid_wcash_payout(
            "wtestsapling1qqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqqwrl5x9",
            &testnet_genesis,
            "invalid Wcash payout address",
        );

        let sapling_only =
            zcash_address::unified::Address::try_from_items(vec![Receiver::Sapling([0; 43])])
                .expect("the Sapling-only Unified fixture is structurally valid");
        assert!(WcashAddress::from_unified(NetworkType::Test, sapling_only).is_err());

        let mainnet = WcashAddress::from_transparent_p2pkh(NetworkType::Main, [0; 20]);
        assert_invalid_wcash_payout(
            &mainnet.encode(),
            &Network::Mainnet.genesis_hash().to_string(),
            "network does not match",
        );
    }

    #[test]
    fn foundation_fixture_configuration_refuses_public_networks() {
        if !WCASH_FOUNDATION_TEST_FIXTURE_ENABLED {
            return;
        }
        for (network, network_type) in [
            (Network::new_wcash_testnet(), NetworkType::Test),
            (Network::new_wcash_mainnet_for_tests(), NetworkType::Main),
        ] {
            let payout = WcashAddress::from_transparent_p2pkh(network_type, [0; 20]);
            assert_invalid_wcash_payout(
                &payout.encode(),
                &network.genesis_hash().to_string(),
                "only isolated WcashRegtest",
            );
        }
        let network = Network::new_wcash_regtest();
        let wrong = WcashAddress::from_transparent_p2pkh(NetworkType::Regtest, [0; 20]);
        assert_invalid_wcash_payout(
            &wrong.encode(),
            &Network::new_wcash_testnet().genesis_hash().to_string(),
            "network does not match",
        );
        let tex = WcashAddress::from_tex(NetworkType::Regtest, [0; 20]);
        assert_invalid_wcash_payout(
            &tex.encode(),
            &network.genesis_hash().to_string(),
            "transparent or Unified with an Orchard receiver",
        );
    }

    fn wcash_coinbase_inputs(height: Height) -> Vec<transparent::Input> {
        vec![transparent::Input::Coinbase {
            height,
            data: vec![0x51],
            sequence: u32::MAX,
        }]
    }

    fn transparent_wcash_candidate(payout_hash: [u8; 20], reward: i64) -> (Block, WcashAddress) {
        let network = Network::new_wcash_regtest();
        let output = transparent::Output::new(
            Amount::<NonNegative>::try_from(reward).expect("fixture reward is non-negative"),
            transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, payout_hash).script(),
        );
        let coinbase = Transaction::test_v6_for_network(
            &network,
            Height(1),
            wcash_coinbase_inputs(Height(1)),
            vec![output],
            LockTime::unlocked(),
            Height(0),
        );
        let mut candidate = Arc::unwrap_or_clone(wcash_regtest_genesis_block());
        candidate.transactions = vec![Arc::new(coinbase)];
        (
            candidate,
            WcashAddress::from_transparent_p2pkh(NetworkType::Regtest, payout_hash),
        )
    }

    fn private_wcash_candidate(
        recipients: &[(OrchardAddress, u64)],
        declared_value: Option<i64>,
    ) -> Block {
        use orchard::{
            builder::{Builder, BundleType},
            bundle::{Authorized, BundleVersion, Flags},
            primitives::redpallas,
            value::NoteValue,
            Anchor, Proof,
        };
        use zcash_protocol::value::ZatBalance;

        let mut builder = Builder::new(
            BundleType::Coinbase,
            BundleVersion::ironwood_v3(),
            Flags::SPENDS_DISABLED,
            Anchor::empty_tree(),
        )
        .expect("the fixture Ironwood coinbase flags are valid");
        for (recipient, value) in recipients {
            builder
                .add_output(None, *recipient, NoteValue::from_raw(*value), [0u8; 512])
                .expect("the fixture Ironwood output is valid");
        }
        let mut rng = rand_core::OsRng;
        let (unauthorized, _) = builder
            .build::<ZatBalance>(&mut rng)
            .expect("the fixture Ironwood bundle builds")
            .expect("the fixture has at least one output");
        let action_count = unauthorized.actions().len();
        let mut bundle = unauthorized.map_authorization(
            &mut (),
            |_, _, _| redpallas::Signature::<redpallas::SpendAuth>::from([0u8; 64]),
            |_, _| {
                Authorized::from_parts(
                    Proof::new(vec![0u8; Proof::expected_proof_size(action_count)]),
                    redpallas::Signature::<redpallas::Binding>::from([0u8; 64]),
                )
            },
        );
        if let Some(declared_value) = declared_value {
            bundle = bundle
                .try_map_value_balance::<_, (), _>(|_| {
                    Ok(ZatBalance::from_i64(-declared_value)
                        .expect("the fixture declared balance is valid"))
                })
                .expect("the fixture balance mapping cannot fail");
        }
        let coinbase = Transaction::test_v6_with_bundles(
            NetworkUpgrade::Nu6_3,
            wcash_coinbase_inputs(Height(1)),
            vec![],
            LockTime::unlocked(),
            Height(0),
            None,
            Some(bundle),
        );
        let mut candidate = Arc::unwrap_or_clone(wcash_regtest_genesis_block());
        candidate.transactions = vec![Arc::new(coinbase)];
        candidate
    }

    fn assert_invalid_candidate_payout(
        result: Result<ValidatedWcashCandidatePayout, MinerError>,
        expected_message: &str,
    ) {
        match result {
            Err(MinerError::InvalidParentTemplate(message)) => assert!(
                message.contains(expected_message),
                "expected {expected_message:?} in rejection: {message}"
            ),
            Err(error) => panic!("unexpected candidate-payout rejection: {error}"),
            Ok(_) => panic!("invalid candidate payout was accepted"),
        }
    }

    #[test]
    fn wcash_candidate_requires_exact_transparent_recipient_and_value() {
        let network = Network::new_wcash_regtest();
        let reward = 625_012_345;
        let (candidate, payout) = transparent_wcash_candidate([0x51; 20], reward);

        assert_eq!(
            validate_wcash_candidate_payout(&candidate, &payout, &network, reward, 1)
                .expect("the exact transparent recipient and value are accepted"),
            ValidatedWcashCandidatePayout {
                value_zatoshis: u64::try_from(reward).expect("fixture reward is positive"),
                verification: NativeWcashPayoutVerification::ExactTransparentRecipient,
            }
        );

        let wrong_payout = WcashAddress::from_transparent_p2pkh(NetworkType::Regtest, [0x52; 20]);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &wrong_payout, &network, reward, 1),
            "only the configured transparent Wcash address",
        );
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &payout, &network, reward + 1, 1),
            "transparent outputs do not match coinbasevalue",
        );

        let (underpaid_candidate, underpaid_payout) = transparent_wcash_candidate([0x53; 20], 1);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(
                &underpaid_candidate,
                &underpaid_payout,
                &network,
                1,
                1,
            ),
            "below the Wcash miner subsidy",
        );
    }

    #[test]
    fn wcash_private_candidate_trial_decrypts_every_action_to_the_exact_recipient() {
        let network = Network::new_wcash_regtest();
        let reward = 625_000_000i64;
        let (payout, ivk, recipient) = ironwood_wcash_recipient(NetworkType::Regtest, 21);
        let (_, _, other_recipient) = ironwood_wcash_recipient(NetworkType::Regtest, 22);
        let (_, _, authority) = validate_wcash_payout_configuration(
            &payout.encode(),
            &network.genesis_hash().to_string(),
            Some(ivk),
        )
        .expect("the fixture private authority is valid");

        let candidate = private_wcash_candidate(&[(recipient, reward as u64)], None);
        assert_eq!(
            validate_wcash_candidate_payout_with_authority(
                &candidate, &payout, &authority, &network, reward, 1,
            )
            .expect("the exactly attributed private payout is accepted"),
            ValidatedWcashCandidatePayout {
                value_zatoshis: reward as u64,
                verification: NativeWcashPayoutVerification::ExactPrivateRecipient,
            }
        );

        let unattributed = private_wcash_candidate(&[(other_recipient, reward as u64)], None);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout_with_authority(
                &unattributed,
                &payout,
                &authority,
                &network,
                reward,
                1,
            ),
            "unattributed Ironwood payout action",
        );

        let split = private_wcash_candidate(
            &[(recipient, (reward as u64) - 1), (other_recipient, 1)],
            None,
        );
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout_with_authority(
                &split, &payout, &authority, &network, reward, 1,
            ),
            "unattributed Ironwood payout action",
        );

        let (transparent_fallback, _) = transparent_wcash_candidate([0x99; 20], reward);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout_with_authority(
                &transparent_fallback,
                &payout,
                &authority,
                &network,
                reward,
                1,
            ),
            "does not use an Ironwood-only private payout",
        );
    }

    #[test]
    fn wcash_private_candidate_rejects_decrypted_value_balance_mismatch() {
        let network = Network::new_wcash_regtest();
        let note_value = 625_000_000i64;
        let advertised_value = note_value + 1;
        let (payout, ivk, recipient) = ironwood_wcash_recipient(NetworkType::Regtest, 23);
        let (_, _, authority) = validate_wcash_payout_configuration(
            &payout.encode(),
            &network.genesis_hash().to_string(),
            Some(ivk),
        )
        .expect("the fixture private authority is valid");
        let candidate =
            private_wcash_candidate(&[(recipient, note_value as u64)], Some(advertised_value));

        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout_with_authority(
                &candidate,
                &payout,
                &authority,
                &network,
                advertised_value,
                1,
            ),
            "attributed Ironwood value does not match coinbasevalue",
        );
    }

    #[test]
    fn zero_value_candidate_requires_an_authenticated_tail_recipient() {
        let network = Network::new_wcash_regtest();
        let payout = WcashAddress::from_transparent_p2pkh(NetworkType::Regtest, [0x53; 20]);
        let subsidy_height = Height(1);
        let coinbase = Transaction::test_v6_for_network(
            &network,
            subsidy_height,
            wcash_coinbase_inputs(subsidy_height),
            vec![],
            LockTime::unlocked(),
            Height(0),
        );
        let mut candidate = Arc::unwrap_or_clone(wcash_regtest_genesis_block());
        candidate.transactions = vec![Arc::new(coinbase)];

        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &payout, &network, 0, subsidy_height.0),
            "below the Wcash miner subsidy",
        );
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &payout, &network, -1, subsidy_height.0),
            "negative coinbase value",
        );

        let zero_subsidy_height = Height(50_400_001);
        assert_eq!(
            block_subsidy(zero_subsidy_height, &network)
                .expect("the Wcash tail subsidy is defined")
                .zatoshis(),
            0
        );
        let empty_coinbase = Transaction::test_v6_for_network(
            &network,
            zero_subsidy_height,
            wcash_coinbase_inputs(zero_subsidy_height),
            vec![],
            LockTime::unlocked(),
            Height(0),
        );
        let mut candidate = Arc::unwrap_or_clone(wcash_regtest_genesis_block());
        candidate.transactions = vec![Arc::new(empty_coinbase)];
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(
                &candidate,
                &payout,
                &network,
                0,
                zero_subsidy_height.0,
            ),
            "does not pay only the configured transparent Wcash address",
        );

        let make_zero_output = |payout_hash| {
            transparent::Output::new(
                Amount::<NonNegative>::try_from(0).expect("zero is non-negative"),
                transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, payout_hash).script(),
            )
        };
        let wrong_coinbase = Transaction::test_v6_for_network(
            &network,
            zero_subsidy_height,
            wcash_coinbase_inputs(zero_subsidy_height),
            vec![make_zero_output([0x54; 20])],
            LockTime::unlocked(),
            Height(0),
        );
        candidate.transactions = vec![Arc::new(wrong_coinbase)];
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(
                &candidate,
                &payout,
                &network,
                0,
                zero_subsidy_height.0,
            ),
            "does not pay only the configured transparent Wcash address",
        );

        let zero_output = make_zero_output([0x53; 20]);
        let coinbase = Transaction::test_v6_for_network(
            &network,
            zero_subsidy_height,
            wcash_coinbase_inputs(zero_subsidy_height),
            vec![zero_output],
            LockTime::unlocked(),
            Height(0),
        );
        candidate.transactions = vec![Arc::new(coinbase)];
        assert_eq!(
            validate_wcash_candidate_payout(
                &candidate,
                &payout,
                &network,
                0,
                zero_subsidy_height.0,
            )
            .expect("a zero-valued tail output authenticates its configured recipient"),
            ValidatedWcashCandidatePayout {
                value_zatoshis: 0,
                verification: NativeWcashPayoutVerification::ExactTransparentRecipient,
            }
        );

        candidate
            .transactions
            .push(candidate.transactions[0].clone());
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(
                &candidate,
                &payout,
                &network,
                0,
                zero_subsidy_height.0,
            ),
            "fees cannot be authenticated",
        );
    }

    #[test]
    fn wcash_transparent_candidate_rejects_a_mixed_shielded_pool() {
        use zebra_chain::transaction::arbitrary::fake_bundle_for_branch;

        let network = Network::new_wcash_regtest();
        let reward = 625_012_345;
        let payout_hash = [0x61; 20];
        let payout = WcashAddress::from_transparent_p2pkh(NetworkType::Regtest, payout_hash);
        let output = transparent::Output::new(
            Amount::<NonNegative>::try_from(reward).expect("fixture reward is non-negative"),
            transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, payout_hash).script(),
        );
        let ironwood_bundle =
            fake_bundle_for_branch(BranchId::Nu6_3, orchard::ValuePool::Ironwood, 1, 0x5eed)
                .expect("NU6.3 defines the Ironwood pool");
        let coinbase = Transaction::test_v6_with_bundles(
            NetworkUpgrade::Nu6_3,
            wcash_coinbase_inputs(Height(1)),
            vec![output],
            LockTime::unlocked(),
            Height(0),
            None,
            Some(ironwood_bundle),
        );
        let mut candidate = Arc::unwrap_or_clone(wcash_regtest_genesis_block());
        candidate.transactions = vec![Arc::new(coinbase)];

        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &payout, &network, reward, 1),
            "only the configured transparent Wcash address",
        );
    }

    fn retarget_wcash_payout_candidate(
        candidate: &mut Block,
        height: Height,
        outputs: Vec<transparent::Output>,
    ) {
        let coinbase = candidate.transactions[0]
            .as_ref()
            .clone()
            .with_transparent_inputs(wcash_coinbase_inputs(height))
            .with_transparent_outputs(outputs);
        candidate.transactions[0] = Arc::new(coinbase);
    }

    #[test]
    fn foundation_coordinator_attests_each_boundary_from_serialized_outputs() {
        let network = Network::new_wcash_mainnet_for_tests();
        let payout = WcashAddress::from_transparent_p2pkh(NetworkType::Main, [0x71; 20]);
        let miner_script =
            transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, [0x71; 20]).script();
        for (height, expected_fund, expected_miner) in [
            (32_999, 0, 1_814_139_209),
            (33_000, 544_258_255, 1_269_935_930),
            (33_001, 544_274_748, 1_269_974_412),
            (39_999, 659_690_483, 1_539_277_796),
            (40_000, 659_706_976, 1_539_316_279),
            (40_001, 659_706_976, 1_539_316_279),
            (40_002, 659_706_190, 1_539_314_444),
            (621_454, 329_853_744, 769_658_738),
            (621_455, 0, 1_099_511_171),
        ] {
            let height = Height(height);
            let subsidy = block_subsidy(height, &network).expect("subsidy exists");
            let fund = wcash_foundation_fund(height, &network, subsidy);
            let net = miner_subsidy(height, &network, subsidy)
                .expect("miner subsidy exists")
                .zatoshis();
            assert_eq!(
                fund.as_ref()
                    .map_or(0, |allocation| allocation.amount.zatoshis()),
                expected_fund
            );
            assert_eq!(net, expected_miner);
            let fees = 12_345;
            let miner = transparent::Output::new(
                Amount::try_from(net + fees).expect("valid reward"),
                miner_script.clone(),
            );
            let mut outputs = vec![miner.clone()];
            outputs.extend(fund.as_ref().map(|allocation| allocation.output()));
            let (mut candidate, _) = transparent_wcash_candidate([0x71; 20], net + fees);
            retarget_wcash_payout_candidate(&mut candidate, height, outputs.clone());
            let actual = validate_wcash_candidate_payout(
                &candidate,
                &payout,
                &network,
                net + fees,
                height.0,
            )
            .expect("exact fund and net miner payout are accepted");
            assert_eq!(
                actual.value_zatoshis,
                u64::try_from(net + fees).expect("positive reward")
            );
            outputs.reverse();
            retarget_wcash_payout_candidate(&mut candidate, height, outputs);
            validate_wcash_candidate_payout(&candidate, &payout, &network, net + fees, height.0)
                .expect("fund and miner order is irrelevant");
            assert_invalid_candidate_payout(
                validate_wcash_candidate_payout(
                    &candidate,
                    &payout,
                    &network,
                    net + fees,
                    height.0 + 1,
                ),
                "payout height does not match",
            );
            if fund.is_some() {
                assert_invalid_candidate_payout(
                    validate_wcash_candidate_payout(
                        &candidate,
                        &payout,
                        &network,
                        subsidy.zatoshis() + fees,
                        height.0,
                    ),
                    "transparent outputs do not match coinbasevalue",
                );
                retarget_wcash_payout_candidate(&mut candidate, height, vec![miner]);
                assert_invalid_candidate_payout(
                    validate_wcash_candidate_payout(
                        &candidate,
                        &payout,
                        &network,
                        net + fees,
                        height.0,
                    ),
                    "mandatory Wcash foundation output is invalid",
                );
            }
        }
    }

    #[cfg(feature = "wcash-funding-test-fixture")]
    #[test]
    fn foundation_fixture_coordinator_requires_thirty_percent_in_both_miner_modes() {
        let network = Network::new_wcash_regtest();
        let height = Height(10);
        let subsidy = block_subsidy(height, &network).expect("fixture subsidy exists");
        let allocation =
            wcash_foundation_fund(height, &network, subsidy).expect("fixture is active");
        assert_eq!(subsidy.zatoshis(), 625_000_000);
        assert_eq!(allocation.amount.zatoshis(), 187_500_000);
        let incorrect_fund = transparent::Output::new(
            Amount::try_from(125_000_000).expect("incorrect allocation amount fits"),
            allocation.address.script(),
        );
        let (private_payout, ivk, recipient) = ironwood_wcash_recipient(NetworkType::Regtest, 30);
        let authority = WcashPayoutAuthority::Ironwood {
            recipient,
            prepared_ivk: ivk.0.prepare(),
        };
        for fees in [0_i64, 12_345] {
            let (mut transparent, payout) =
                transparent_wcash_candidate([0x76; 20], 437_500_000 + fees);
            let miner = transparent.transactions[0].outputs()[0].clone();
            retarget_wcash_payout_candidate(
                &mut transparent,
                height,
                vec![allocation.output(), miner],
            );
            validate_wcash_candidate_payout(
                &transparent,
                &payout,
                &network,
                437_500_000 + fees,
                height.0,
            )
            .expect("30% transparent fund and all miner fees are accepted");
            let mut private = private_wcash_candidate(
                &[(recipient, u64::try_from(437_500_000 + fees).unwrap())],
                None,
            );
            retarget_wcash_payout_candidate(&mut private, height, vec![allocation.output()]);
            validate_wcash_candidate_payout_with_authority(
                &private,
                &private_payout,
                &authority,
                &network,
                437_500_000 + fees,
                height.0,
            )
            .expect("30% transparent fund with private miner payout is accepted");

            let (mut incorrect_transparent, _) =
                transparent_wcash_candidate([0x76; 20], 500_000_000 + fees);
            let incorrect_miner = incorrect_transparent.transactions[0].outputs()[0].clone();
            retarget_wcash_payout_candidate(
                &mut incorrect_transparent,
                height,
                vec![incorrect_fund.clone(), incorrect_miner],
            );
            assert_invalid_candidate_payout(
                validate_wcash_candidate_payout(
                    &incorrect_transparent,
                    &payout,
                    &network,
                    500_000_000 + fees,
                    height.0,
                ),
                "mandatory Wcash foundation output is invalid",
            );
            let mut incorrect_private = private_wcash_candidate(
                &[(recipient, u64::try_from(500_000_000 + fees).unwrap())],
                None,
            );
            retarget_wcash_payout_candidate(
                &mut incorrect_private,
                height,
                vec![incorrect_fund.clone()],
            );
            assert_invalid_candidate_payout(
                validate_wcash_candidate_payout_with_authority(
                    &incorrect_private,
                    &private_payout,
                    &authority,
                    &network,
                    500_000_000 + fees,
                    height.0,
                ),
                "mandatory Wcash foundation output is invalid",
            );
        }
    }

    #[test]
    fn foundation_coordinator_rejects_malformed_or_fee_inclusive_allocations() {
        let network = Network::new_wcash_mainnet_for_tests();
        let height = Height(40_001);
        let subsidy = block_subsidy(height, &network).expect("subsidy exists");
        let allocation = wcash_foundation_fund(height, &network, subsidy).expect("fund active");
        let net = miner_subsidy(height, &network, subsidy)
            .expect("miner subsidy exists")
            .zatoshis();
        let (mut candidate, payout) = transparent_wcash_candidate([0x72; 20], net);
        let miner = candidate.transactions[0].outputs()[0].clone();
        let fund = allocation.output();
        let wrong_script =
            transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, [0x73; 20]).script();
        let amount = |atoms| Amount::try_from(atoms).expect("fixture amount fits");
        let malformed_funds = [
            vec![],
            vec![transparent::Output::new(fund.value(), wrong_script)],
            vec![transparent::Output::new(
                amount(fund.value().zatoshis() - 1),
                fund.lock_script.clone(),
            )],
            vec![transparent::Output::new(
                amount(fund.value().zatoshis() + 1),
                fund.lock_script.clone(),
            )],
            vec![
                transparent::Output::new(
                    amount(fund.value().zatoshis() - 1),
                    fund.lock_script.clone(),
                ),
                transparent::Output::new(amount(1), fund.lock_script.clone()),
            ],
            // An incorrect allocation cannot satisfy the fixed policy.
            vec![transparent::Output::new(
                amount(subsidy.zatoshis() / 5),
                fund.lock_script.clone(),
            )],
            // Ten atoms of fees must not increase the mandatory allocation by three atoms.
            vec![transparent::Output::new(
                amount((subsidy.zatoshis() + 10) * 3 / 10),
                fund.lock_script.clone(),
            )],
        ];
        for mut outputs in malformed_funds {
            outputs.push(miner.clone());
            retarget_wcash_payout_candidate(&mut candidate, height, outputs);
            assert_invalid_candidate_payout(
                validate_wcash_candidate_payout(&candidate, &payout, &network, net + 10, height.0),
                "mandatory Wcash foundation output is invalid",
            );
        }
        let mut wrong_miner = miner.clone();
        wrong_miner.lock_script =
            transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, [0x74; 20]).script();
        retarget_wcash_payout_candidate(&mut candidate, height, vec![fund.clone(), wrong_miner]);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &payout, &network, net, height.0),
            "only the configured transparent Wcash address",
        );
        retarget_wcash_payout_candidate(&mut candidate, height, vec![fund, miner]);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(
                &candidate,
                &payout,
                &network,
                MAX_WCASH_COINBASE_VALUE,
                height.0,
            ),
            "total coinbase value exceeds the Wcash limit",
        );
    }

    #[test]
    fn foundation_coordinator_counts_one_identical_fund_output_and_all_miner_splits() {
        let network = Network::new_wcash_mainnet_for_tests();
        let height = Height(40_001);
        let subsidy = block_subsidy(height, &network).expect("subsidy exists");
        let allocation = wcash_foundation_fund(height, &network, subsidy).expect("fund active");
        let fund = allocation.output();
        let net = miner_subsidy(height, &network, subsidy)
            .expect("miner subsidy exists")
            .zatoshis();
        let payout = WcashAddress::try_from_encoded(
            &allocation
                .address
                .encode_wcash(&network)
                .expect("correct namespace"),
        )
        .expect("fund destination parses");
        let (mut candidate, _) = transparent_wcash_candidate([0x75; 20], net);
        let remainder = transparent::Output::new(
            Amount::try_from(net - fund.value().zatoshis()).expect("positive remainder"),
            fund.lock_script.clone(),
        );
        retarget_wcash_payout_candidate(
            &mut candidate,
            height,
            vec![fund.clone(), remainder, fund.clone()],
        );
        validate_wcash_candidate_payout(&candidate, &payout, &network, net, height.0).expect(
            "one occurrence is mandatory and the identical donation belongs to the miner remainder",
        );
        let merged = transparent::Output::new(subsidy, fund.lock_script);
        retarget_wcash_payout_candidate(&mut candidate, height, vec![merged]);
        assert_invalid_candidate_payout(
            validate_wcash_candidate_payout(&candidate, &payout, &network, net, height.0),
            "mandatory Wcash foundation output is invalid",
        );
    }

    #[test]
    fn foundation_private_coordinator_preserves_exact_ivk_attribution_and_mixed_shape_rules() {
        let network = Network::new_wcash_mainnet_for_tests();
        let (payout, ivk, recipient) = ironwood_wcash_recipient(NetworkType::Main, 31);
        let (_, _, wrong_recipient) = ironwood_wcash_recipient(NetworkType::Main, 32);
        let authority = WcashPayoutAuthority::Ironwood {
            recipient,
            prepared_ivk: ivk.0.prepare(),
        };
        for height in [32_999, 33_000, 33_001, 40_000, 40_001, 621_454, 621_455] {
            let height = Height(height);
            let subsidy = block_subsidy(height, &network).expect("subsidy exists");
            let fund = wcash_foundation_fund(height, &network, subsidy);
            let net = miner_subsidy(height, &network, subsidy)
                .expect("miner subsidy exists")
                .zatoshis();
            let value = u64::try_from(net).expect("positive reward");
            let outputs: Vec<_> = fund
                .as_ref()
                .map(|allocation| allocation.output())
                .into_iter()
                .collect();
            let mut candidate = private_wcash_candidate(&[(recipient, value)], None);
            retarget_wcash_payout_candidate(&mut candidate, height, outputs.clone());
            validate_wcash_candidate_payout_with_authority(
                &candidate, &payout, &authority, &network, net, height.0,
            )
            .expect("private miner and independently verified public fund are accepted");
            let mut wrong = private_wcash_candidate(&[(wrong_recipient, value)], None);
            retarget_wcash_payout_candidate(&mut wrong, height, outputs.clone());
            assert_invalid_candidate_payout(
                validate_wcash_candidate_payout_with_authority(
                    &wrong, &payout, &authority, &network, net, height.0,
                ),
                "unattributed Ironwood payout action",
            );
            let mut extra = outputs;
            extra.push(fund.as_ref().map_or_else(
                || {
                    transparent::Output::new(
                        Amount::zero(),
                        transparent::Address::from_pub_key_hash(NetworkKind::Mainnet, [0x77; 20])
                            .script(),
                    )
                },
                |allocation| allocation.output(),
            ));
            retarget_wcash_payout_candidate(&mut candidate, height, extra);
            assert_invalid_candidate_payout(
                validate_wcash_candidate_payout_with_authority(
                    &candidate, &payout, &authority, &network, net, height.0,
                ),
                "does not use an Ironwood-only private payout",
            );
        }
    }

    #[test]
    fn coordinator_debug_never_exposes_the_private_payout_receiver() {
        let zcash = NativeZcashConfig::new(
            RpcEndpoint::new("http://127.0.0.1:18232", None, None)
                .expect("valid template endpoint"),
            vec![RpcEndpoint::new("http://127.0.0.1:18242", None, None)
                .expect("valid validator endpoint")],
            NativeZcashNetwork::Regtest,
            Network::new_regtest(Default::default())
                .genesis_hash()
                .to_string(),
            "tmJymvcUCn1ctbghvTJpXBwHiMEB8P6wxNV"
                .parse()
                .expect("valid Zcash testnet address"),
        )
        .expect("valid parent configuration");
        let secret = "private-wcash-unified-address-fixture";
        let config = CoordinatorConfig {
            wcash_node: RpcEndpoint::new("http://127.0.0.1:28232", None, None)
                .expect("valid child endpoint"),
            expected_wcash_genesis_hash: "22".repeat(32),
            zcash,
            wcash_payout_address: secret.to_string(),
            wcash_payout_incoming_viewing_key: None,
            auxiliary_nonce: 0,
        };
        let debug = format!("{config:?}");
        assert!(!debug.contains(secret));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn child_template_accepts_exact_createauxblock_shape() {
        let response = json!({
            "hash": "11".repeat(32),
            "retiretoken": "33".repeat(32),
            "data": "00",
            "chainid": WCASH_AUXILIARY_CHAIN_ID,
            "previousblockhash": "22".repeat(32),
            "coinbasevalue": 1_000_000_000i64,
            "target": "ff".repeat(32),
            "bits": "207fffff",
            "height": 1,
            "longpollid": "010203",
        });
        let parsed: ChildTemplate =
            serde_json::from_value(response).expect("exact RPC response decodes");
        assert_eq!(parsed.chain_id, WCASH_AUXILIARY_CHAIN_ID);
        assert_eq!(parsed.coinbase_value, 1_000_000_000);
        assert_eq!(parsed.retire_token, "33".repeat(32));
        assert_eq!(parsed.long_poll_id.as_deref(), Some("010203"));
    }

    #[test]
    fn winner_materialization_preserves_real_auxpow_and_exact_parent_bytes() {
        let (candidate_bytes, job_id, child_hash, solved, completed_wcash_bytes) =
            valid_wcash_materialization_fixture();
        let parent = mainnet_genesis_block();
        let parent_hash = parent.hash().0;
        let parent_bytes = parent
            .zcash_serialize_to_vec()
            .expect("the exact Zcash fixture serializes");

        let material = materialize_winner_parts(
            job_id,
            child_hash,
            &candidate_bytes,
            job_id,
            Some(&solved),
            parent_hash,
            Some(&parent_bytes),
        )
        .expect("validated winner parts materialize without byte changes");
        assert_eq!(material.job_id(), job_id);
        let wcash = material.wcash().expect("the Wcash winner is retained");
        assert_eq!(wcash.block_hash_le(), child_hash);
        assert_eq!(wcash.block_bytes(), completed_wcash_bytes);
        let decoded_wcash: Block = wcash
            .block_bytes()
            .zcash_deserialize_into()
            .expect("materialized Wcash bytes decode");
        assert_eq!(decoded_wcash.hash().0, child_hash);
        assert_eq!(
            decoded_wcash
                .header
                .solution
                .as_wcash()
                .expect("materialized Wcash block carries AuxPoW")
                .as_bytes(),
            solved.encoded_proof(),
        );
        let zcash = material.zcash().expect("the Zcash winner is retained");
        assert_eq!(zcash.block_hash_le(), parent_hash);
        assert_eq!(zcash.block_bytes(), parent_bytes);

        let ordinary = materialize_winner_parts(
            job_id,
            child_hash,
            &candidate_bytes,
            job_id,
            None,
            [0x55; 32],
            None,
        )
        .expect("an ordinary valid share has no winner blocks");
        assert!(ordinary.wcash().is_none());
        assert!(ordinary.zcash().is_none());

        let mut wrong_job_id = job_id;
        wrong_job_id[0] ^= 1;
        assert!(matches!(
            materialize_winner_parts(
                job_id,
                child_hash,
                &candidate_bytes,
                wrong_job_id,
                Some(&solved),
                parent_hash,
                Some(&parent_bytes),
            ),
            Err(MinerError::InvalidRequest(message))
                if message.contains("different native generation")
        ));
    }

    #[test]
    fn winner_material_debug_redacts_unsubmitted_block_bytes() {
        let secret_bytes = vec![0xde, 0xad, 0xbe, 0xef, 0xfa, 0xce];
        let material = NativeWinnerMaterial {
            job_id: [0x70; 32],
            wcash: Some(NativeWinnerBlock {
                block_hash_le: [0x71; 32],
                block_bytes: secret_bytes.clone(),
            }),
            zcash: None,
        };

        let debug = format!("{material:?}");
        assert!(debug.contains("block_bytes_len: 6"));
        assert!(!debug.contains(&format!("{secret_bytes:?}")));
    }

    #[test]
    fn persisted_share_ids_are_strictly_decoded() {
        assert_eq!(parse_share_id(&"07".repeat(32)).expect("valid ID"), [7; 32]);
        assert!(parse_share_id("07").is_err());
        assert!(parse_share_id(&"zz".repeat(32)).is_err());
        assert!(parse_job_id(&"AB".repeat(32)).is_err());
        assert!(ensure_job_generation_capacity(MAX_JOURNAL_GENERATIONS - 1, false).is_ok());
        assert!(ensure_job_generation_capacity(MAX_JOURNAL_GENERATIONS, true).is_ok());
        assert!(ensure_job_generation_capacity(MAX_JOURNAL_GENERATIONS, false).is_err());
    }

    #[test]
    fn auxiliary_nonce_rotation_never_reuses_or_wraps() {
        let counter = AtomicU64::new(u64::from(u32::MAX - 1));
        assert_eq!(
            reserve_auxiliary_nonce(&counter).expect("penultimate nonce remains available"),
            u32::MAX - 1
        );
        assert_eq!(
            reserve_auxiliary_nonce(&counter).expect("last nonce remains available"),
            u32::MAX
        );
        assert!(
            reserve_auxiliary_nonce(&counter).is_err(),
            "the counter must fail closed before wrapping to reused work"
        );
    }

    #[test]
    fn job_activation_is_durable_and_reuse_fails_after_restart() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let first = active_job_fixture(0x11);
        let journal = ShareJournal::open(&path).expect("new private journal");
        assert_eq!(journal.generation_count().expect("empty count"), 0);
        journal
            .activate_job(first.clone())
            .expect("first activation is durable");
        assert_eq!(journal.generation_count().expect("live count"), 1);
        let records = fs::read_to_string(&path).expect("read activation journal");
        let activation: serde_json::Value =
            serde_json::from_str(records.trim()).expect("activation is JSON");
        assert_eq!(activation["record"], "job_activated");
        assert_eq!(activation["job_id"], first.job_id);
        assert!(activation.get("share_id").is_none());
        drop(journal);

        let recovered = ShareJournal::open(&path).expect("recover activation");
        assert_eq!(recovered.generation_count().expect("recovered count"), 1);
        assert!(matches!(
            recovered.activate_job(first),
            Err(MinerError::StaleNativeJob(_))
        ));
    }

    #[test]
    fn rotation_rejects_late_shares_and_a_b_a_job_reuse() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let journal = ShareJournal::open(&path).expect("new private journal");
        let first = active_job_fixture(0x21);
        let second = active_job_fixture(0x22);
        journal
            .activate_job(first.clone())
            .expect("activate generation A");
        journal
            .activate_job(second.clone())
            .expect("activate generation B");
        let state = journal.state.lock().expect("journal state");
        assert!(active_job_for_share(&state, &first.job_id).is_err());
        assert!(active_job_for_share(&state, &second.job_id).is_ok());
        drop(state);
        assert!(journal.activate_job(first).is_err());
        assert_eq!(
            fs::read_to_string(&path)
                .expect("read journal")
                .lines()
                .count(),
            2,
            "failed A-B-A reuse must not append a third activation"
        );
    }

    #[test]
    fn legacy_share_job_id_is_permanently_reserved() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let job = active_job_fixture(0x31);
        let parent_hash_le = [0x41; 32];
        write_journal_records(
            &path,
            &[accepted_share_fixture(
                &job.job_id,
                parent_hash_le,
                "legacy worker",
                None,
            )],
        );
        let journal = ShareJournal::open(&path).expect("legacy journal recovers");
        assert!(journal.activate_job(job).is_err());
        drop(journal);
        let snapshot = crate::accounting::read_accounting_snapshot(&path)
            .expect("the same complete legacy record remains accountable");
        assert_eq!(snapshot.shares_by_authentication["legacy_unknown"], 1);
        assert_eq!(snapshot.workers["legacy worker"].accepted_shares, 1);
    }

    #[test]
    fn online_replay_rejects_every_accounting_invalid_share_shape() {
        let directory = tempdir().expect("temporary directory");
        let base = accepted_share_fixture(
            &"43".repeat(32),
            [0x44; 32],
            "account.rig-01",
            Some("exact_credential"),
        );
        let malformed = vec![
            {
                let mut record = base.clone();
                record.as_object_mut().unwrap().remove("accepted_at");
                record
            },
            {
                let mut record = base.clone();
                record["accepted_at"] = json!(0);
                record
            },
            {
                let mut record = base.clone();
                record.as_object_mut().unwrap().remove("worker");
                record
            },
            {
                let mut record = base.clone();
                record["worker_authentication"] = json!("legacy_unknown");
                record
            },
            {
                let mut record = base.clone();
                record.as_object_mut().unwrap().remove("parent_hash_le");
                record
            },
            {
                let mut record = base.clone();
                record["share_target"] = json!("00".repeat(32));
                record
            },
            {
                let mut record = base.clone();
                record["share_target"] = json!("FF".repeat(32));
                record
            },
            {
                let mut record = base.clone();
                record["share_id"] = json!("45".repeat(32));
                record
            },
            {
                let mut record = base.clone();
                record.as_object_mut().unwrap().remove("wcash_candidate");
                record
            },
            {
                let mut record = base.clone();
                record["wcash_candidate"] = json!(true);
                record
            },
            {
                let mut record = base.clone();
                record.as_object_mut().unwrap().remove("wcash_block_hash");
                record
            },
            {
                let mut record = base.clone();
                record["zcash_height"] = json!(0);
                record
            },
            {
                let mut record = base.clone();
                record["chain"] = json!("zcash");
                record
            },
        ];
        for (index, record) in malformed.into_iter().enumerate() {
            let path = directory
                .path()
                .join(format!("malformed-share-{index}.jsonl"));
            write_journal_records(&path, &[record]);
            assert!(
                ShareJournal::open(&path).is_err(),
                "malformed share fixture {index} must fail online replay"
            );
        }

        let valid_path = directory.path().join("valid-share.jsonl");
        write_journal_records(&valid_path, &[base]);
        assert!(ShareJournal::open(&valid_path).is_ok());
    }

    #[test]
    fn malformed_or_duplicate_activation_fails_closed() {
        let directory = tempdir().expect("temporary directory");
        let malformed_path = directory.path().join("malformed.jsonl");
        let duplicate_path = directory.path().join("duplicate.jsonl");
        let activation = json!({
            "version": JOURNAL_VERSION,
            "record": "job_activated",
            "recorded_at": 1,
            "job_id": "51".repeat(32),
            "wcash_block_hash": "61".repeat(32),
            "wcash_height": 1,
            "zcash_height": 1,
        });
        let mut malformed = activation.clone();
        malformed["share_id"] = json!("71".repeat(32));
        write_journal_records(&malformed_path, &[malformed]);
        assert!(ShareJournal::open(&malformed_path).is_err());
        write_journal_records(&duplicate_path, &[activation.clone(), activation]);
        assert!(ShareJournal::open(&duplicate_path).is_err());
    }

    #[test]
    fn duplicate_winner_share_id_requires_an_exact_record() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("winner.jsonl");
        let block = mainnet_block_one();
        let raw_hash = block.hash().0;
        let job_id = "81".repeat(32);
        let outbox = json!({
            "version": JOURNAL_VERSION,
            "record": "winner_outbox",
            "accepted_at": 1,
            "job_id": job_id,
            "share_id": journal_share_id(&"81".repeat(32), raw_hash),
            "worker": "account.rig-01",
            "worker_authentication": "exact_credential",
            "parent_hash_le": hex::encode(raw_hash),
            "share_target": "ff".repeat(32),
            "wcash_candidate": false,
            "zcash_candidate": true,
            "wcash_block_hash": "82".repeat(32),
            "wcash_height": 1,
            "zcash_height": 1,
            "zcash_block": hex::encode(
                block.zcash_serialize_to_vec().expect("fixture serializes")
            ),
        });
        write_journal_records(&path, &[outbox.clone(), outbox.clone()]);
        assert!(ShareJournal::open(&path).is_ok());

        let mut conflict = outbox.clone();
        conflict["accepted_at"] = json!(2);
        write_journal_records(&path, &[outbox, conflict]);
        assert!(ShareJournal::open(&path).is_err());
    }

    #[test]
    fn pending_winner_capacity_reserves_dual_winners_atomically() {
        assert!(ensure_pending_winner_capacity(MAX_PENDING_WINNERS - 1, 1).is_ok());
        assert!(ensure_pending_winner_capacity(MAX_PENDING_WINNERS - 1, 2).is_err());
        assert!(ensure_pending_winner_capacity(MAX_PENDING_WINNERS, 1).is_err());
        assert!(ensure_pending_winner_capacity(usize::MAX, 1).is_err());
    }

    #[test]
    fn persisted_wcash_winner_requires_consensus_valid_auxpow() {
        let mut malformed = wcash_regtest_genesis_block().as_ref().clone();
        Arc::make_mut(&mut malformed.header).solution =
            Solution::for_wcash([1, 2, 3]).expect("small malformed witness serializes");
        let malformed_bytes = malformed
            .zcash_serialize_to_vec()
            .expect("malformed Wcash block serializes canonically");
        assert!(
            validate_persisted_winner_block(
                &malformed_bytes,
                &display_hash(malformed.hash().0),
                0,
                PersistedWinnerBlockKind::Wcash,
            )
            .is_err(),
            "a nonempty but invalid AuxPoW witness must not survive journal recovery"
        );
    }

    fn recovered_foundation_fixture(
        network: &Network,
        height: Height,
        include_fund: bool,
    ) -> Block {
        let subsidy = block_subsidy(height, network).expect("fixture subsidy exists");
        let allocation = wcash_foundation_fund(height, network, subsidy);
        let mut outputs = Vec::new();
        let mut miner = subsidy;
        if include_fund {
            if let Some(allocation) = allocation {
                miner = (subsidy - allocation.amount).expect("fund is below subsidy");
                outputs.push(allocation.output());
            }
        }
        outputs.push(transparent::Output::new(
            miner,
            transparent::Address::from_pub_key_hash(network.kind(), [0x61; 20]).script(),
        ));
        let transaction = Transaction::test_v6_for_network(
            network,
            height,
            wcash_coinbase_inputs(height),
            outputs,
            LockTime::unlocked(),
            height,
        );
        let mut block = Arc::unwrap_or_clone(wcash_regtest_genesis_block());
        block.transactions = vec![Arc::new(transaction)];
        Arc::make_mut(&mut block.header).solution =
            Solution::for_wcash([1, 2, 3]).expect("small policy-test witness serializes");
        block
    }

    fn recovered_foundation_network() -> (Network, Height, Height) {
        if WCASH_FOUNDATION_TEST_FIXTURE_ENABLED {
            (Network::new_wcash_regtest(), Height(10), Height(20))
        } else {
            (
                Network::try_new_wcash_mainnet().expect("Mainnet parameters are frozen"),
                Height(33_000),
                Height(621_455),
            )
        }
    }

    #[test]
    fn foundation_recovered_winner_policy_rechecks_both_boundaries() {
        let (network, start, expiry) = recovered_foundation_network();
        for height in [
            start.previous().unwrap(),
            start,
            expiry.previous().unwrap(),
            expiry,
        ] {
            let funded = recovered_foundation_fixture(&network, height, true);
            validate_recovered_wcash_funding(&funded)
                .expect("funded policy shape is valid independently of proof checking");
            let legacy = recovered_foundation_fixture(&network, height, false);
            if (start..expiry).contains(&height) {
                let error = validate_recovered_wcash_funding(&legacy)
                    .expect_err("legacy no-fund material must not inherit an old attestation");
                assert!(error.to_string().contains("foundation policy"));
                let bytes = legacy.zcash_serialize_to_vec().unwrap();
                let error = validate_persisted_winner_block(
                    &bytes,
                    &display_hash(legacy.hash().0),
                    height.0,
                    PersistedWinnerBlockKind::Wcash,
                )
                .expect_err("shared accounting and backend recovery gate rejects this policy");
                assert!(error.to_string().contains("foundation policy"));
            } else {
                validate_recovered_wcash_funding(&legacy)
                    .expect("historical and expired rewards retain their original policy");
            }
        }
    }

    #[test]
    fn foundation_incompatible_native_outbox_is_refused_before_rpc_or_credit() {
        let (network, start, _) = recovered_foundation_network();
        let legacy = recovered_foundation_fixture(&network, start, false);
        let directory = tempdir().expect("temporary directory");
        let journal = ShareJournal::open(directory.path().join("shares.jsonl"))
            .expect("open disposable journal");
        // The unreachable endpoint ensures a policy failure cannot depend on
        // an upgraded node rejecting a submitted block or status observation.
        let client = ZebraRpcClient::new(
            RpcEndpoint::new("http://127.0.0.1:3/", None, None).unwrap(),
            Duration::from_millis(50),
        )
        .unwrap();
        for observed in [false, true] {
            let winner = PendingWinner {
                key: WinnerKey {
                    share_id: [0x62; 32],
                    chain: WinnerChain::Wcash,
                },
                job_id: "63".repeat(32),
                block_hash_display: display_hash(legacy.hash().0),
                height: start.0,
                block_bytes: legacy.zcash_serialize_to_vec().unwrap(),
                observed_on_best_chain: observed,
                conflicting_witness: false,
            };
            let error =
                reconcile_pending_winner_with(&client, &unused_zcash_provider(), &journal, &winner)
                    .expect_err("incompatible old material must not be submitted or credited");
            assert!(error.to_string().contains("foundation policy"));
        }
    }

    #[test]
    fn foundation_recovered_policy_rejects_unknown_domain() {
        let (network, start, _) = recovered_foundation_network();
        let mut block = recovered_foundation_fixture(&network, start, true);
        let coinbase = block.transactions[0].as_ref();
        let outputs = coinbase.outputs();
        let legacy_domain = Transaction::test_v6_with_bundles(
            NetworkUpgrade::Nu6_3,
            wcash_coinbase_inputs(start),
            outputs,
            LockTime::unlocked(),
            start,
            None,
            None,
        );
        block.transactions[0] = Arc::new(legacy_domain);
        assert!(validate_recovered_wcash_funding(&block)
            .expect_err("a retained Wcash winner must carry a known Wcash domain")
            .to_string()
            .contains("unknown transaction domain"));
    }

    #[test]
    fn foundation_recovered_private_policy_allows_only_one_transparent_fund() {
        let (network, start, _) = recovered_foundation_network();
        let subsidy = block_subsidy(start, &network).unwrap();
        let fund = wcash_foundation_fund(start, &network, subsidy).unwrap();
        let net = miner_subsidy(start, &network, subsidy).unwrap();
        let (_, _, recipient) = ironwood_wcash_recipient(network.kind().into(), 93);
        let mut block =
            private_wcash_candidate(&[(recipient, u64::try_from(net.zatoshis()).unwrap())], None);
        retarget_wcash_payout_candidate(&mut block, start, vec![fund.output()]);
        // The unit note fixture uses NU6.3's generic domain. Bind its serialized
        // v6 transaction to the selected Wcash network for recovery inspection.
        let mut bytes = block.transactions[0].zcash_serialize_to_vec().unwrap();
        let branch = zebra_chain::parameters::ConsensusBranchId::current(&network, start).unwrap();
        bytes[8..12].copy_from_slice(&u32::from(branch).to_le_bytes());
        block.transactions[0] = Arc::new(bytes.as_slice().zcash_deserialize_into().unwrap());
        validate_recovered_wcash_funding(&block)
            .expect("a retained private payout may include its one mandatory fund output");
        retarget_wcash_payout_candidate(&mut block, start, vec![fund.output(), fund.output()]);
        assert!(validate_recovered_wcash_funding(&block)
            .expect_err("a second matching tuple is still an invalid private miner remainder")
            .to_string()
            .contains("payout-mode"));
        retarget_wcash_payout_candidate(&mut block, start, vec![]);
        assert!(validate_recovered_wcash_funding(&block)
            .expect_err("a shielded substitute cannot satisfy recovery funding policy")
            .to_string()
            .contains("foundation policy"));
    }

    #[test]
    fn persisted_nu7_parent_fixtures_bind_metadata_but_unsolved_work_is_rejected() {
        use wcash_zec_parent_nu8::chain::{
            block::Block as ParentBlock,
            serialization::{ZcashDeserializeInto as ParentDeserialize, ZcashSerialize as _},
            work::difficulty::{CompactDifficulty as ParentCompact, U256 as ParentU256},
        };

        // These canonical v5/v6 coinbases carry the actual NU7 branch. The
        // surrounding constructed blocks are deliberately NOT solved winners
        // or consensus-valid reward fixtures; no Equihash solver is invoked.
        for coinbase_hex in [
            include_str!("../../wcash-zec-parent/test-vectors/nu7-v5-coinbase.hex"),
            include_str!("../../wcash-zec-parent/test-vectors/nu7-v6-coinbase.hex"),
        ] {
            let genesis_bytes = mainnet_genesis_block().zcash_serialize_to_vec().unwrap();
            let mut parent: ParentBlock =
                ParentDeserialize::zcash_deserialize_into(genesis_bytes.as_slice()).unwrap();
            let coinbase_bytes = hex::decode(coinbase_hex.trim()).unwrap();
            let historical_coinbase =
                wcash_zec_parent::canonical_nu7_coinbase(&coinbase_bytes).unwrap();
            let coinbase: wcash_zec_parent_nu8::chain::transaction::Transaction =
                ParentDeserialize::zcash_deserialize_into(coinbase_bytes.as_slice()).unwrap();
            assert_eq!(coinbase.hash().0, historical_coinbase.hash().0);
            assert_eq!(
                coinbase.auth_digest().unwrap().0,
                historical_coinbase.auth_digest().unwrap().0
            );
            assert_eq!(
                u32::from(coinbase.consensus_branch_id()),
                wcash_zec_parent::NU7_BRANCH_ID
            );
            parent.transactions = vec![Arc::new(coinbase)];
            let merkle_root = parent.transactions.iter().collect();
            let header = Arc::make_mut(&mut parent.header);
            header.merkle_root = merkle_root;
            header.difficulty_threshold =
                ParentCompact::from_bytes_in_display_order(&[0x20, 0x7f, 0xff, 0xff]).unwrap();
            let expanded: ParentU256 = header.difficulty_threshold.to_expanded().unwrap().into();
            let target = Target::from_le_bytes(expanded.to_little_endian()).unwrap();
            // Only exercise the cheap hash threshold. Retain the unrelated
            // genesis Equihash solution, which must fail real verification.
            for nonce in 0u64..64 {
                Arc::make_mut(&mut parent.header).nonce[..8].copy_from_slice(&nonce.to_le_bytes());
                if target.is_met_by_le_hash(parent.hash().0) {
                    break;
                }
            }
            assert!(target.is_met_by_le_hash(parent.hash().0));
            assert!(parent.header.solution.check(&parent.header).is_err());
            let bytes = parent.zcash_serialize_to_vec().unwrap();
            let decoded: ParentBlock =
                ParentDeserialize::zcash_deserialize_into(bytes.as_slice()).unwrap();
            assert_eq!(decoded.zcash_serialize_to_vec().unwrap(), bytes);
            assert!(
                zebra_chain::serialization::ZcashDeserializeInto::zcash_deserialize_into::<Block>(
                    bytes.as_slice()
                )
                .is_err()
            );
            let height = u32::from(parent.coinbase_height().unwrap());
            let expected_hash = display_hash(parent.hash().0);
            assert!(validate_persisted_winner_block(
                &bytes,
                &expected_hash,
                height,
                PersistedWinnerBlockKind::Zcash,
            )
            .unwrap_err()
            .to_string()
            .contains("invalid Equihash"));
            for (hash, height) in [
                (display_hash([0x55; 32]), height),
                (expected_hash.clone(), height + 1),
            ] {
                assert!(validate_persisted_winner_block(
                    &bytes,
                    &hash,
                    height,
                    PersistedWinnerBlockKind::Zcash,
                )
                .unwrap_err()
                .to_string()
                .contains("metadata"));
            }
            let mut trailing = bytes;
            trailing.push(0);
            assert!(validate_persisted_winner_block(
                &trailing,
                &expected_hash,
                height,
                PersistedWinnerBlockKind::Zcash,
            )
            .is_err());
        }
    }

    #[test]
    fn persisted_zcash_winner_requires_target_and_equihash() {
        let valid = mainnet_genesis_block();
        let valid_bytes = valid
            .zcash_serialize_to_vec()
            .expect("mainnet genesis serializes");
        assert_eq!(
            validate_persisted_winner_block(
                &valid_bytes,
                &display_hash(valid.hash().0),
                0,
                PersistedWinnerBlockKind::Zcash,
            )
            .expect("mainnet genesis has valid target and Equihash"),
            valid.hash().0,
        );

        let mut invalid_target_bytes = valid_bytes.clone();
        invalid_target_bytes[104..108].copy_from_slice(&0u32.to_le_bytes());
        let invalid_target: Block = invalid_target_bytes
            .zcash_deserialize_into()
            .expect("zero compact target remains structurally decodable");
        assert!(validate_persisted_winner_block(
            &invalid_target_bytes,
            &display_hash(invalid_target.hash().0),
            0,
            PersistedWinnerBlockKind::Zcash,
        )
        .is_err());

        let mut invalid_equihash = valid;
        Arc::make_mut(&mut invalid_equihash.header).difficulty_threshold =
            CompactDifficulty::from_bytes_in_display_order(&[0x20, 0x7f, 0xff, 0xff])
                .expect("maximum positive compact target");
        let expanded: U256 = invalid_equihash
            .header
            .difficulty_threshold
            .to_expanded()
            .expect("valid compact target")
            .into();
        let target =
            Target::from_le_bytes(expanded.to_little_endian()).expect("valid expanded target");
        *Arc::make_mut(&mut invalid_equihash.header).nonce = [0; 32];
        assert!(target.is_met_by_le_hash(invalid_equihash.hash().0));
        let invalid_equihash_bytes = invalid_equihash
            .zcash_serialize_to_vec()
            .expect("tampered block serializes");
        let error = validate_persisted_winner_block(
            &invalid_equihash_bytes,
            &display_hash(invalid_equihash.hash().0),
            0,
            PersistedWinnerBlockKind::Zcash,
        )
        .expect_err("the valid target must not mask invalid Equihash");
        assert!(error.to_string().contains("invalid Equihash"));
    }

    #[test]
    fn wcash_confirmation_requires_the_exact_auxpow_witness() {
        let exact = wcash_regtest_genesis_block().as_ref().clone();
        let exact_bytes = exact
            .zcash_serialize_to_vec()
            .expect("Wcash block serializes");
        let expected_hash = display_hash(exact.hash().0);
        assert_eq!(
            classify_wcash_best_chain_block(&exact_bytes, &exact_bytes, &expected_hash, 0)
                .expect("exact block classifies"),
            WcashBestChainMatch::Exact,
        );

        let mut conflicting_witness = exact.clone();
        Arc::make_mut(&mut conflicting_witness.header).solution =
            Solution::for_wcash([1, 2, 3]).expect("small witness serializes");
        assert_eq!(conflicting_witness.hash(), exact.hash());
        let conflicting_bytes = conflicting_witness
            .zcash_serialize_to_vec()
            .expect("conflicting Wcash block serializes");
        assert_eq!(
            classify_wcash_best_chain_block(&conflicting_bytes, &exact_bytes, &expected_hash, 0,)
                .expect("conflicting witness classifies"),
            WcashBestChainMatch::ConflictingWitness,
        );

        let mut different_block = exact;
        Arc::make_mut(&mut different_block.header).nonce[0] ^= 1;
        let different_bytes = different_block
            .zcash_serialize_to_vec()
            .expect("different Wcash block serializes");
        assert_eq!(
            classify_wcash_best_chain_block(&different_bytes, &exact_bytes, &expected_hash, 0)
                .expect("different block classifies"),
            WcashBestChainMatch::DifferentBlock,
        );
    }

    #[test]
    fn journal_lock_and_torn_tail_recovery_are_fail_closed() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let journal = ShareJournal::open(&path).expect("new private journal");
        assert!(
            ShareJournal::open(&path).is_err(),
            "a second writer must not acquire the journal"
        );
        drop(journal);

        fs::write(&path, br#"{"version":2,"record":"accepted_share""#).expect("write torn record");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
                .expect("make fixture private");
        }
        let recovered = ShareJournal::open(&path).expect("torn tail is recoverable");
        assert_eq!(
            fs::metadata(&path).expect("journal metadata").len(),
            0,
            "unterminated tail must be truncated before future appends"
        );
        drop(recovered);
    }

    #[test]
    fn poisoned_journal_rejects_every_future_append() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let journal = ShareJournal::open(&path).expect("new private journal");
        let mut state = journal
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.poisoned = true;
        let original_length = state.bytes_written;
        assert!(append_synced_journal_record(&mut state, &path, b"{}\n").is_err());
        assert_eq!(state.bytes_written, original_length);
        assert_eq!(fs::metadata(&path).expect("journal metadata").len(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn journal_rejects_writable_parent_and_live_path_replacement() {
        use std::os::unix::fs::PermissionsExt;

        let writable_directory = tempdir().expect("temporary directory");
        fs::set_permissions(writable_directory.path(), fs::Permissions::from_mode(0o770))
            .expect("make parent group-writable");
        let unsafe_path = writable_directory.path().join("unsafe.jsonl");
        assert!(
            ShareJournal::open(&unsafe_path).is_err(),
            "a group-writable parent must be rejected"
        );

        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let displaced_path = directory.path().join("displaced.jsonl");
        let journal = ShareJournal::open(&path).expect("new private journal");
        fs::rename(&path, &displaced_path).expect("move locked journal inode");
        fs::write(&path, []).expect("replace journal pathname");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))
            .expect("make replacement private");

        let mut state = journal
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert!(
            append_synced_journal_record(&mut state, &path, b"{}\n").is_err(),
            "an append must never ACK after the locked pathname is replaced"
        );
        assert!(state.poisoned);
        assert_eq!(
            fs::metadata(&path).expect("replacement metadata").len(),
            0,
            "the replacement file must not receive an ACKed record"
        );
    }

    #[cfg(unix)]
    #[test]
    fn journal_rejects_symbolic_links_and_non_regular_files() {
        use std::os::unix::{fs::symlink, fs::PermissionsExt};

        let directory = tempdir().expect("temporary directory");
        let target = directory.path().join("target.jsonl");
        let link = directory.path().join("shares.jsonl");
        fs::write(&target, []).expect("create journal target");
        fs::set_permissions(&target, fs::Permissions::from_mode(0o600))
            .expect("make target private");
        symlink(&target, &link).expect("create journal symlink");
        assert!(
            ShareJournal::open(&link).is_err(),
            "online replay must reject a symbolic-link journal just like accounting"
        );

        let non_regular = directory.path().join("journal-directory");
        fs::create_dir(&non_regular).expect("create non-regular journal path");
        assert!(ShareJournal::open(&non_regular).is_err());
    }

    #[test]
    fn mutex_poison_prevents_every_future_journal_write() {
        let directory = tempdir().expect("temporary directory");
        let path = directory.path().join("shares.jsonl");
        let journal = ShareJournal::open(&path).expect("new private journal");

        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _state = journal.state.lock().expect("unpoisoned journal mutex");
            panic!("simulate an internal panic while mutating journal state");
        }));
        assert!(panic.is_err());

        let winner = PendingWinner {
            key: WinnerKey {
                share_id: [0x2a; 32],
                chain: WinnerChain::Zcash,
            },
            job_id: "poison-test".to_string(),
            block_hash_display: "00".repeat(32),
            height: 1,
            block_bytes: Vec::new(),
            observed_on_best_chain: false,
            conflicting_witness: false,
        };
        assert!(journal
            .mark_status(&winner, WinnerStatus::Observed)
            .is_err());
        assert!(journal.status().is_err());
        assert_eq!(
            fs::metadata(&path).expect("journal metadata").len(),
            0,
            "mutex poison must never be recovered into a later append"
        );
    }

    #[test]
    fn journal_status_transitions_require_exact_winner_metadata() {
        let directory = tempdir().expect("temporary directory");
        let valid_path = directory.path().join("valid.jsonl");
        let invalid_path = directory.path().join("invalid.jsonl");
        let block = mainnet_block_one();
        let block_bytes = block
            .zcash_serialize_to_vec()
            .expect("genesis block serializes");
        let raw_hash = block.hash().0;
        let display = display_hash(raw_hash);
        let job_id = "91".repeat(32);
        let share_id = journal_share_id(&job_id, raw_hash);
        let outbox = json!({
            "version": JOURNAL_VERSION,
            "record": "winner_outbox",
            "accepted_at": 1,
            "job_id": job_id,
            "share_id": share_id,
            "worker": "account.rig-01",
            "worker_authentication": "exact_credential",
            "parent_hash_le": hex::encode(raw_hash),
            "share_target": "ff".repeat(32),
            "wcash_candidate": false,
            "zcash_candidate": true,
            "wcash_block_hash": "92".repeat(32),
            "wcash_height": 1,
            "zcash_height": 1,
            "zcash_block": hex::encode(block_bytes),
        });
        let observed = json!({
            "version": JOURNAL_VERSION,
            "record": "winner_observed",
            "recorded_at": 2,
            "job_id": "91".repeat(32),
            "share_id": share_id,
            "chain": "zcash",
            "block_hash": display,
            "height": 1,
        });
        let matured = json!({
            "version": JOURNAL_VERSION,
            "record": "winner_matured",
            "recorded_at": 3,
            "job_id": "91".repeat(32),
            "share_id": share_id,
            "chain": "zcash",
            "block_hash": display_hash(raw_hash),
            "height": 1,
        });
        write_journal_records(&valid_path, &[outbox.clone(), observed.clone(), matured]);
        let valid = ShareJournal::open(&valid_path).expect("exact transitions load");
        assert_eq!(valid.status().expect("journal status").pending_zcash, 0);
        drop(valid);

        let forged = json!({
            "version": JOURNAL_VERSION,
            "record": "winner_observed",
            "recorded_at": 2,
            "job_id": "91".repeat(32),
            "share_id": share_id,
            "chain": "zcash",
            "block_hash": "ff".repeat(32),
            "height": 1,
        });
        write_journal_records(&invalid_path, &[outbox.clone(), forged]);
        assert!(
            ShareJournal::open(&invalid_path).is_err(),
            "a status line cannot discard or mutate a different winner"
        );

        let malformed_statuses = vec![
            {
                let mut status = observed.clone();
                status.as_object_mut().unwrap().remove("recorded_at");
                status
            },
            {
                let mut status = observed.clone();
                status["recorded_at"] = json!(0);
                status
            },
            {
                let mut status = observed.clone();
                status["accepted_at"] = json!(1);
                status
            },
            {
                let mut status = observed.clone();
                status["worker"] = json!("account.rig-01");
                status
            },
            {
                let mut status = observed.clone();
                status["block_hash"] = json!(display.to_ascii_uppercase());
                status
            },
            {
                let mut status = observed.clone();
                status["height"] = json!(0);
                status
            },
            {
                let mut status = observed.clone();
                status["wcash_candidate"] = json!(false);
                status
            },
        ];
        for (index, status) in malformed_statuses.into_iter().enumerate() {
            let path = directory
                .path()
                .join(format!("malformed-status-{index}.jsonl"));
            write_journal_records(&path, &[outbox.clone(), status]);
            assert!(
                ShareJournal::open(&path).is_err(),
                "malformed status fixture {index} must fail online replay"
            );
        }
    }

    fn write_journal_records(path: &Path, records: &[serde_json::Value]) {
        let mut options = OpenOptions::new();
        options.create(true).truncate(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path).expect("create journal fixture");
        for record in records {
            serde_json::to_writer(&mut file, record).expect("encode record");
            file.write_all(b"\n").expect("terminate record");
        }
        file.sync_data().expect("persist fixture");
    }
}
