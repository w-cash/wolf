//! Canonical NU8 parent types, isolated from Wcash and its frozen older parsers.
//!
//! Parsing capability never selects a Wcash parent-proof activation. Callers
//! must independently select explicit candidate-child-height rules first.

#![forbid(unsafe_code)]

use std::{fmt, io::Cursor};

pub use zec_parent_nu8_address as address;
pub use zec_parent_nu8_address::ZcashAddress;
pub use zec_parent_nu8_chain as chain;
pub use zec_parent_nu8_protocol::consensus::NetworkType;

mod payout;
pub use payout::recover_coinbase_payout;

/// The official Zcash NU8 consensus branch ID.
pub const NU8_BRANCH_ID: u32 = 0x42e1_3092;
/// The unchanged Wcash AuxPoW parent-coinbase allocation bound.
pub const MAX_PARENT_COINBASE_BYTES: usize = 128 * 1024;

/// A bounded canonical NU8 coinbase failure without private transaction data.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParentError {
    /// The transaction exceeds the parent-coinbase allocation bound.
    CoinbaseTooLarge,
    /// Canonical transaction decoding or encoding failed.
    InvalidCoinbase,
    /// Trailing bytes or a noncanonical round trip were found.
    NonCanonicalCoinbase,
    /// The transaction is not structurally a coinbase transaction.
    NotCoinbase,
    /// AuxPoW v2's supported carrier requires a v5 or v6 coinbase.
    UnsupportedVersion(u32),
    /// The exact embedded branch is not the official NU8 branch.
    UnsupportedBranch(u32),
}

impl fmt::Display for ParentError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CoinbaseTooLarge => formatter.write_str("parent coinbase exceeds its size bound"),
            Self::InvalidCoinbase => formatter.write_str("invalid canonical NU8 parent coinbase"),
            Self::NonCanonicalCoinbase => formatter.write_str("non-canonical NU8 parent coinbase"),
            Self::NotCoinbase => formatter.write_str("parent transaction is not a coinbase"),
            Self::UnsupportedVersion(version) => {
                write!(formatter, "unsupported parent coinbase version {version}")
            }
            Self::UnsupportedBranch(branch) => {
                write!(
                    formatter,
                    "unsupported parent coinbase branch {branch:#010x}"
                )
            }
        }
    }
}

impl std::error::Error for ParentError {}

/// Parses one bounded, exact, canonical NU8 v5/v6 coinbase.
///
/// This uses the pinned official Zebra parser and its structural coinbase/BIP34
/// checks. It computes digests for the exact embedded branch. It does not prove
/// parent-chain inclusion, rewards, proof of work or Wcash policy authorization.
/// V7 coinbases use a different metadata carrier and are deliberately rejected.
pub fn canonical_nu8_coinbase(
    bytes: &[u8],
) -> Result<chain::transaction::Transaction, ParentError> {
    use chain::{
        serialization::{ZcashDeserialize, ZcashSerialize},
        transaction::Transaction,
    };

    if bytes.len() > MAX_PARENT_COINBASE_BYTES {
        return Err(ParentError::CoinbaseTooLarge);
    }
    let version = bytes
        .get(..4)
        .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
        .map(u32::from_le_bytes)
        .ok_or(ParentError::InvalidCoinbase)?
        & 0x7fff_ffff;
    if !matches!(version, 5 | 6) {
        return Err(ParentError::UnsupportedVersion(version));
    }
    let mut cursor = Cursor::new(bytes);
    let transaction =
        Transaction::zcash_deserialize(&mut cursor).map_err(|_| ParentError::InvalidCoinbase)?;
    if cursor.position() != u64::try_from(bytes.len()).map_err(|_| ParentError::InvalidCoinbase)? {
        return Err(ParentError::NonCanonicalCoinbase);
    }
    if !matches!(transaction.version(), 5 | 6) {
        return Err(ParentError::UnsupportedVersion(transaction.version()));
    }
    let branch = u32::from(transaction.consensus_branch_id());
    if branch != NU8_BRANCH_ID {
        return Err(ParentError::UnsupportedBranch(branch));
    }
    if !transaction.is_coinbase() {
        return Err(ParentError::NotCoinbase);
    }
    if transaction
        .zcash_serialize_to_vec()
        .map_err(|_| ParentError::InvalidCoinbase)?
        != bytes
    {
        return Err(ParentError::NonCanonicalCoinbase);
    }
    Ok(transaction)
}

#[cfg(test)]
mod tests;
