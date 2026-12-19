//! Explicit parent transaction domains, independent of parser capabilities.

use crate::AuxPowError;

/// Consensus rules for the parent coinbase carried by a Wcash AuxPoW proof.
///
/// Parsing support does not authorize a new parent domain. Callers must select
/// the rules for the candidate Wcash block independently from the external
/// parent-chain tip. Adding a variant requires a separately reviewed Wcash
/// activation policy and proof vectors.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum ParentCoinbaseRules {
    /// The production parent-domain set accepted before NU7 compatibility.
    ///
    /// This includes the existing Wcash transaction domains because the pinned
    /// parent parser already recognizes them. Retaining them preserves existing
    /// proof acceptance; it does not assert Zcash canonical-chain inclusion.
    #[default]
    Legacy,
    /// The unchanged legacy domains plus the official Zcash NU7 v5/v6 domain.
    ///
    /// This policy requires an explicit Wcash activation selected from the
    /// candidate child block, independently of the live Zcash chain.
    LegacyAndNu7,
    /// The unchanged legacy and NU7 domains plus NU8 v5/v6 parent coinbases.
    ///
    /// The Mainnet recovery candidate selects this policy at fixed child height
    /// 91,922. Promotion requires validating-operator coordination.
    LegacyAndNu7AndNu8,
}

impl ParentCoinbaseRules {
    /// Selects parent rules from a deterministic candidate Wcash height.
    ///
    /// `None` keeps the legacy rules at every height. Contextual callers supply
    /// their network's fixed boundary; this helper does not follow a live tip.
    pub const fn for_candidate_height(
        candidate_height: u32,
        activation_height: Option<u32>,
    ) -> Self {
        match activation_height {
            Some(activation) if candidate_height >= activation => Self::LegacyAndNu7,
            _ => Self::Legacy,
        }
    }

    /// Selects ordered child-height activations, with NU8 disabled by `None`.
    ///
    /// NU8 requires an earlier NU7 boundary; a malformed schedule never
    /// authorizes new work. The original selector retains its NU7 behavior.
    pub const fn for_candidate_height_with_nu8(
        candidate_height: u32,
        nu7_activation_height: Option<u32>,
        nu8_activation_height: Option<u32>,
    ) -> Result<Self, AuxPowError> {
        match (nu7_activation_height, nu8_activation_height) {
            (_, None) => Ok(Self::for_candidate_height(
                candidate_height,
                nu7_activation_height,
            )),
            (Some(nu7), Some(nu8)) if nu7 < nu8 => {
                if candidate_height >= nu8 {
                    Ok(Self::LegacyAndNu7AndNu8)
                } else {
                    Ok(Self::for_candidate_height(candidate_height, Some(nu7)))
                }
            }
            _ => Err(AuxPowError::InvalidParentActivationOrder),
        }
    }

    /// Whether this policy includes the existing official NU7 domain.
    pub const fn supports_nu7(self) -> bool {
        matches!(self, Self::LegacyAndNu7 | Self::LegacyAndNu7AndNu8)
    }

    /// Whether this policy includes canonical NU8 v5/v6 coinbases.
    pub const fn supports_nu8(self) -> bool {
        matches!(self, Self::LegacyAndNu7AndNu8)
    }

    /// Check the exact branch embedded in a canonical v5 or v6 coinbase.
    ///
    /// These literal domains deliberately do not follow an upstream parser's
    /// enum or activation schedule: a dependency update must not silently
    /// expand Wcash consensus. Experimental placeholder domains are excluded.
    #[cfg(any(feature = "zebra", test))]
    pub(crate) fn check_branch(self, branch_id: u32) -> Result<(), AuxPowError> {
        let legacy = matches!(
            branch_id,
            0x0000_0000
                | 0x5ba8_1b19
                | 0x76b8_09bb
                | 0x2bb4_0e60
                | 0xf5b9_230b
                | 0xe9ff_75a6
                | 0xc2d6_d0b4
                | 0xc8e7_1055
                | 0x4dec_4df0
                | 0x5437_f330
                | 0x37a5_165b
                | 0xb3cf_d27e
                | 0x54ba_2bfb
                | 0xd9c6_a7ee
                | 0xc3a6_678a
        );
        let allowed = legacy
            || (self.supports_nu7() && branch_id == 0x7719_0ad9)
            || (self.supports_nu8() && branch_id == 0x42e1_3092);

        if allowed {
            Ok(())
        } else {
            Err(AuxPowError::UnsupportedParentCoinbaseBranch(branch_id))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_rules_retain_every_production_parser_domain() {
        // The frozen production parser's complete set, including the four
        // Wcash domains. This vector must not be derived from that dependency.
        let legacy_domains = [
            0x0000_0000,
            0x5ba8_1b19,
            0x76b8_09bb,
            0x2bb4_0e60,
            0xf5b9_230b,
            0xe9ff_75a6,
            0xc2d6_d0b4,
            0xc8e7_1055,
            0x4dec_4df0,
            0x5437_f330,
            0x37a5_165b,
            0xb3cf_d27e,
            0x54ba_2bfb,
            0xd9c6_a7ee,
            0xc3a6_678a,
        ];

        for branch_id in legacy_domains {
            assert_eq!(ParentCoinbaseRules::Legacy.check_branch(branch_id), Ok(()));
        }
        assert_eq!(ParentCoinbaseRules::default(), ParentCoinbaseRules::Legacy);
    }

    #[test]
    fn legacy_rules_reject_nu7_unknown_and_experimental_domains() {
        for branch_id in [0x7719_0ad9, 0xdead_beef, 0xffff_ffff, 0xffff_fffe] {
            assert_eq!(
                ParentCoinbaseRules::Legacy.check_branch(branch_id),
                Err(AuxPowError::UnsupportedParentCoinbaseBranch(branch_id))
            );
        }
    }

    #[test]
    fn explicit_candidate_height_selects_the_policy_without_external_state() {
        for height in [0, 99, 100, 101, u32::MAX] {
            assert_eq!(
                ParentCoinbaseRules::for_candidate_height(height, None),
                ParentCoinbaseRules::Legacy
            );
        }
        // A configured local Regtest boundary, not a shipped network activation.
        for (height, expected) in [
            (99, ParentCoinbaseRules::Legacy),
            (100, ParentCoinbaseRules::LegacyAndNu7),
            (101, ParentCoinbaseRules::LegacyAndNu7),
            (99, ParentCoinbaseRules::Legacy),
        ] {
            assert_eq!(
                ParentCoinbaseRules::for_candidate_height(height, Some(100)),
                expected
            );
        }
    }

    #[test]
    fn nu7_policy_adds_only_the_official_domain() {
        assert_eq!(
            ParentCoinbaseRules::LegacyAndNu7.check_branch(0x7719_0ad9),
            Ok(())
        );
        for branch in [
            0xdead_beef,
            0xffff_ffff,
            0xffff_fffe,
            0x7719_0ad8,
            0x42e1_3092,
        ] {
            assert_eq!(
                ParentCoinbaseRules::LegacyAndNu7.check_branch(branch),
                Err(AuxPowError::UnsupportedParentCoinbaseBranch(branch))
            );
        }
    }

    #[test]
    fn dormant_nu8_selector_preserves_old_rules_and_exact_boundary() {
        for height in [0, 99, 100, 101, 199, 200, 201, u32::MAX] {
            for nu7 in [None, Some(100)] {
                assert_eq!(
                    ParentCoinbaseRules::for_candidate_height_with_nu8(height, nu7, None),
                    Ok(ParentCoinbaseRules::for_candidate_height(height, nu7)),
                );
            }
        }
        for (height, rules) in [
            (99, ParentCoinbaseRules::Legacy),
            (100, ParentCoinbaseRules::LegacyAndNu7),
            (199, ParentCoinbaseRules::LegacyAndNu7),
            (200, ParentCoinbaseRules::LegacyAndNu7AndNu8),
            (201, ParentCoinbaseRules::LegacyAndNu7AndNu8),
            (199, ParentCoinbaseRules::LegacyAndNu7),
        ] {
            assert_eq!(
                ParentCoinbaseRules::for_candidate_height_with_nu8(height, Some(100), Some(200)),
                Ok(rules),
            );
        }
    }

    #[test]
    fn invalid_activation_order_never_authorizes_work() {
        for schedule in [
            (None, Some(200)),
            (Some(200), Some(200)),
            (Some(201), Some(200)),
        ] {
            for height in [0, 199, 200, 201, u32::MAX] {
                assert_eq!(
                    ParentCoinbaseRules::for_candidate_height_with_nu8(
                        height, schedule.0, schedule.1
                    ),
                    Err(AuxPowError::InvalidParentActivationOrder),
                );
            }
        }
    }

    #[test]
    fn nu8_policy_adds_only_the_official_domain() {
        for branch in [0x7719_0ad9, 0x42e1_3092] {
            assert_eq!(
                ParentCoinbaseRules::LegacyAndNu7AndNu8.check_branch(branch),
                Ok(())
            );
        }
        for branch in [0xdead_beef, 0xffff_ffff, 0xffff_fffe, 0x7719_0ad8] {
            assert_eq!(
                ParentCoinbaseRules::LegacyAndNu7AndNu8.check_branch(branch),
                Err(AuxPowError::UnsupportedParentCoinbaseBranch(branch)),
            );
        }
    }
}
