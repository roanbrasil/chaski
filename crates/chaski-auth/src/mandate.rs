//! Cryptographic Agentic Commerce Mandates, Co-Signed Agreements, and Audit Evidence Bundles.
//!
//! Positions Chaski as the **Agentic Broker / Governance Engine** for B2B & M2M commerce:
//! - [`CommerceMandate`]: Ed25519-signed spending & scope mandate issued by an enterprise treasury
//!   (exact integer minor-unit cap `max_amount_minor`, currency, vendor/SKU allowlists, expiry).
//! - [`CommerceAgreement`]: Co-signed canonical agreement (`agreement_id` = SHA-256 over terms)
//!   verified strictly against its authorizing [`CommerceMandate`].
//! - [`EvidenceBundle`]: Tamper-evident legal/fiscal evidence package tying together the
//!   mandate, co-signed agreement, optional HITL approval ID, external rail receipt (`x402`,
//!   `AP2`, `ACP`, Stripe, Pix), and Chaski's `_sys.audit.security` chain head hash.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use ed25519_compact::{KeyPair, PublicKey, Signature};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::{AuthError, AuthResult};

/// Enterprise spending and scope mandate signed in Ed25519 by the issuing organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommerceMandate {
    /// Unique mandate identifier (e.g. `"mnd-0195..."`).
    pub mandate_id: String,
    /// Issuing organization or treasury principal (e.g. `"org:acme-treasury"`).
    pub issuer: String,
    /// Authorized buyer agent subject (e.g. `"agent:buyer-acme"`).
    pub delegate_agent: String,
    /// ISO-4217 currency or stablecoin code (e.g. `"USD"`, `"USDC"`, `"BRL"`).
    pub currency: String,
    /// Maximum authorized spend in integer minor units (e.g. cents: `50_000` = `$500.00`).
    pub max_amount_minor: u64,
    /// Optional allowlist of permitted seller agent subjects (empty = any seller).
    #[serde(default)]
    pub allowed_vendors: Vec<String>,
    /// Optional allowlist of permitted item SKUs (empty = any SKU).
    #[serde(default)]
    pub allowed_skus: Vec<String>,
    /// Expiration timestamp in nanoseconds since Unix epoch.
    pub expires_at_ns: i64,
    /// Base64-encoded Ed25519 public key of `issuer`.
    pub issuer_public_key_b64: String,
    /// Base64-encoded Ed25519 signature over [`CommerceMandate::canonical_bytes`].
    pub signature_b64: String,
}

impl CommerceMandate {
    /// Deterministic byte representation signed by `issuer`.
    #[must_use]
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut h = Sha256::new();
        h.update(b"chaski.commerce.mandate.v1|");
        h.update(self.mandate_id.as_bytes());
        h.update(b"|");
        h.update(self.issuer.as_bytes());
        h.update(b"|");
        h.update(self.delegate_agent.as_bytes());
        h.update(b"|");
        h.update(self.currency.as_bytes());
        h.update(b"|");
        h.update(self.max_amount_minor.to_le_bytes());
        h.update(b"|");
        for v in &self.allowed_vendors {
            h.update(v.as_bytes());
            h.update(b",");
        }
        h.update(b"|");
        for s in &self.allowed_skus {
            h.update(s.as_bytes());
            h.update(b",");
        }
        h.update(b"|");
        h.update(self.expires_at_ns.to_le_bytes());
        h.finalize().to_vec()
    }

    /// Signs this mandate using `issuer_keypair`, populating `issuer_public_key_b64` and `signature_b64`.
    pub fn sign(&mut self, issuer_keypair: &KeyPair) {
        self.issuer_public_key_b64 = B64.encode(issuer_keypair.pk.as_ref());
        let msg = self.canonical_bytes();
        let sig = issuer_keypair.sk.sign(msg, None);
        self.signature_b64 = B64.encode(sig.as_ref());
    }
}

/// Co-signed commercial agreement produced at the end of A2A negotiation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommerceAgreement {
    /// Deterministic agreement ID (`"agr-<sha256_prefix>"`) computed from canonical terms.
    pub agreement_id: String,
    /// Originating RFQ identifier.
    pub rfq_id: String,
    /// Mandate ID authorizing the buyer agent.
    pub mandate_id: String,
    /// Buyer agent subject.
    pub buyer_agent: String,
    /// Seller agent subject.
    pub seller_agent: String,
    /// Negotiated item SKU.
    pub item_sku: String,
    /// Negotiated quantity.
    pub quantity: u64,
    /// Currency / stablecoin code.
    pub currency: String,
    /// Total negotiated amount in integer minor units (e.g. cents).
    pub total_amount_minor: u64,
    /// Delivery SLA in hours.
    pub sla_hours: u32,
    /// Optional HITL approval ID when threshold escalation was triggered.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hitl_approval_id: Option<String>,
    /// Base64-encoded Ed25519 signature by `buyer_agent` over `agreement_id`.
    pub buyer_signature_b64: String,
    /// Base64-encoded Ed25519 signature by `seller_agent` over `agreement_id`.
    pub seller_signature_b64: String,
}

impl CommerceAgreement {
    /// Computes the deterministic SHA-256 `agreement_id` over the negotiated commercial terms.
    #[must_use]
    pub fn compute_agreement_id(&self) -> String {
        let mut h = Sha256::new();
        h.update(b"chaski.commerce.agreement.v1|");
        h.update(self.rfq_id.as_bytes());
        h.update(b"|");
        h.update(self.mandate_id.as_bytes());
        h.update(b"|");
        h.update(self.buyer_agent.as_bytes());
        h.update(b"|");
        h.update(self.seller_agent.as_bytes());
        h.update(b"|");
        h.update(self.item_sku.as_bytes());
        h.update(b"|");
        h.update(self.quantity.to_le_bytes());
        h.update(b"|");
        h.update(self.currency.as_bytes());
        h.update(b"|");
        h.update(self.total_amount_minor.to_le_bytes());
        h.update(b"|");
        h.update(self.sla_hours.to_le_bytes());
        let digest = h.finalize();
        let mut hex = String::with_capacity(28);
        hex.push_str("agr-");
        for b in &digest[..12] {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
        }
        hex
    }

    /// Seals `agreement_id` and attaches buyer + seller Ed25519 co-signatures.
    pub fn cosign(&mut self, buyer_kp: &KeyPair, seller_kp: &KeyPair) {
        self.agreement_id = self.compute_agreement_id();
        let buyer_sig = buyer_kp.sk.sign(self.agreement_id.as_bytes(), None);
        let seller_sig = seller_kp.sk.sign(self.agreement_id.as_bytes(), None);
        self.buyer_signature_b64 = B64.encode(buyer_sig.as_ref());
        self.seller_signature_b64 = B64.encode(seller_sig.as_ref());
    }
}

/// Self-verifying legal/fiscal evidence package tying agreement, mandate, rail receipt, and audit tip.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceBundle {
    /// Authorizing signed mandate.
    pub mandate: CommerceMandate,
    /// Co-signed commercial agreement.
    pub agreement: CommerceAgreement,
    /// External payment rail settlement receipt (e.g. `x402`, `AP2`, `ACP`, Stripe, Pix).
    pub rail_receipt: serde_json::Value,
    /// Head SHA-256 hash of Chaski's `_sys.audit.security` chain at settlement time.
    pub audit_head_hash: String,
    /// SHA-256 hex digest over the entire canonical bundle.
    pub bundle_sha256: String,
}

impl EvidenceBundle {
    /// Builds a tamper-evident [`EvidenceBundle`] with a computed `bundle_sha256`.
    ///
    /// # Errors
    /// Returns [`AuthError::Json`] if canonical serialization fails.
    pub fn build(
        mandate: CommerceMandate,
        agreement: CommerceAgreement,
        rail_receipt: serde_json::Value,
        audit_head_hash: String,
    ) -> AuthResult<Self> {
        let mut bundle = Self {
            mandate,
            agreement,
            rail_receipt,
            audit_head_hash,
            bundle_sha256: String::new(),
        };
        bundle.bundle_sha256 = bundle.compute_bundle_sha256()?;
        Ok(bundle)
    }

    /// Computes the canonical SHA-256 hex digest over this bundle's contents.
    ///
    /// # Errors
    /// Returns [`AuthError::Json`] if serialization fails.
    pub fn compute_bundle_sha256(&self) -> AuthResult<String> {
        let mut h = Sha256::new();
        h.update(b"chaski.commerce.evidence.v1|");
        h.update(serde_json::to_vec(&self.mandate)?);
        h.update(b"|");
        h.update(serde_json::to_vec(&self.agreement)?);
        h.update(b"|");
        h.update(serde_json::to_vec(&self.rail_receipt)?);
        h.update(b"|");
        h.update(self.audit_head_hash.as_bytes());
        let digest = h.finalize();
        let mut hex = String::with_capacity(64);
        for b in digest {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
        }
        Ok(hex)
    }

    /// Verifies that `bundle_sha256` matches the bundle's contents.
    ///
    /// # Errors
    /// Returns [`AuthError::InvalidCredential`] if tampered.
    pub fn verify_integrity(&self) -> AuthResult<()> {
        let expected = self.compute_bundle_sha256()?;
        if self.bundle_sha256 != expected {
            return Err(AuthError::InvalidCredential(
                "evidence bundle SHA-256 mismatch (tampered)".to_owned(),
            ));
        }
        Ok(())
    }
}

fn decode_pk(b64: &str, label: &str) -> AuthResult<PublicKey> {
    let raw = B64.decode(b64).map_err(|e| {
        AuthError::InvalidCredential(format!("invalid {label} public key b64: {e}"))
    })?;
    PublicKey::from_slice(&raw)
        .map_err(|e| AuthError::InvalidCredential(format!("invalid {label} public key: {e}")))
}

fn decode_sig(b64: &str, label: &str) -> AuthResult<Signature> {
    let raw = B64
        .decode(b64)
        .map_err(|e| AuthError::InvalidCredential(format!("invalid {label} signature b64: {e}")))?;
    Signature::from_slice(&raw)
        .map_err(|e| AuthError::InvalidCredential(format!("invalid {label} signature: {e}")))
}

/// Verifies a [`CommerceMandate`]'s Ed25519 signature and expiration timestamp.
///
/// # Errors
/// Returns [`AuthError::Expired`] if expired or [`AuthError::InvalidCredential`] if signature fails.
pub fn verify_mandate(mandate: &CommerceMandate, now_ns: i64) -> AuthResult<()> {
    if mandate.expires_at_ns <= now_ns {
        return Err(AuthError::Expired(format!(
            "commerce mandate '{}' expired at {}",
            mandate.mandate_id, mandate.expires_at_ns
        )));
    }
    let pk = decode_pk(&mandate.issuer_public_key_b64, "mandate issuer")?;
    let sig = decode_sig(&mandate.signature_b64, "mandate")?;
    pk.verify(mandate.canonical_bytes(), &sig).map_err(|_| {
        AuthError::InvalidCredential(format!(
            "mandate '{}' Ed25519 signature verification failed",
            mandate.mandate_id
        ))
    })
}

/// Verifies a co-signed [`CommerceAgreement`] strictly against its [`CommerceMandate`] and
/// both parties' Ed25519 public keys.
///
/// # Errors
/// Returns [`AuthError`] on expired mandate, budget cap overrun, currency/vendor/SKU violation,
/// tampered `agreement_id`, or invalid buyer/seller Ed25519 co-signatures.
pub fn verify_agreement_against_mandate(
    agreement: &CommerceAgreement,
    mandate: &CommerceMandate,
    buyer_public_key_b64: &str,
    seller_public_key_b64: &str,
    now_ns: i64,
) -> AuthResult<()> {
    verify_mandate(mandate, now_ns)?;

    if agreement.mandate_id != mandate.mandate_id {
        return Err(AuthError::Forbidden(format!(
            "agreement mandate_id '{}' does not match mandate '{}'",
            agreement.mandate_id, mandate.mandate_id
        )));
    }
    if agreement.buyer_agent != mandate.delegate_agent {
        return Err(AuthError::Forbidden(format!(
            "buyer '{}' is not the delegated agent '{}' for mandate '{}'",
            agreement.buyer_agent, mandate.delegate_agent, mandate.mandate_id
        )));
    }
    if agreement.currency != mandate.currency {
        return Err(AuthError::Forbidden(format!(
            "agreement currency '{}' violates mandate currency '{}'",
            agreement.currency, mandate.currency
        )));
    }
    if agreement.total_amount_minor > mandate.max_amount_minor {
        return Err(AuthError::Forbidden(format!(
            "agreement total {} exceeds mandate cap {} ({})",
            agreement.total_amount_minor, mandate.max_amount_minor, mandate.currency
        )));
    }
    if !mandate.allowed_vendors.is_empty()
        && !mandate
            .allowed_vendors
            .iter()
            .any(|v| v == &agreement.seller_agent)
    {
        return Err(AuthError::Forbidden(format!(
            "seller '{}' is not in mandate '{}' allowed_vendors",
            agreement.seller_agent, mandate.mandate_id
        )));
    }
    if !mandate.allowed_skus.is_empty()
        && !mandate
            .allowed_skus
            .iter()
            .any(|s| s == &agreement.item_sku)
    {
        return Err(AuthError::Forbidden(format!(
            "sku '{}' is not in mandate '{}' allowed_skus",
            agreement.item_sku, mandate.mandate_id
        )));
    }

    let expected_id = agreement.compute_agreement_id();
    if agreement.agreement_id != expected_id {
        return Err(AuthError::InvalidCredential(format!(
            "agreement_id mismatch: expected '{expected_id}', got '{}' (terms tampered)",
            agreement.agreement_id
        )));
    }

    let buyer_pk = decode_pk(buyer_public_key_b64, "buyer")?;
    let buyer_sig = decode_sig(&agreement.buyer_signature_b64, "buyer")?;
    buyer_pk
        .verify(agreement.agreement_id.as_bytes(), &buyer_sig)
        .map_err(|_| {
            AuthError::InvalidCredential("buyer Ed25519 co-signature invalid".to_owned())
        })?;

    let seller_pk = decode_pk(seller_public_key_b64, "seller")?;
    let seller_sig = decode_sig(&agreement.seller_signature_b64, "seller")?;
    seller_pk
        .verify(agreement.agreement_id.as_bytes(), &seller_sig)
        .map_err(|_| {
            AuthError::InvalidCredential("seller Ed25519 co-signature invalid".to_owned())
        })?;

    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ed25519_compact::Seed;
    use serde_json::json;

    fn kp(byte: u8) -> KeyPair {
        KeyPair::from_seed(Seed::new([byte; 32]))
    }

    fn fixture() -> (
        KeyPair,
        KeyPair,
        KeyPair,
        CommerceMandate,
        CommerceAgreement,
    ) {
        let treasury = kp(1);
        let buyer = kp(2);
        let seller = kp(3);

        let mut mandate = CommerceMandate {
            mandate_id: "mnd-001".to_owned(),
            issuer: "org:acme-treasury".to_owned(),
            delegate_agent: "agent:buyer-acme".to_owned(),
            currency: "USD".to_owned(),
            max_amount_minor: 50_000, // $500.00
            allowed_vendors: vec!["agent:seller-cloud-b".to_owned()],
            allowed_skus: vec!["gpu-h100-hours".to_owned()],
            expires_at_ns: 2_000_000,
            issuer_public_key_b64: String::new(),
            signature_b64: String::new(),
        };
        mandate.sign(&treasury);

        let mut agreement = CommerceAgreement {
            agreement_id: String::new(),
            rfq_id: "rfq-1".to_owned(),
            mandate_id: "mnd-001".to_owned(),
            buyer_agent: "agent:buyer-acme".to_owned(),
            seller_agent: "agent:seller-cloud-b".to_owned(),
            item_sku: "gpu-h100-hours".to_owned(),
            quantity: 100,
            currency: "USD".to_owned(),
            total_amount_minor: 21_500, // $215.00
            sla_hours: 12,
            hitl_approval_id: None,
            buyer_signature_b64: String::new(),
            seller_signature_b64: String::new(),
        };
        agreement.cosign(&buyer, &seller);

        (treasury, buyer, seller, mandate, agreement)
    }

    #[test]
    fn valid_mandate_agreement_and_evidence_bundle_pass() {
        let (_, buyer, seller, mandate, agreement) = fixture();
        let buyer_pk = B64.encode(buyer.pk.as_ref());
        let seller_pk = B64.encode(seller.pk.as_ref());

        verify_agreement_against_mandate(&agreement, &mandate, &buyer_pk, &seller_pk, 1_000_000)
            .expect("valid agreement");

        let mut bundle = EvidenceBundle::build(
            mandate,
            agreement,
            json!({ "rail": "x402-usdc", "tx_hash": "0xabc123" }),
            "deadbeef".to_owned(),
        )
        .expect("build bundle");
        bundle.verify_integrity().expect("bundle intact");

        // Tampering with receipt breaks bundle hash
        bundle.rail_receipt = json!({ "rail": "x402-usdc", "tx_hash": "0xforged" });
        assert!(bundle.verify_integrity().is_err());
    }

    #[test]
    fn rejects_amount_above_mandate_cap() {
        let (_, buyer, seller, mandate, mut agreement) = fixture();
        agreement.total_amount_minor = 50_001;
        agreement.cosign(&buyer, &seller);
        let err = verify_agreement_against_mandate(
            &agreement,
            &mandate,
            &B64.encode(buyer.pk.as_ref()),
            &B64.encode(seller.pk.as_ref()),
            1_000_000,
        )
        .expect_err("should reject over-cap");
        assert!(matches!(err, AuthError::Forbidden(_)));
    }

    #[test]
    fn rejects_unlisted_vendor_and_expired_mandate() {
        let (_, buyer, seller, mandate, mut agreement) = fixture();
        let buyer_pk = B64.encode(buyer.pk.as_ref());
        let seller_pk = B64.encode(seller.pk.as_ref());

        // Expired mandate
        let exp = verify_agreement_against_mandate(
            &agreement, &mandate, &buyer_pk, &seller_pk, 2_000_000,
        )
        .expect_err("expired");
        assert!(matches!(exp, AuthError::Expired(_)));

        // Unlisted vendor
        agreement.seller_agent = "agent:rogue-vendor".to_owned();
        agreement.cosign(&buyer, &seller);
        let vend = verify_agreement_against_mandate(
            &agreement, &mandate, &buyer_pk, &seller_pk, 1_000_000,
        )
        .expect_err("vendor blocked");
        assert!(matches!(vend, AuthError::Forbidden(_)));
    }

    #[test]
    fn rejects_post_signature_price_tampering_and_forged_seller_sig() {
        let (_, buyer, seller, mandate, mut agreement) = fixture();
        let buyer_pk = B64.encode(buyer.pk.as_ref());
        let seller_pk = B64.encode(seller.pk.as_ref());

        // Mutate price after co-signing
        let mut tampered = agreement.clone();
        tampered.total_amount_minor = 100;
        assert!(
            verify_agreement_against_mandate(&tampered, &mandate, &buyer_pk, &seller_pk, 1_000_000)
                .is_err()
        );

        // Forged seller signature (signed by wrong key)
        let attacker = kp(99);
        agreement.cosign(&buyer, &attacker);
        assert!(
            verify_agreement_against_mandate(
                &agreement, &mandate, &buyer_pk, &seller_pk, 1_000_000
            )
            .is_err()
        );
    }
}
