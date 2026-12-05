//! Supervised ACP v1 sessions over named local stdio sources.

pub mod acp;
pub mod body;
pub mod launch;
pub mod manager;
pub mod observe;
pub mod peer;
pub mod registry;
pub mod supervisor;

/// Hex-encodes `bytes` fresh random bytes; `None` when the random source fails.
pub fn random_hex(bytes: usize) -> Option<String> {
    let mut buffer = vec![0u8; bytes];
    getrandom::fill(&mut buffer).ok()?;
    Some(buffer.iter().map(|byte| format!("{byte:02x}")).collect())
}
