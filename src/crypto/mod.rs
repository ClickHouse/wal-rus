//! Encryption layer between compression and storage
//!
//! Pipeline order matches wal-g:
//!   push:  raw → compress → encrypt → storage
//!   fetch: storage → decrypt → decompress → consumer
//!
//! Sentinel/metadata JSON paths bypass this layer (matches wal-g `UploadDto`,
//! which short-circuits the compress+encrypt pipeline). Only WAL segments and
//! basebackup tar parts pass through encryption.
//!
//! # OpenPGP intentionally not supported
//!
//! wal-g supports both libsodium (XChaCha20-Poly1305 secretstream) and OpenPGP
//! (`WALG_PGP_KEY` / `_PATH` / `_PASSPHRASE`). walrus ships libsodium only,
//! by design:
//!
//! - The pure-Rust OpenPGP options (`pgp` aka rPGP) pull a heavy dependency
//!   tree (RSA / DSA / ECDSA / curve25519 / bzip2 / armor parser / dozens of
//!   transitive crates) for a feature whose threat model is already covered
//!   by libsodium's symmetric AEAD. The async wrapper crate `pgp-lib` is
//!   buffer-based (no streaming), which forces full backups into memory.
//! - libsodium round-trips against wal-g's libsodium output byte-for-byte
//!   (`crypto_secretstream_xchacha20poly1305`, 8 KiB chunks, 24-byte header),
//!   so a deployment migrating between the tools picks libsodium and the
//!   migration is symmetric.
//! - OpenPGP's value-add over libsodium in wal-g is multi-recipient key
//!   distribution, which our target deployment (single-tenant on-prem PG)
//!   doesn't need.
//!
//! A user with a wal-g bucket that's *already* encrypted with OpenPGP must
//! re-encrypt to libsodium before switching to walrus (or stay on wal-g).
//! `WALG_PGP_*` env vars are detected and produce a hard error directing the
//! user here rather than silently writing plaintext — see [`forbid_pgp`]

use anyhow::{Result, bail};

mod crypter;
pub use crypter::{Crypter, DynCrypter};

#[cfg(feature = "libsodium")]
pub mod libsodium;

/// Build a crypter from config. Returns Ok(None) when no crypto vars are set
pub fn resolve(vars: &crate::config::Vars) -> Result<Option<DynCrypter>> {
    forbid_pgp(vars)?;
    #[cfg(feature = "libsodium")]
    {
        libsodium::resolve(vars)
    }
    #[cfg(not(feature = "libsodium"))]
    {
        // A configured key with no way to honor it must not degrade to
        // plaintext writes
        if vars.get("WALG_LIBSODIUM_KEY").is_some() || vars.get("WALG_LIBSODIUM_KEY_PATH").is_some()
        {
            bail!("WALG_LIBSODIUM_KEY requires walrus built with the `libsodium` feature");
        }
        Ok(None)
    }
}

/// Hard-error if any `WALG_PGP_*` setting is present. Silently writing plaintext
/// when the operator believes they configured encryption would be unsafe; the
/// error directs them to libsodium (or wal-g) explicitly
pub fn forbid_pgp(vars: &crate::config::Vars) -> Result<()> {
    const PGP_VARS: &[&str] = &[
        "WALG_PGP_KEY",
        "WALG_PGP_KEY_PATH",
        "WALG_PGP_KEY_PASSPHRASE",
    ];
    let set: Vec<&str> = PGP_VARS
        .iter()
        .copied()
        .filter(|v| vars.contains(v))
        .collect();
    if !set.is_empty() {
        bail!(
            "OpenPGP encryption is not supported by walrus ({set:?} set). \
             Use WALG_LIBSODIUM_KEY / _KEY_PATH instead, or run wal-g for the \
             PGP-encrypted bucket. See src/crypto/mod.rs for rationale."
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(not(feature = "libsodium"))]
    #[test]
    fn libsodium_key_without_feature_is_error() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "WALG_LIBSODIUM_KEY=k\n").unwrap();
        let vars = crate::config::Vars::load(file.path()).unwrap();
        let err = resolve(&vars).err().unwrap();
        assert!(err.to_string().contains("`libsodium` feature"), "{err}");
    }

    #[test]
    fn pgp_key_is_rejected() {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), "WALG_PGP_KEY=...\n").unwrap();
        let vars = crate::config::Vars::load(file.path()).unwrap();
        assert!(
            forbid_pgp(&vars).is_err(),
            "WALG_PGP_KEY must surface as a hard error"
        );
    }
}
