use std::sync::Arc;

use crate::compression::AsyncReader;

pub trait Crypter: Send + Sync + std::fmt::Debug {
    fn name(&self) -> &'static str;
    /// Wrap a plaintext reader to yield ciphertext
    fn encrypt_reader(&self, plain: AsyncReader) -> AsyncReader;
    /// Wrap a ciphertext reader to yield plaintext
    fn decrypt_reader(&self, cipher: AsyncReader) -> AsyncReader;
}

pub type DynCrypter = Arc<dyn Crypter>;
