//! Counter-based randomness (DESIGN §3.1 "Determinism"). A stream name
//! (`market`, `sector/<k>`, `instr/<k>`, `fx`, `universe`, `run/<id>`) and the
//! seed give a ChaCha key; the simulated day and step select the ChaCha stream
//! (nonce). So every draw is a function of `(seed, stream, sim_date, step)`:
//! restarts, replays and thread scheduling never change the output.
//!
//! Value stability holds for a given `Cargo.lock` (rand_chacha/rand_distr versions).

use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use sha2::{Digest, Sha256};

pub type Key = [u8; 32];

/// The ChaCha key of `stream` under `seed`.
pub fn key(seed: u64, stream: &str) -> Key {
    let mut h = Sha256::new();
    h.update(b"ex11/market-sim/v1\0");
    h.update(seed.to_le_bytes());
    h.update(stream.as_bytes());
    h.finalize().into()
}

/// The generator for one simulated step: `day` = days since 1970-01-01, `step` < 2^20.
pub fn at(key: &Key, day: u32, step: u32) -> ChaCha8Rng {
    debug_assert!(step < (1 << 20));
    nth(key, (u64::from(day) << 20) | u64::from(step))
}

/// The generator for the `n`-th item of a stream that isn't indexed by time.
pub fn nth(key: &Key, n: u64) -> ChaCha8Rng {
    let mut rng = ChaCha8Rng::from_seed(*key);
    rng.set_stream(n);
    rng
}

/// A short, stable hex digest of serialisable data (config hashes).
pub fn digest_hex(data: &[u8]) -> String {
    let d = Sha256::digest(data);
    d.iter().take(8).map(|b| format!("{b:02x}")).collect()
}
