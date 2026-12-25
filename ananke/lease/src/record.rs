use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use slatedb_txn_obj::ObjectCodec;

/// What the lease object holds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    /// The token of the process that took the lease, as 32 hex digits.
    pub(crate) holder: String,
    /// One more than the epoch of the acquisition before it.
    pub(crate) epoch: u64,
    /// False once the holder released the lease.
    pub(crate) held: bool,
    pub(crate) payload: Value,
}

/// Encodes a [`Record`] as JSON.
#[derive(Clone, Copy, Debug, Default)]
pub struct RecordCodec;

impl ObjectCodec<Record> for RecordCodec {
    fn encode(&self, value: &Record) -> Bytes {
        Bytes::from(serde_json::to_vec(value).expect("a lease record serializes to JSON"))
    }

    fn decode(&self, bytes: &Bytes) -> Result<Record, Box<dyn std::error::Error + Send + Sync>> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

pub(crate) fn token_hex(token: u128) -> String {
    format!("{token:032x}")
}
