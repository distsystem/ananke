//! A lease on one object in an object store: at most one holder acts at a time.
//!
//! The lease is a `SimpleTransactionalObject` of `slatedb-txn-obj`: every write names the version
//! it replaces, and of two writes that name the same version, at most one succeeds. A holder
//! renews by writing a new version. A process that wants a held lease reads its version, waits
//! [`Config::stale_after`] by its own clock, reads it again, and takes the lease only if the
//! version has not changed, with a write that names that version. A holder judges its lease by
//! its own clock: the lease lasts [`Config::lease`] from just before the holder sent its last
//! successful write, and the holder acts only while it lasts. [`Config::margin`] covers clocks
//! that run at different rates, so that the holder stops before a taker starts.
//!
//! Each acquisition stores an epoch one larger than the one before it. A holder that reads a
//! different epoch or holder token has lost the lease. The store's clock is not used.
//!
//! A [`Watch`] keeps what a process has read of the lease from one attempt to the next, and tells
//! whether the holder renewed the lease while it watched.
//!
//! The crate needs no async runtime: waits go through the sleep function the caller passes to
//! [`acquire`]. With the `tokio` feature, [`Holder::keep_renewed`] renews in a background task.

mod clock;
mod lease;
mod record;
#[cfg(feature = "tokio")]
mod renew;
mod single;

#[cfg(target_os = "linux")]
pub use clock::BootClock;
pub use clock::{Clock, ManualClock};
pub use lease::{
    Config, Error, Held, Holder, LeaseStore, Watch, acquire, object_store_lease, try_acquire,
};
pub use record::{Record, RecordCodec};
#[cfg(feature = "tokio")]
pub use renew::{Renewal, RenewalOutcome, Renewed};
pub use single::SingleObjectProtocol;
