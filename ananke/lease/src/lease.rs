use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use object_store::ObjectStore;
use object_store::path::Path;
use serde_json::Value;
use slatedb_txn_obj::{
    MonotonicId, SimpleTransactionalObject, TransactionalObject, TransactionalObjectError,
    TransactionalStorageProtocol,
};

use crate::clock::Clock;
use crate::record::{Record, RecordCodec, token_hex};
use crate::single::SingleObjectProtocol;

/// The storage a lease lives in.
pub type LeaseStore = Arc<dyn TransactionalStorageProtocol<Record, MonotonicId>>;

/// A lease kept in the object at `path`.
pub fn object_store_lease(store: Arc<dyn ObjectStore>, path: Path) -> LeaseStore {
    Arc::new(SingleObjectProtocol::new(
        store,
        path,
        Box::new(RecordCodec),
    ))
}

/// A lease's timing.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// How long a holder acts after sending its last successful write, by its own clock.
    pub lease: Duration,
    /// How much longer than `lease` another process watches an unchanged lease before it takes
    /// it, for clocks that run at different rates.
    pub margin: Duration,
}

impl Config {
    /// How long a lease must stay unchanged, by the watcher's clock, before the watcher takes it.
    pub fn stale_after(&self) -> Duration {
        self.lease + self.margin
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("lease store: {0}")]
    Store(#[from] TransactionalObjectError),
    #[error("another process took the lease")]
    Lost,
}

/// A lease another process holds.
#[derive(Clone, Debug)]
pub struct Held {
    pub payload: Value,
    /// Whether the lease changed since the watch first read it: its holder renewed it, so the
    /// holder was alive while the watch looked.
    pub renewed: bool,
    /// How long until the watch takes the lease, if the lease does not change before then.
    pub expires_in: Duration,
}

/// What a process that wants the lease has seen of it, kept from one attempt to the next.
#[derive(Debug, Default)]
pub struct Watch {
    /// The version of the held lease that this watch read first.
    first: Option<MonotonicId>,
    /// The version read last, and the time, by the watcher's clock, of the first read that found it.
    seen: Option<(MonotonicId, Duration)>,
}

impl Watch {
    /// Takes the lease if nobody holds it (it does not exist, or its holder released it), or if
    /// this watch has found the same version of it for [`Config::stale_after`] by `clock`.
    /// `token` identifies this process in the lease; give every process a different one.
    /// `payload` computes the payload to store from the previous payload, if any.
    pub async fn try_acquire(
        &mut self,
        store: &LeaseStore,
        clock: &dyn Clock,
        config: Config,
        token: u128,
        payload: impl Fn(Option<&Value>) -> Value,
    ) -> Result<Result<Holder, Held>, Error> {
        loop {
            let object = SimpleTransactionalObject::try_load(store.clone()).await?;
            // Read after the lease: the version was in place by this time.
            let now = clock.now();
            let stale = match (&object, self.seen) {
                (Some(object), Some((id, since))) => {
                    object.id() == id && now >= since + config.stale_after()
                }
                _ => false,
            };
            match take(store, object, stale, clock, config, token, &payload).await? {
                Attempt::Taken(holder) => {
                    *self = Watch::default();
                    return Ok(Ok(holder));
                }
                Attempt::Held(payload, id) => {
                    let since = match self.seen {
                        Some((seen, since)) if seen == id => since,
                        _ => now,
                    };
                    self.seen = Some((id, since));
                    let first = *self.first.get_or_insert(id);
                    return Ok(Err(Held {
                        payload,
                        renewed: first != id,
                        expires_in: (since + config.stale_after()).saturating_sub(now),
                    }));
                }
                Attempt::Changed => self.seen = None,
            }
        }
    }
}

/// Takes the lease if nobody holds it: it does not exist, or its holder released it.
pub async fn try_acquire(
    store: &LeaseStore,
    clock: &dyn Clock,
    config: Config,
    token: u128,
    payload: impl Fn(Option<&Value>) -> Value,
) -> Result<Result<Holder, Held>, Error> {
    Watch::default()
        .try_acquire(store, clock, config, token, payload)
        .await
}

/// Takes the lease, waiting while another process holds it, with a [`Watch`] that reads the lease
/// at least every `poll`, so that a release is noticed. `sleep` waits for the given time.
pub async fn acquire<W: Future<Output = ()>>(
    store: &LeaseStore,
    clock: &dyn Clock,
    config: Config,
    token: u128,
    poll: Duration,
    payload: impl Fn(Option<&Value>) -> Value,
    sleep: impl Fn(Duration) -> W,
) -> Result<Holder, Error> {
    let mut watch = Watch::default();
    loop {
        match watch
            .try_acquire(store, clock, config, token, &payload)
            .await?
        {
            Ok(holder) => return Ok(holder),
            Err(held) => sleep(held.expires_in.min(poll)).await,
        }
    }
}

enum Attempt {
    Taken(Holder),
    Held(Value, MonotonicId),
    /// The lease changed between the read and the write.
    Changed,
}

/// Takes the lease read as `object` when nobody holds it or when `stale`, with a write that names
/// the version read.
async fn take(
    store: &LeaseStore,
    object: Option<SimpleTransactionalObject<Record, MonotonicId>>,
    stale: bool,
    clock: &dyn Clock,
    config: Config,
    token: u128,
    payload: &impl Fn(Option<&Value>) -> Value,
) -> Result<Attempt, Error> {
    let holder = token_hex(token);
    let Some(mut object) = object else {
        let record = Record {
            holder,
            epoch: 1,
            held: true,
            payload: payload(None),
        };
        let sent = clock.now();
        return match SimpleTransactionalObject::init(store.clone(), record).await {
            Ok(object) => Ok(Attempt::Taken(Holder::new(object, config, sent))),
            Err(TransactionalObjectError::ObjectVersionExists) => Ok(Attempt::Changed),
            Err(e) => Err(e.into()),
        };
    };
    let current = object.object();
    if current.held && !stale {
        return Ok(Attempt::Held(current.payload.clone(), object.id()));
    }
    let mut dirty = object.prepare_dirty()?;
    dirty.value = Record {
        holder,
        epoch: current.epoch + 1,
        held: true,
        payload: payload(Some(&current.payload)),
    };
    let sent = clock.now();
    match object.update(dirty).await {
        Ok(()) => Ok(Attempt::Taken(Holder::new(object, config, sent))),
        Err(TransactionalObjectError::ObjectVersionExists) => Ok(Attempt::Changed),
        Err(e) => Err(e.into()),
    }
}

/// The lease, held by this process.
pub struct Holder {
    object: SimpleTransactionalObject<Record, MonotonicId>,
    pub(crate) config: Config,
    holder: String,
    epoch: u64,
    pub(crate) valid_until: Duration,
}

impl fmt::Debug for Holder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Holder")
            .field("holder", &self.holder)
            .field("epoch", &self.epoch)
            .field("valid_until", &self.valid_until)
            .finish_non_exhaustive()
    }
}

impl Holder {
    fn new(
        object: SimpleTransactionalObject<Record, MonotonicId>,
        config: Config,
        sent: Duration,
    ) -> Self {
        let record = object.object();
        Self {
            holder: record.holder.clone(),
            epoch: record.epoch,
            object,
            config,
            valid_until: sent + config.lease,
        }
    }

    /// The epoch this acquisition stored. Later acquisitions store larger epochs.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn payload(&self) -> &Value {
        &self.object.object().payload
    }

    /// The end of the lease, by the clock this holder took and renewed it with.
    pub fn valid_until(&self) -> Duration {
        self.valid_until
    }

    /// Writes a new version of the lease. On success the lease lasts [`Config::lease`] from just
    /// before the write was sent. Returns [`Error::Lost`] when another process took the lease.
    pub async fn renew(&mut self, clock: &dyn Clock) -> Result<(), Error> {
        loop {
            if !self.owns() {
                return Err(Error::Lost);
            }
            let dirty = self.object.prepare_dirty()?;
            let sent = clock.now();
            match self.object.update(dirty).await {
                Ok(()) => {
                    self.valid_until = sent + self.config.lease;
                    return Ok(());
                }
                Err(TransactionalObjectError::ObjectVersionExists) => {
                    self.object.refresh().await?;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Whether the lease as last read names this holder. After a refused write it still does only
    /// when an earlier write of this holder took effect and its reply was lost: the lease then
    /// stays as long as before, and the next write names the version read. Once it names another
    /// holder, this holder writes nothing more.
    fn owns(&self) -> bool {
        let current = self.object.object();
        current.holder == self.holder && current.epoch == self.epoch
    }

    /// Returns once a request sent now that takes effect within `effect` takes effect before the
    /// lease ends, renewing the lease as needed. Nothing may be awaited between this call and
    /// sending the request.
    pub async fn ensure(&mut self, clock: &dyn Clock, effect: Duration) -> Result<(), Error> {
        assert!(
            effect < self.config.lease,
            "a request must take effect within the lease: {effect:?} against {:?}",
            self.config.lease
        );
        while clock.now() + effect >= self.valid_until {
            self.renew(clock).await?;
        }
        Ok(())
    }

    /// Marks the lease released, so that the next process takes it without waiting. Call it only
    /// when no request of this holder can still take effect. Releasing a lease another process
    /// took succeeds and changes nothing.
    pub async fn release(mut self) -> Result<(), Error> {
        loop {
            if !self.owns() {
                return Ok(());
            }
            let mut dirty = self.object.prepare_dirty()?;
            dirty.value.held = false;
            match self.object.update(dirty).await {
                Ok(()) => return Ok(()),
                Err(TransactionalObjectError::ObjectVersionExists) => {
                    self.object.refresh().await?;
                }
                Err(e) => return Err(e.into()),
            }
        }
    }
}
