use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use ananke_lease::{
    Clock, Config, Error, LeaseStore, ManualClock, Record, Watch, acquire, object_store_lease,
    try_acquire,
};
use async_trait::async_trait;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use serde_json::{Value, json};
use slatedb_txn_obj::{MonotonicId, TransactionalObjectError, TransactionalStorageProtocol};

const CONFIG: Config = Config {
    lease: Duration::from_secs(10),
    margin: Duration::from_secs(1),
};

fn lease() -> (Arc<InMemory>, LeaseStore) {
    let mem = Arc::new(InMemory::new());
    let store = object_store_lease(mem.clone(), Path::from("lease"));
    (mem, store)
}

fn null(_: Option<&Value>) -> Value {
    Value::Null
}

/// The lease object's version id and record, as JSON.
async fn stored(mem: &InMemory) -> (u64, Value) {
    let bytes = mem
        .get(&Path::from("lease"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let newline = bytes.iter().position(|&b| b == b'\n').unwrap();
    let id = std::str::from_utf8(&bytes[..newline])
        .unwrap()
        .parse()
        .unwrap();
    (id, serde_json::from_slice(&bytes[newline + 1..]).unwrap())
}

/// A sleep that only moves `clock`.
fn advance(clock: &ManualClock) -> impl Fn(Duration) -> std::future::Ready<()> + '_ {
    move |d| {
        clock.advance(d);
        std::future::ready(())
    }
}

#[tokio::test]
async fn the_first_acquisition_creates_the_lease() {
    let (mem, store) = lease();
    let clock = ManualClock::default();
    let holder = try_acquire(&store, &clock, CONFIG, 7, |_| json!({"a": 1}))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(holder.epoch(), 1);
    assert_eq!(holder.valid_until(), CONFIG.lease);
    let (id, record) = stored(&mem).await;
    assert_eq!(id, 1);
    assert_eq!(record["held"], true);
    assert_eq!(record["holder"], format!("{:032x}", 7));
    assert_eq!(record["payload"], json!({"a": 1}));
}

#[tokio::test]
async fn a_held_lease_is_not_taken_without_waiting() {
    let (_mem, store) = lease();
    let clock = ManualClock::default();
    let _a = try_acquire(&store, &clock, CONFIG, 1, |_| json!("a"))
        .await
        .unwrap()
        .unwrap();
    clock.advance(Duration::from_secs(3600));
    let held = try_acquire(&store, &clock, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(held.payload, json!("a"));
}

#[tokio::test]
async fn a_released_lease_is_taken_at_once() {
    let (mem, store) = lease();
    let clock = ManualClock::default();
    let a = try_acquire(&store, &clock, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    a.release().await.unwrap();
    assert_eq!(stored(&mem).await.1["held"], false);
    let b = try_acquire(&store, &clock, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.epoch(), 2);
}

#[tokio::test]
async fn an_unchanged_lease_is_taken_after_watching_it_for_stale_after() {
    let (mem, store) = lease();
    let (clock_a, clock_b) = (ManualClock::default(), ManualClock::default());
    let mut a = try_acquire(&store, &clock_a, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    let poll = Duration::from_secs(3);
    let b = acquire(&store, &clock_b, CONFIG, 2, poll, null, advance(&clock_b))
        .await
        .unwrap();
    assert!(
        clock_b.now() >= CONFIG.stale_after(),
        "took after {:?}",
        clock_b.now()
    );
    assert_eq!(b.epoch(), 2);
    assert!(matches!(a.renew(&clock_a).await, Err(Error::Lost)));
    a.release().await.unwrap();
    let (_, record) = stored(&mem).await;
    assert_eq!(record["holder"], format!("{:032x}", 2));
    assert_eq!(record["held"], true);
}

#[tokio::test]
async fn a_renewed_lease_is_not_taken() {
    let (_mem, store) = lease();
    let clock_a = Arc::new(ManualClock::default());
    let clock_b = Arc::new(ManualClock::default());
    let a = try_acquire(&store, &*clock_a, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    let a = Arc::new(tokio::sync::Mutex::new(Some(a)));
    let sleeps = Arc::new(AtomicUsize::new(0));
    let sleep = |d: Duration| {
        let (a, sleeps) = (a.clone(), sleeps.clone());
        let (clock_a, clock_b) = (clock_a.clone(), clock_b.clone());
        async move {
            clock_a.advance(d);
            clock_b.advance(d);
            let mut slot = a.lock().await;
            if sleeps.fetch_add(1, Ordering::SeqCst) < 20 {
                slot.as_mut().unwrap().renew(&*clock_a).await.unwrap();
            } else if let Some(holder) = slot.take() {
                holder.release().await.unwrap();
            }
        }
    };
    let poll = Duration::from_secs(3);
    let b = acquire(&store, &*clock_b, CONFIG, 2, poll, null, sleep)
        .await
        .unwrap();
    assert!(
        a.lock().await.is_none(),
        "took the lease before its holder released it"
    );
    assert!(sleeps.load(Ordering::SeqCst) > 20);
    assert_eq!(b.epoch(), 2);
}

#[tokio::test]
async fn a_watch_takes_an_unrenewed_lease_across_attempts() {
    let (_mem, store) = lease();
    let (clock_a, clock_b) = (ManualClock::default(), ManualClock::default());
    let _a = try_acquire(&store, &clock_a, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    let mut watch = Watch::default();
    let held = watch
        .try_acquire(&store, &clock_b, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap_err();
    assert!(!held.renewed);
    assert_eq!(held.expires_in, CONFIG.stale_after());
    clock_b.advance(Duration::from_secs(5));
    let held = watch
        .try_acquire(&store, &clock_b, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        held.expires_in,
        CONFIG.stale_after() - Duration::from_secs(5)
    );
    clock_b.advance(held.expires_in);
    let b = watch
        .try_acquire(&store, &clock_b, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.epoch(), 2);
}

#[tokio::test]
async fn a_watch_sees_its_holder_renew() {
    let (_mem, store) = lease();
    let (clock_a, clock_b) = (ManualClock::default(), ManualClock::default());
    let mut a = try_acquire(&store, &clock_a, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    let mut watch = Watch::default();
    let held = watch
        .try_acquire(&store, &clock_b, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap_err();
    assert!(!held.renewed);
    clock_b.advance(Duration::from_secs(8));
    a.renew(&clock_a).await.unwrap();
    let held = watch
        .try_acquire(&store, &clock_b, CONFIG, 2, null)
        .await
        .unwrap()
        .unwrap_err();
    assert!(held.renewed);
    assert_eq!(
        held.expires_in,
        CONFIG.stale_after(),
        "a renewal restarts the watch"
    );
}

/// Applies every write, and reports the next one as failed after it took effect.
struct LoseReply {
    inner: LeaseStore,
    lose: AtomicBool,
}

#[async_trait]
impl TransactionalStorageProtocol<Record, MonotonicId> for LoseReply {
    async fn write(
        &self,
        current: Option<MonotonicId>,
        value: &Record,
    ) -> Result<MonotonicId, TransactionalObjectError> {
        let id = self.inner.write(current, value).await?;
        if self.lose.swap(false, Ordering::SeqCst) {
            let lost = std::io::Error::other("the reply was lost");
            return Err(TransactionalObjectError::IoError(Arc::new(lost)));
        }
        Ok(id)
    }

    async fn try_read_latest(
        &self,
    ) -> Result<Option<(MonotonicId, Record)>, TransactionalObjectError> {
        self.inner.try_read_latest().await
    }
}

#[tokio::test]
async fn a_renewal_whose_reply_was_lost_is_kept() {
    let (mem, inner) = lease();
    let lossy = Arc::new(LoseReply {
        inner,
        lose: AtomicBool::new(false),
    });
    let store: LeaseStore = lossy.clone();
    let clock = ManualClock::default();
    let mut a = try_acquire(&store, &clock, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    lossy.lose.store(true, Ordering::SeqCst);
    clock.advance(Duration::from_secs(2));
    assert!(matches!(a.renew(&clock).await, Err(Error::Store(_))));
    assert_eq!(
        a.valid_until(),
        CONFIG.lease,
        "a renewal without a reply must not extend the lease"
    );
    clock.advance(Duration::from_secs(1));
    a.renew(&clock).await.unwrap();
    assert_eq!(a.valid_until(), Duration::from_secs(3) + CONFIG.lease);
    assert_eq!(stored(&mem).await.0, 3);
    assert_eq!(a.epoch(), 1);
}

#[tokio::test]
async fn ensure_renews_only_when_a_request_could_outlast_the_lease() {
    let (mem, store) = lease();
    let clock = ManualClock::default();
    let mut a = try_acquire(&store, &clock, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    let effect = Duration::from_secs(4);
    clock.advance(Duration::from_secs(5));
    a.ensure(&clock, effect).await.unwrap();
    assert_eq!(stored(&mem).await.0, 1);
    clock.advance(Duration::from_secs(1));
    a.ensure(&clock, effect).await.unwrap();
    assert_eq!(stored(&mem).await.0, 2);
    assert_eq!(a.valid_until(), Duration::from_secs(6) + CONFIG.lease);
}

#[tokio::test]
async fn the_payload_is_computed_from_the_previous_one() {
    let (mem, store) = lease();
    let clock = ManualClock::default();
    let a = try_acquire(&store, &clock, CONFIG, 1, |_| json!({"runs": [1]}))
        .await
        .unwrap()
        .unwrap();
    a.release().await.unwrap();
    let runs = |previous: Option<&Value>| {
        let mut runs = previous.unwrap()["runs"].clone();
        runs.as_array_mut().unwrap().push(2.into());
        json!({ "runs": runs })
    };
    let b = try_acquire(&store, &clock, CONFIG, 2, runs)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b.payload(), &json!({"runs": [1, 2]}));
    assert_eq!(stored(&mem).await.1["payload"], json!({"runs": [1, 2]}));
}

#[tokio::test]
async fn every_acquisition_stores_a_larger_epoch() {
    let (_mem, store) = lease();
    let clock = ManualClock::default();
    for (token, epoch) in [(1, 1), (2, 2), (3, 3)] {
        let holder = try_acquire(&store, &clock, CONFIG, token, null)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(holder.epoch(), epoch);
        holder.release().await.unwrap();
    }
}

#[tokio::test]
async fn the_lease_is_one_object() {
    let (mem, store) = lease();
    let clock = ManualClock::default();
    let mut a = try_acquire(&store, &clock, CONFIG, 1, null)
        .await
        .unwrap()
        .unwrap();
    for _ in 0..5 {
        a.renew(&clock).await.unwrap();
    }
    a.release().await.unwrap();
    let listed = mem.list_with_delimiter(None).await.unwrap();
    assert_eq!(listed.objects.len(), 1);
    assert_eq!(stored(&mem).await.0, 7);
}

#[cfg(feature = "tokio")]
mod background {
    use super::*;
    use ananke_lease::{Renewal, RenewalOutcome};
    use object_store::PutPayload;

    const RENEWAL: Renewal = Renewal {
        every: Duration::from_secs(3),
        attempt_timeout: Duration::from_secs(1),
        retry_after: Duration::from_millis(500),
    };

    fn tokio_clock() -> Arc<dyn Clock> {
        let start = tokio::time::Instant::now();
        Arc::new(move || start.elapsed())
    }

    /// Fails every write once `fail` is set.
    struct FailWrites {
        inner: LeaseStore,
        fail: AtomicBool,
    }

    #[async_trait]
    impl TransactionalStorageProtocol<Record, MonotonicId> for FailWrites {
        async fn write(
            &self,
            current: Option<MonotonicId>,
            value: &Record,
        ) -> Result<MonotonicId, TransactionalObjectError> {
            if self.fail.load(Ordering::SeqCst) {
                let down = std::io::Error::other("the store is down");
                return Err(TransactionalObjectError::IoError(Arc::new(down)));
            }
            self.inner.write(current, value).await
        }

        async fn try_read_latest(
            &self,
        ) -> Result<Option<(MonotonicId, Record)>, TransactionalObjectError> {
            self.inner.try_read_latest().await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_background_renewal_keeps_the_lease_and_reports_a_takeover() {
        let (mem, store) = lease();
        let clock = tokio_clock();
        let a = try_acquire(&store, &*clock, CONFIG, 1, null)
            .await
            .unwrap()
            .unwrap();
        let outcomes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = outcomes.clone();
        let report = move |outcome| seen.lock().unwrap().push(outcome);
        let renewed = a.keep_renewed(clock.clone(), RENEWAL, report);
        tokio::time::sleep(Duration::from_secs(30)).await;
        let (id, record) = stored(&mem).await;
        assert!(id >= 10, "renewed only {} times in 30 s", id - 1);
        let other =
            json!({"holder": format!("{:032x}", 2), "epoch": 2, "held": true, "payload": null});
        let bytes = format!("{}\n{other}", id + 1);
        mem.put(&Path::from("lease"), PutPayload::from(bytes))
            .await
            .unwrap();
        let why = tokio::time::timeout(Duration::from_secs(5), renewed.lost())
            .await
            .unwrap();
        assert_eq!(why, "another process took the lease");
        let outcomes = outcomes.lock().unwrap().clone();
        assert_eq!(outcomes.last(), Some(&RenewalOutcome::Lost));
        assert!(
            outcomes[..outcomes.len() - 1]
                .iter()
                .all(|o| *o == RenewalOutcome::Renewed)
        );
        assert_eq!(record["holder"], format!("{:032x}", 1));
        renewed.release().await.unwrap();
        assert_eq!(stored(&mem).await.1["holder"], format!("{:032x}", 2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lease_nobody_can_renew_is_lost_when_it_ends() {
        let (_mem, inner) = lease();
        let failing = Arc::new(FailWrites {
            inner,
            fail: AtomicBool::new(false),
        });
        let store: LeaseStore = failing.clone();
        let clock = tokio_clock();
        let a = try_acquire(&store, &*clock, CONFIG, 1, null)
            .await
            .unwrap()
            .unwrap();
        let valid_until = a.valid_until();
        failing.fail.store(true, Ordering::SeqCst);
        let renewed = a.keep_renewed(clock.clone(), RENEWAL, |_| {});
        let why = tokio::time::timeout(Duration::from_secs(20), renewed.lost())
            .await
            .expect("a holder that cannot renew stops when its lease ends");
        assert!(why.starts_with("the lease was not renewed within"), "{why}");
        assert!(clock.now() >= valid_until);
        assert!(clock.now() < valid_until + Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn releasing_a_renewed_lease_lets_the_next_process_take_it() {
        let (_mem, store) = lease();
        let clock = tokio_clock();
        let a = try_acquire(&store, &*clock, CONFIG, 1, null)
            .await
            .unwrap()
            .unwrap();
        let renewed = a.keep_renewed(clock.clone(), RENEWAL, |_| {});
        tokio::time::sleep(Duration::from_secs(7)).await;
        renewed.release().await.unwrap();
        let b = try_acquire(&store, &*clock, CONFIG, 2, null)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(b.epoch(), 2);
    }
}
