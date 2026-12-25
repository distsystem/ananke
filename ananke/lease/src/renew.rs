use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::clock::Clock;
use crate::lease::{Error, Holder};

/// How a holder renews in the background.
#[derive(Clone, Copy, Debug)]
pub struct Renewal {
    /// How often the holder renews.
    pub every: Duration,
    /// How long one renewal may go unanswered before it is sent again.
    pub attempt_timeout: Duration,
    /// How soon the holder renews again after a renewal fails.
    pub retry_after: Duration,
}

/// How one renewal attempt of [`Holder::keep_renewed`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RenewalOutcome {
    Renewed,
    /// It failed or went unanswered; the holder tries again while the lease lasts.
    Retrying,
    /// The lease ended before a renewal succeeded, or another process took it.
    Lost,
}

/// A lease renewed by a background task, from [`Holder::keep_renewed`] until [`Renewed::release`].
pub struct Renewed {
    lost: watch::Receiver<Option<String>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Option<Holder>>,
}

impl Holder {
    /// Renews the lease every [`Renewal::every`] in a background task, telling `report` how each
    /// attempt ended.
    pub fn keep_renewed(
        self,
        clock: Arc<dyn Clock>,
        renewal: Renewal,
        report: impl Fn(RenewalOutcome) + Send + 'static,
    ) -> Renewed {
        assert!(
            renewal.every + 2 * renewal.attempt_timeout < self.config.lease,
            "a renewal and one more attempt must fit in the lease: {renewal:?} against {:?}",
            self.config.lease
        );
        let (lost_tx, lost) = watch::channel(None);
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(run(self, clock, renewal, report, stopped, lost_tx));
        Renewed { lost, stop, task }
    }
}

impl Renewed {
    /// Resolves with the reason once the lease is lost: not renewed within the lease, or taken by
    /// another process. The holder must stop acting at once.
    pub fn lost(&self) -> impl Future<Output = String> + Send + 'static {
        let mut lost = self.lost.clone();
        async move {
            let why = lost.wait_for(Option::is_some).await.map(|why| why.clone());
            match why {
                Ok(why) => why.unwrap_or_default(),
                Err(_) => std::future::pending().await,
            }
        }
    }

    /// Stops renewing and marks the lease released.
    pub async fn release(self) -> Result<(), Error> {
        let _ = self.stop.send(());
        match self.task.await {
            Ok(Some(holder)) => holder.release().await,
            Ok(None) => Ok(()),
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => Ok(()),
        }
    }
}

async fn run(
    mut holder: Holder,
    clock: Arc<dyn Clock>,
    renewal: Renewal,
    report: impl Fn(RenewalOutcome),
    mut stopped: oneshot::Receiver<()>,
    lost: watch::Sender<Option<String>>,
) -> Option<Holder> {
    let mut next = clock.now() + renewal.every;
    let why = loop {
        let now = clock.now();
        if now >= holder.valid_until {
            break format!("the lease was not renewed within {:?}", holder.config.lease);
        }
        tokio::select! {
            _ = &mut stopped => return Some(holder),
            _ = tokio::time::sleep(next.min(holder.valid_until).saturating_sub(now)) => {}
        }
        let sent = clock.now();
        if sent < next {
            continue;
        }
        let attempt = holder
            .valid_until
            .saturating_sub(sent)
            .min(renewal.attempt_timeout);
        match tokio::time::timeout(attempt, holder.renew(&*clock)).await {
            Ok(Ok(())) => {
                next = sent + renewal.every;
                report(RenewalOutcome::Renewed);
            }
            Ok(Err(Error::Lost)) => break "another process took the lease".to_owned(),
            Ok(Err(_)) => {
                next = clock.now() + renewal.retry_after;
                report(RenewalOutcome::Retrying);
            }
            Err(_) => report(RenewalOutcome::Retrying),
        }
    };
    report(RenewalOutcome::Lost);
    let _ = lost.send(Some(why));
    None
}
