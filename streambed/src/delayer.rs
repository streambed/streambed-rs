// A utility for delaying with exponential backoff. Once retries have
// been attained then we start again. There are a hard set of values
// here as it is private within Streambed.

use std::time::Duration;

use exponential_backoff::{Backoff, IntoIter};
use tokio::time;

pub struct Delayer {
    backoff: Backoff,
    delays: IntoIter,
}

impl Delayer {
    pub async fn delay(&mut self) {
        let delay = if let Some(d) = self.delays.next().flatten() {
            d
        } else {
            self.delays = self.backoff.iter();
            self.delays.next().flatten().unwrap()
        };
        time::sleep(delay).await;
    }
}

impl Default for Delayer {
    fn default() -> Self {
        // Keep nine delays per cycle; the final attempt has no delay in backoff 2.
        let backoff = Backoff::new(10, Duration::from_millis(100), Duration::from_secs(10));
        Self {
            delays: backoff.iter(),
            backoff,
        }
    }
}
