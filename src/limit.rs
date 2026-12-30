use std::time::{Duration, Instant};

pub struct Bucket {
    token: Duration,
    capacity: Duration,
    level: Duration,
    updated: Instant,
}

impl Bucket {
    pub fn new(requests_per_minute: u32, burst: u32, now: Instant) -> Self {
        let token = Duration::from_secs(60) / requests_per_minute;
        let capacity = token * burst;
        Self {
            token,
            capacity,
            level: capacity,
            updated: now,
        }
    }

    pub fn take(&mut self, now: Instant) -> Result<(), Duration> {
        let elapsed = now.saturating_duration_since(self.updated);
        self.level = self.capacity.min(self.level.saturating_add(elapsed));
        self.updated = self.updated.max(now);
        match self.level.checked_sub(self.token) {
            Some(rest) => {
                self.level = rest;
                Ok(())
            }
            None => Err(self.token - self.level),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn allows_a_full_burst_and_then_reports_the_wait() {
        let start = Instant::now();
        let mut bucket = Bucket::new(60, 3, start);
        for _ in 0..3 {
            assert_eq!(bucket.take(start), Ok(()));
        }
        assert_eq!(bucket.take(start), Err(SECOND));
    }

    #[test]
    fn refills_at_the_configured_rate() {
        let start = Instant::now();
        let mut bucket = Bucket::new(30, 1, start);
        assert_eq!(bucket.take(start), Ok(()));
        assert_eq!(bucket.take(start + SECOND), Err(SECOND));
        assert_eq!(bucket.take(start + SECOND * 2), Ok(()));
    }

    #[test]
    fn never_accumulates_more_than_the_burst() {
        let start = Instant::now();
        let mut bucket = Bucket::new(60, 2, start);
        let later = start + Duration::from_secs(3600);
        assert_eq!(bucket.take(later), Ok(()));
        assert_eq!(bucket.take(later), Ok(()));
        assert_eq!(bucket.take(later), Err(SECOND));
    }

    #[test]
    fn does_not_charge_for_rejected_requests() {
        let start = Instant::now();
        let mut bucket = Bucket::new(60, 1, start);
        assert_eq!(bucket.take(start), Ok(()));
        for _ in 0..100 {
            assert!(bucket.take(start).is_err());
        }
        assert_eq!(bucket.take(start + SECOND), Ok(()));
    }

    #[test]
    fn ignores_a_timestamp_older_than_the_last_one() {
        let start = Instant::now();
        let mut bucket = Bucket::new(60, 1, start);
        assert_eq!(bucket.take(start + SECOND), Ok(()));
        assert!(bucket.take(start).is_err());
        assert!(bucket.take(start + SECOND).is_err());
    }
}
