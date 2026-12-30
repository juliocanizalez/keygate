use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

const BUCKETS: [f64; 10] = [0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0];
const STATUSES: [&str; 6] = ["1xx", "2xx", "3xx", "4xx", "5xx", "cancelled"];
pub const CANCELLED: usize = 5;

#[derive(Default)]
pub struct Stats {
    responses: [AtomicU64; STATUSES.len()],
    rejected_rate: AtomicU64,
    rejected_concurrency: AtomicU64,
    latency_buckets: [AtomicU64; BUCKETS.len()],
    latency_count: AtomicU64,
    latency_micros: AtomicU64,
}

#[derive(Clone, Copy)]
pub enum Limit {
    Rate,
    Concurrency,
}

impl Limit {
    pub fn name(self) -> &'static str {
        match self {
            Self::Rate => "rate",
            Self::Concurrency => "concurrency",
        }
    }
}

impl Stats {
    pub fn status(&self, code: u16) {
        let class = usize::from(code / 100).clamp(1, 5) - 1;
        self.responses[class].fetch_add(1, Relaxed);
    }

    pub fn cancelled(&self) {
        self.responses[CANCELLED].fetch_add(1, Relaxed);
    }

    pub fn rejected(&self, limit: Limit) {
        match limit {
            Limit::Rate => &self.rejected_rate,
            Limit::Concurrency => &self.rejected_concurrency,
        }
        .fetch_add(1, Relaxed);
    }

    pub fn latency(&self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        if let Some(index) = BUCKETS.iter().position(|bound| seconds <= *bound) {
            self.latency_buckets[index].fetch_add(1, Relaxed);
        }
        self.latency_count.fetch_add(1, Relaxed);
        self.latency_micros
            .fetch_add(elapsed.as_micros() as u64, Relaxed);
    }
}

pub struct Sample<'a> {
    pub client: &'a str,
    pub in_flight: usize,
    pub stats: &'a Stats,
}

pub fn render(samples: &[Sample], unauthorized: u64) -> String {
    let mut out = String::new();
    family(
        &mut out,
        "keygate_unauthorized_total",
        "counter",
        "Requests with a missing or unknown key.",
    );
    let _ = writeln!(out, "keygate_unauthorized_total {unauthorized}");

    family(
        &mut out,
        "keygate_requests_total",
        "counter",
        "Admitted requests by response status class.",
    );
    for Sample { client, stats, .. } in samples {
        for (status, count) in STATUSES.iter().zip(&stats.responses) {
            let _ = writeln!(
                out,
                "keygate_requests_total{{client=\"{client}\",status=\"{status}\"}} {}",
                count.load(Relaxed)
            );
        }
    }

    family(
        &mut out,
        "keygate_rejected_total",
        "counter",
        "Requests refused with 429.",
    );
    for Sample { client, stats, .. } in samples {
        for (limit, count) in [
            (Limit::Rate, &stats.rejected_rate),
            (Limit::Concurrency, &stats.rejected_concurrency),
        ] {
            let _ = writeln!(
                out,
                "keygate_rejected_total{{client=\"{client}\",reason=\"{}\"}} {}",
                limit.name(),
                count.load(Relaxed)
            );
        }
    }

    family(
        &mut out,
        "keygate_in_flight",
        "gauge",
        "Requests holding a concurrency slot.",
    );
    for Sample {
        client, in_flight, ..
    } in samples
    {
        let _ = writeln!(out, "keygate_in_flight{{client=\"{client}\"}} {in_flight}");
    }

    family(
        &mut out,
        "keygate_upstream_response_seconds",
        "histogram",
        "Time until the upstream returned response headers.",
    );
    for Sample { client, stats, .. } in samples {
        let count = stats.latency_count.load(Relaxed);
        let mut cumulative = 0;
        for (bound, bucket) in BUCKETS.iter().zip(&stats.latency_buckets) {
            cumulative += bucket.load(Relaxed);
            let _ = writeln!(
                out,
                "keygate_upstream_response_seconds_bucket{{client=\"{client}\",le=\"{bound}\"}} {cumulative}"
            );
        }
        let _ = writeln!(
            out,
            "keygate_upstream_response_seconds_bucket{{client=\"{client}\",le=\"+Inf\"}} {count}"
        );
        let _ = writeln!(
            out,
            "keygate_upstream_response_seconds_sum{{client=\"{client}\"}} {}",
            stats.latency_micros.load(Relaxed) as f64 / 1_000_000.0
        );
        let _ = writeln!(
            out,
            "keygate_upstream_response_seconds_count{{client=\"{client}\"}} {count}"
        );
    }
    out
}

fn family(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_cumulative_histogram_buckets_and_status_classes() {
        let stats = Stats::default();
        stats.status(204);
        stats.status(502);
        stats.cancelled();
        stats.rejected(Limit::Rate);
        stats.latency(Duration::from_millis(40));
        stats.latency(Duration::from_millis(200));
        stats.latency(Duration::from_secs(90));
        let text = render(
            &[Sample {
                client: "alice",
                in_flight: 1,
                stats: &stats,
            }],
            3,
        );
        for line in [
            "keygate_unauthorized_total 3",
            "keygate_requests_total{client=\"alice\",status=\"2xx\"} 1",
            "keygate_requests_total{client=\"alice\",status=\"5xx\"} 1",
            "keygate_requests_total{client=\"alice\",status=\"cancelled\"} 1",
            "keygate_rejected_total{client=\"alice\",reason=\"rate\"} 1",
            "keygate_in_flight{client=\"alice\"} 1",
            "keygate_upstream_response_seconds_bucket{client=\"alice\",le=\"0.05\"} 1",
            "keygate_upstream_response_seconds_bucket{client=\"alice\",le=\"0.25\"} 2",
            "keygate_upstream_response_seconds_bucket{client=\"alice\",le=\"60\"} 2",
            "keygate_upstream_response_seconds_bucket{client=\"alice\",le=\"+Inf\"} 3",
            "keygate_upstream_response_seconds_count{client=\"alice\"} 3",
        ] {
            assert!(text.lines().any(|l| l == line), "missing {line}\n{text}");
        }
    }
}
