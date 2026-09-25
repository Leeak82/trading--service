use crate::numeric::Timestamp;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct LatencySample {
    pub observed_at: Timestamp,
    pub latency_us: u64,
}

impl LatencySample {
    pub fn new(latency_us: u64) -> Self {
        Self {
            observed_at: Timestamp::now_ms(),
            latency_us,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatencyWindow {
    samples: Vec<LatencySample>,
    capacity: usize,
}

impl LatencyWindow {
    pub fn new(capacity: usize) -> Self {
        Self {
            samples: Vec::with_capacity(capacity),
            capacity,
        }
    }
    pub fn push(&mut self, sample: LatencySample) {
        if self.samples.len() == self.capacity {
            self.samples.remove(0);
        }
        self.samples.push(sample);
    }
    pub fn len(&self) -> usize {
        self.samples.len()
    }
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }
    pub fn min_us(&self) -> Option<u64> {
        self.samples.iter().map(|s| s.latency_us).min()
    }
    pub fn max_us(&self) -> Option<u64> {
        self.samples.iter().map(|s| s.latency_us).max()
    }
    pub fn mean_us(&self) -> Option<f64> {
        if self.samples.is_empty() {
            return None;
        }
        Some(
            self.samples.iter().map(|s| s.latency_us).sum::<u64>() as f64
                / self.samples.len() as f64,
        )
    }
    pub fn p50_us(&self) -> Option<u64> {
        self.percentile(50)
    }
    pub fn p95_us(&self) -> Option<u64> {
        self.percentile(95)
    }
    pub fn p99_us(&self) -> Option<u64> {
        self.percentile(99)
    }
    fn percentile(&self, pct: usize) -> Option<u64> {
        if self.samples.is_empty() {
            return None;
        }
        let mut sorted: Vec<u64> = self.samples.iter().map(|s| s.latency_us).collect();
        sorted.sort_unstable();
        Some(sorted[((pct * sorted.len()).saturating_sub(1)) / 100])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn latency_window_stats() {
        let mut w = LatencyWindow::new(10);
        for us in [100u64, 200, 300, 400, 500] {
            w.push(LatencySample::new(us));
        }
        assert_eq!(w.min_us(), Some(100));
        assert_eq!(w.max_us(), Some(500));
        assert!((w.mean_us().unwrap() - 300.0).abs() < 1.0);
    }
    #[test]
    fn latency_window_eviction() {
        let mut w = LatencyWindow::new(3);
        for us in [1u64, 2, 3, 4, 5] {
            w.push(LatencySample::new(us));
        }
        assert_eq!(w.len(), 3);
        assert_eq!(w.min_us(), Some(3));
    }
}
