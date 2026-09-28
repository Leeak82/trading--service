use crate::schema::{ExperimentSession, ObservationRecord, OutcomeFollowupRecord};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("duplicate observation id: {0}")]
    DuplicateObservation(String),
    #[error("duplicate outcome follow-up observation id: {0}")]
    DuplicateOutcome(String),
    #[error("another Phase 5 experiment is already running: {0}")]
    ExperimentAlreadyRunning(String),
    #[error("corrupt experiment data at line {line}: {reason}")]
    CorruptData { line: usize, reason: String },
}

pub fn config_hash(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    hex::encode(digest)
}

#[derive(Debug)]
pub struct ExperimentLock {
    path: PathBuf,
}

impl ExperimentLock {
    pub fn acquire(dir: impl AsRef<Path>, session_id: &str) -> Result<Self, StoreError> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;
        let path = dir.join(".phase5.lock");

        for _ in 0..2 {
            match OpenOptions::new().write(true).create_new(true).open(&path) {
                Ok(mut file) => {
                    writeln!(file, "{} {}", std::process::id(), session_id)?;
                    file.sync_all()?;
                    return Ok(Self { path });
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                    let owner = fs::read_to_string(&path).unwrap_or_default();
                    let owner_pid = owner
                        .split_whitespace()
                        .next()
                        .and_then(|value| value.parse::<u32>().ok());
                    let owner_alive = owner_pid
                        .map(|pid| Path::new(&format!("/proc/{pid}")).exists())
                        .unwrap_or(true);
                    if owner_alive {
                        return Err(StoreError::ExperimentAlreadyRunning(
                            owner.trim().to_string(),
                        ));
                    }
                    fs::remove_file(&path)?;
                }
                Err(error) => return Err(StoreError::Io(error)),
            }
        }

        Err(StoreError::ExperimentAlreadyRunning(
            "lock could not be acquired".to_string(),
        ))
    }
}

impl Drop for ExperimentLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub struct ExperimentStore {
    dir: PathBuf,
    records_path: PathBuf,
    outcomes_path: PathBuf,
    seen_ids: HashSet<String>,
    seen_outcome_ids: HashSet<String>,
}

impl ExperimentStore {
    pub fn open(dir: impl AsRef<Path>, session_id: &str) -> Result<Self, StoreError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let records_path = dir.join(format!("{session_id}.jsonl"));
        let mut seen_ids = HashSet::new();
        if records_path.exists() {
            let reader = BufReader::new(File::open(&records_path)?);
            for (index, line) in reader.lines().enumerate() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let record: ObservationRecord =
                    serde_json::from_str(&line).map_err(|error| StoreError::CorruptData {
                        line: index + 1,
                        reason: error.to_string(),
                    })?;
                if !seen_ids.insert(record.observation_id.clone()) {
                    return Err(StoreError::CorruptData {
                        line: index + 1,
                        reason: format!("duplicate observation id {}", record.observation_id),
                    });
                }
            }
        }

        let outcomes_path = dir.join(format!("{session_id}.outcomes.jsonl"));
        let mut seen_outcome_ids = HashSet::new();
        if outcomes_path.exists() {
            let reader = BufReader::new(File::open(&outcomes_path)?);
            for (index, line) in reader.lines().enumerate() {
                let line = line?;
                if line.trim().is_empty() {
                    continue;
                }
                let record: OutcomeFollowupRecord =
                    serde_json::from_str(&line).map_err(|error| StoreError::CorruptData {
                        line: index + 1,
                        reason: format!("outcome follow-up: {error}"),
                    })?;
                if !seen_outcome_ids.insert(record.observation_id.clone()) {
                    return Err(StoreError::CorruptData {
                        line: index + 1,
                        reason: format!(
                            "duplicate outcome follow-up observation id {}",
                            record.observation_id
                        ),
                    });
                }
            }
        }

        Ok(Self {
            dir,
            records_path,
            outcomes_path,
            seen_ids,
            seen_outcome_ids,
        })
    }

    pub fn append(&mut self, record: &ObservationRecord) -> Result<(), StoreError> {
        if self.seen_ids.contains(&record.observation_id) {
            return Err(StoreError::DuplicateObservation(
                record.observation_id.clone(),
            ));
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.records_path)?;
        serde_json::to_writer(&mut file, record)?;
        file.write_all(b"\n")?;
        file.sync_data()?;
        self.seen_ids.insert(record.observation_id.clone());
        Ok(())
    }

    pub fn append_outcome(&mut self, record: &OutcomeFollowupRecord) -> Result<(), StoreError> {
        if self.seen_outcome_ids.contains(&record.observation_id) {
            return Err(StoreError::DuplicateOutcome(record.observation_id.clone()));
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.outcomes_path)?;
        serde_json::to_writer(&mut file, record)?;
        file.write_all(b"\n")?;
        file.sync_data()?;
        self.seen_outcome_ids.insert(record.observation_id.clone());
        Ok(())
    }

    pub fn write_session(&self, session: &ExperimentSession) -> Result<(), StoreError> {
        let final_path = self
            .dir
            .join(format!("{}.session.json", session.session_id));
        let tmp_path = self
            .dir
            .join(format!("{}.session.json.tmp", session.session_id));
        let mut file = File::create(&tmp_path)?;
        serde_json::to_writer_pretty(&mut file, session)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(tmp_path, final_path)?;
        Ok(())
    }

    pub fn records_path(&self) -> &Path {
        &self.records_path
    }

    pub fn outcomes_path(&self) -> &Path {
        &self.outcomes_path
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{
        Completion, CostStatus, ObservationRecord, OutcomeFollowupRecord, ReferenceDirection,
        SCHEMA_VERSION,
    };
    use core_types::{
        book::{BookLevel, BookSnapshot},
        feed::FeedStatus,
        numeric::{Price, Qty, Timestamp},
        order::{MarketId, TokenId},
        EventTiming, TimedBookSnapshot, TimedTopOfBook, TopOfBookSource,
    };
    use intelligence_engine::{
        ActionSide, FeeSchedule, ModelOutput, ModelQuality, PolymarketState, Rate, ReferenceState,
    };
    use uuid::Uuid;

    fn timed(update: u64) -> TimedBookSnapshot {
        let book = BookSnapshot {
            bids: vec![BookLevel::new(Price::from_f64(0.49), Qty::from_f64(10.0))],
            asks: vec![BookLevel::new(Price::from_f64(0.51), Qty::from_f64(10.0))],
            last_update_id: update,
            captured_at_ms: 100,
        };
        TimedBookSnapshot {
            book,
            timing: EventTiming {
                venue_event_timestamp_ms: Some(99),
                received_at_ms: 100,
                processed_at_ms: 100,
                internal_processing_us: 10,
                update_id: update,
            },
        }
    }

    fn timed_quote(update: u64) -> TimedTopOfBook {
        TimedTopOfBook {
            best_bid: Price::from_f64(0.49),
            best_ask: Price::from_f64(0.51),
            timing: EventTiming {
                venue_event_timestamp_ms: Some(99),
                received_at_ms: 100,
                processed_at_ms: 100,
                internal_processing_us: 10,
                update_id: update,
            },
            venue_update_id: Some(format!("hash-{update}")),
            source: TopOfBookSource::PriceChange,
            requires_resync: false,
        }
    }

    fn record(id: &str) -> ObservationRecord {
        let market_timed = timed(2);
        let market = PolymarketState::from_book(
            MarketId::new("m"),
            TokenId::new("t"),
            market_timed.book.clone(),
            FeedStatus::Live,
            Some(Price::from_f64(0.01)),
            FeeSchedule::fee_free(),
        )
        .unwrap();
        let reference =
            ReferenceState::from_book("BTCUSDT", &timed(1).book, FeedStatus::Live, 100, 10)
                .unwrap();
        ObservationRecord {
            schema_version: SCHEMA_VERSION,
            observation_id: id.to_string(),
            session_id: "s".to_string(),
            detected_at_ms: 100,
            reference_direction: ReferenceDirection::Up,
            reference_move_ppm: 100,
            reference_event: timed(1),
            reference_state: reference,
            market_at_detection: market_timed,
            market_quote_at_detection: timed_quote(2),
            market_state: market,
            model: ModelOutput {
                fair_probability: intelligence_engine::Probability::from_raw(520_000_000).unwrap(),
                model_timestamp: Timestamp(100),
                model_version: "test".to_string(),
                quality: ModelQuality::UncalibratedHeuristic,
                confidence: Rate::ZERO,
                calibrated: false,
            },
            action_side: ActionSide::BuyYes,
            requested_qty: Qty::from_f64(1.0),
            costs: None,
            cost_status: CostStatus::FeeScheduleUnknown,
            reaction: None,
            execution_delay_scenarios: Vec::new(),
            execution_delay_missing_ms: Vec::new(),
            completion: Completion::TimedOut,
            analysis_eligible: true,
            exclusion_reason: None,
        }
    }

    #[test]
    fn append_reload_and_deduplicate() {
        let dir = std::env::temp_dir().join(format!("edge-lab-{}", Uuid::new_v4()));
        let mut store = ExperimentStore::open(&dir, "s").unwrap();
        store.append(&record("one")).unwrap();
        assert!(store.append(&record("one")).is_err());
        let reloaded = ExperimentStore::open(&dir, "s").unwrap();
        assert!(reloaded.records_path().exists());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn corrupt_jsonl_fails_closed() {
        let dir = std::env::temp_dir().join(format!("edge-lab-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("s.jsonl"), "{not-json}\n").unwrap();
        assert!(matches!(
            ExperimentStore::open(&dir, "s"),
            Err(StoreError::CorruptData { .. })
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn outcome_followup_append_reload_and_deduplicate() {
        let dir = std::env::temp_dir().join(format!("edge-lab-outcomes-{}", Uuid::new_v4()));
        let outcome = OutcomeFollowupRecord {
            schema_version: SCHEMA_VERSION,
            observation_id: "one".to_string(),
            session_id: "s".to_string(),
            detected_at_ms: 100,
            completed_at_ms: 10_100,
            measurements: Vec::new(),
        };

        {
            let mut store = ExperimentStore::open(&dir, "s").unwrap();
            store.append_outcome(&outcome).unwrap();
            assert!(matches!(
                store.append_outcome(&outcome),
                Err(StoreError::DuplicateOutcome(id)) if id == "one"
            ));
        }

        let mut reloaded = ExperimentStore::open(&dir, "s").unwrap();
        assert!(matches!(
            reloaded.append_outcome(&outcome),
            Err(StoreError::DuplicateOutcome(id)) if id == "one"
        ));
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn experiment_lock_blocks_concurrent_processes() {
        let dir = std::env::temp_dir().join(format!("edge-lab-lock-{}", Uuid::new_v4()));
        let first = ExperimentLock::acquire(&dir, "first").unwrap();
        assert!(matches!(
            ExperimentLock::acquire(&dir, "second"),
            Err(StoreError::ExperimentAlreadyRunning(_))
        ));
        drop(first);
        let second = ExperimentLock::acquire(&dir, "second").unwrap();
        drop(second);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn config_hash_is_stable_and_sensitive() {
        assert_eq!(config_hash("abc"), config_hash("abc"));
        assert_ne!(config_hash("abc"), config_hash("abd"));
    }
}
