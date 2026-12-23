//! Bounded-uncertainty clock (TrueTime style) with fail-closed states and commit-wait.
use std::{
    fs::{File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockState {
    Synchronized,
    FreeRunning,
    Disrupted,
    Unknown,
    Unsynchronized,
}
impl ClockState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Synchronized => "synchronized",
            Self::FreeRunning => "free_running",
            Self::Disrupted => "disrupted",
            Self::Unknown => "unknown",
            Self::Unsynchronized => "unsynchronized",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.to_ascii_lowercase().as_str() {
            "synchronized" => Self::Synchronized,
            "free_running" | "free-running" => Self::FreeRunning,
            "disrupted" => Self::Disrupted,
            "unknown" => Self::Unknown,
            "unsynchronized" | "unsync" => Self::Unsynchronized,
            _ => return None,
        })
    }
    pub fn trusted(self) -> bool {
        matches!(self, Self::Synchronized | Self::FreeRunning)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeapHandling {
    Slew,
    Smear,
    Tai,
    Reject,
}
impl LeapHandling {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Slew => "slew",
            Self::Smear => "smear",
            Self::Tai => "tai",
            Self::Reject => "reject",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Some(match s.to_ascii_lowercase().as_str() {
            "slew" => Self::Slew,
            "smear" => Self::Smear,
            "tai" => Self::Tai,
            "reject" => Self::Reject,
            _ => return None,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeBounds {
    pub earliest_ms: i64,
    pub latest_ms: i64,
}
impl TimeBounds {
    pub fn exact(ms: i64) -> Self {
        Self {
            earliest_ms: ms,
            latest_ms: ms,
        }
    }
    pub fn midpoint_ms(self) -> i64 {
        self.earliest_ms + (self.latest_ms - self.earliest_ms) / 2
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClockInterval {
    pub earliest_ns: i64,
    pub latest_ns: i64,
    pub state: ClockState,
    pub sync_age_ms: u64,
    pub epoch: u64,
    trusted: bool,
}
impl ClockInterval {
    pub fn earliest_ms(&self) -> i64 {
        self.earliest_ns.div_euclid(1_000_000)
    }
    pub fn latest_ms(&self) -> i64 {
        self.latest_ns.div_euclid(1_000_000) + i64::from(self.latest_ns.rem_euclid(1_000_000) != 0)
    }
    pub fn bounds_ms(&self) -> TimeBounds {
        TimeBounds {
            earliest_ms: self.earliest_ms(),
            latest_ms: self.latest_ms(),
        }
    }
    pub fn epsilon_ns(&self) -> i64 {
        (self.latest_ns - self.earliest_ns) / 2
    }
    pub fn width_ns(&self) -> i64 {
        self.latest_ns - self.earliest_ns
    }
    pub fn trusted(&self) -> bool {
        self.trusted
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrueTimeConfig {
    pub enabled: bool,
    pub source: String,
    pub base_error_us: u64,
    pub drift_ppm: u64,
    pub max_sync_age_ms: u64,
    pub max_clock_error_us: u64,
    pub interval_width_us: u64,
    pub leap_handling: LeapHandling,
    pub trusted_states: String,
    pub commit_wait: bool,
    pub max_wait_ms: u64,
    pub trace_file: Option<PathBuf>,
}
impl Default for TrueTimeConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            source: "manual".into(),
            base_error_us: 500,
            drift_ppm: 15,
            max_sync_age_ms: 30_000,
            max_clock_error_us: 1_000,
            interval_width_us: 2_000,
            leap_handling: LeapHandling::Slew,
            trusted_states: "synchronized,free_running".into(),
            commit_wait: false,
            max_wait_ms: 4,
            trace_file: None,
        }
    }
}
impl TrueTimeConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !self.enabled {
            return Ok(());
        }
        if self.source != "manual" {
            return Err(format!(
                "redix-clock-source '{}' is not available; configure manual bounds",
                self.source
            ));
        }
        let trusted: Vec<&str> = self
            .trusted_states
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if trusted.is_empty()
            || trusted
                .iter()
                .any(|s| !matches!(*s, "synchronized" | "free_running"))
        {
            return Err(
                "redix-clock-trusted-states must contain only synchronized and/or free_running"
                    .into(),
            );
        }
        if self.max_sync_age_ms == 0 {
            return Err("redix-clock-max-sync-age-ms must be positive".into());
        }
        if self.drift_ppm >= 1_000_000 {
            return Err("redix-clock-drift-ppm must be below 1000000".into());
        }
        let worst_x1000 = self.base_error_us as u128 * 1000
            + self.drift_ppm as u128 * self.max_sync_age_ms as u128;
        if worst_x1000 > self.max_clock_error_us as u128 * 1000 {
            return Err(format!(
                "redix clock worst-case error {}us exceeds max error {}us",
                worst_x1000 / 1000,
                self.max_clock_error_us
            ));
        }
        if self.interval_width_us < self.max_clock_error_us.saturating_mul(2) {
            return Err(format!(
                "redix clock interval-width-us {} is below 2 * max-clock-error-us {}",
                self.interval_width_us, self.max_clock_error_us
            ));
        }
        if self.max_wait_ms.saturating_mul(1000) < self.interval_width_us {
            return Err(format!(
                "redix-commit-wait-max-ms {} is below interval-width-us {}",
                self.max_wait_ms, self.interval_width_us
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClockError {
    Untrusted(ClockState),
    Disrupted,
    Timeout { waited_ms: u64, commit_ts_ms: i64 },
    Invalid(String),
}
impl std::fmt::Display for ClockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Untrusted(state) => write!(
                f,
                "CLOCK_UNTRUSTED clock state is {}; synchronize before time-ordered claims",
                state.as_str()
            ),
            Self::Disrupted => write!(
                f,
                "CLOCK_DISRUPTED resync intersection is empty; reset and synchronize"
            ),
            Self::Timeout {
                waited_ms,
                commit_ts_ms,
            } => write!(
                f,
                "CLOCK_TIMEOUT commit timestamp {commit_ts_ms} not visible after {waited_ms}ms"
            ),
            Self::Invalid(msg) => write!(f, "ERR {msg}"),
        }
    }
}

struct Inner {
    valid_anchor: bool,
    anchor: Instant,
    anchor_earliest_ns: i64,
    anchor_latest_ns: i64,
    safe_earliest_ns: i64,
    forced_state: Option<ClockState>,
    free_running: bool,
    epoch: u64,
    last_issued_ts_ms: i64,
    last_commit_ts_ms: i64,
    last_token: u64,
    pending_commits: u64,
}

struct TraceSink {
    file: Option<File>,
    seq: u64,
}

pub struct TrueTime {
    config: TrueTimeConfig,
    inner: Mutex<Inner>,
    cv: Condvar,
    trace: Mutex<TraceSink>,
    trusted_sync: bool,
    trusted_free: bool,
}
fn configured_trust(trusted_states: &str) -> (bool, bool) {
    let mut sync = false;
    let mut free = false;
    for token in trusted_states.split(',').map(str::trim) {
        match token {
            "synchronized" => sync = true,
            "free_running" => free = true,
            _ => {}
        }
    }
    (sync, free)
}

fn wall_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(i64::MAX as u128) as i64
}

/// Monotonic approximation of Unix milliseconds for local timeouts and timers.
pub fn monotonic_unix_ms() -> u64 {
    static BASE: std::sync::OnceLock<(Instant, u64)> = std::sync::OnceLock::new();
    let (start, base) =
        BASE.get_or_init(|| (Instant::now(), (wall_ns() / 1_000_000).max(0) as u64));
    base.saturating_add(start.elapsed().as_millis() as u64)
}

fn make_inner(valid: bool, ns: i64, half_ns: i64) -> Inner {
    Inner {
        valid_anchor: valid,
        anchor: Instant::now(),
        anchor_earliest_ns: ns.saturating_sub(half_ns),
        anchor_latest_ns: ns.saturating_add(half_ns),
        safe_earliest_ns: if valid { ns.saturating_sub(half_ns) } else { 0 },
        forced_state: None,
        free_running: false,
        epoch: 1,
        last_issued_ts_ms: 0,
        last_commit_ts_ms: 0,
        last_token: 0,
        pending_commits: 0,
    }
}

impl TrueTime {
    pub fn new(config: TrueTimeConfig) -> Result<Arc<Self>, String> {
        config.validate()?;
        let inner = if config.enabled {
            make_inner(false, 0, 0)
        } else {
            make_inner(true, wall_ns(), 0)
        };
        let file = if config.enabled {
            match &config.trace_file {
                Some(path) => Some(
                    OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(path)
                        .map_err(|e| format!("cannot open clock trace file: {e}"))?,
                ),
                None => None,
            }
        } else {
            None
        };
        let (trusted_sync, trusted_free) = configured_trust(&config.trusted_states);
        Ok(Arc::new(Self {
            config,
            inner: Mutex::new(inner),
            cv: Condvar::new(),
            trace: Mutex::new(TraceSink { file, seq: 0 }),
            trusted_sync,
            trusted_free,
        }))
    }
    pub fn disabled() -> Arc<Self> {
        let config = TrueTimeConfig::default();
        Arc::new(Self {
            config,
            inner: Mutex::new(make_inner(true, wall_ns(), 0)),
            cv: Condvar::new(),
            trace: Mutex::new(TraceSink { file: None, seq: 0 }),
            trusted_sync: true,
            trusted_free: true,
        })
    }
    pub fn config(&self) -> &TrueTimeConfig {
        &self.config
    }
    pub fn enabled(&self) -> bool {
        self.config.enabled
    }
    fn emit(
        &self,
        kind: &str,
        interval: &ClockInterval,
        commit_ts_ns: Option<i64>,
        visible_after: bool,
        earliest_at_visibility: Option<i64>,
    ) {
        let mut sink = self.trace.lock().unwrap();
        if sink.file.is_none() {
            return;
        }
        sink.seq += 1;
        let seq = sink.seq;
        let mut line = format!(
            "{{\"event_id\":\"{kind}:{seq}\",\"state\":\"{}\",\"interval\":[{},{}],\"sync_age_ms\":{}",
            interval.state.as_str(),
            interval.earliest_ns,
            interval.latest_ns,
            interval.sync_age_ms
        );
        if let Some(ts) = commit_ts_ns {
            let earliest = earliest_at_visibility.unwrap_or(interval.earliest_ns);
            line.push_str(&format!(
                ",\"commit_ts\":{ts},\"visible_after\":{visible_after},\"earliest_at_visibility\":{earliest}"
            ));
        }
        line.push_str("}\n");
        let Some(file) = sink.file.as_mut() else {
            return;
        };
        let _ = file.write_all(line.as_bytes());
        let _ = file.flush();
    }
    pub fn commit_wait_enabled(&self) -> bool {
        self.config.enabled && self.config.commit_wait
    }
    fn state_trusted(&self, state: ClockState) -> bool {
        match state {
            ClockState::Synchronized => self.trusted_sync,
            ClockState::FreeRunning => self.trusted_free,
            _ => false,
        }
    }
    fn evolve_at(&self, inner: &Inner, now: Instant) -> ClockInterval {
        if !self.config.enabled {
            let now = wall_ns();
            return ClockInterval {
                earliest_ns: now,
                latest_ns: now,
                state: ClockState::Synchronized,
                sync_age_ms: 0,
                epoch: inner.epoch,
                trusted: true,
            };
        }
        if !inner.valid_anchor {
            return ClockInterval {
                earliest_ns: 0,
                latest_ns: 0,
                state: inner.forced_state.unwrap_or(ClockState::Unknown),
                sync_age_ms: 0,
                epoch: inner.epoch,
                trusted: false,
            };
        }
        let elapsed = now.saturating_duration_since(inner.anchor);
        let elapsed_ns = (elapsed.as_nanos().min(i64::MAX as u128)) as i128;
        let drift = if self.config.drift_ppm == 0 {
            0
        } else {
            (elapsed_ns * self.config.drift_ppm as i128 + 999_999) / 1_000_000
        };
        let earliest = (inner.anchor_earliest_ns as i128 + elapsed_ns - drift)
            .max(inner.safe_earliest_ns as i128)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        let latest = (inner.anchor_latest_ns as i128 + elapsed_ns + drift)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        let sync_age_ms = elapsed.as_millis() as u64;
        let width_budget = (self.config.interval_width_us as i128) * 1000;
        let error_budget = (self.config.max_clock_error_us as i128) * 1000;
        let width = (latest as i128 - earliest as i128).max(0);
        let state = match inner.forced_state {
            Some(state) if !state.trusted() => state,
            _ if sync_age_ms > self.config.max_sync_age_ms => ClockState::Unsynchronized,
            _ if width > width_budget || width / 2 > error_budget => ClockState::Unsynchronized,
            Some(state) => state,
            None if inner.free_running => ClockState::FreeRunning,
            None => ClockState::Synchronized,
        };
        ClockInterval {
            earliest_ns: earliest,
            latest_ns: latest,
            state,
            sync_age_ms,
            epoch: inner.epoch,
            trusted: self.state_trusted(state),
        }
    }
    fn evolve(&self, inner: &Inner) -> ClockInterval {
        self.evolve_at(inner, Instant::now())
    }
    pub fn sample(&self) -> ClockInterval {
        if !self.config.enabled {
            let now = wall_ns();
            return ClockInterval {
                earliest_ns: now,
                latest_ns: now,
                state: ClockState::Synchronized,
                sync_age_ms: 0,
                epoch: 1,
                trusted: true,
            };
        }
        let inner = self.inner.lock().unwrap();
        self.evolve(&inner)
    }
    pub fn bounds(&self) -> TimeBounds {
        self.sample().bounds_ms()
    }
    pub fn trusted(&self) -> bool {
        self.sample().trusted()
    }
    pub fn pending_commits(&self) -> u64 {
        self.inner.lock().unwrap().pending_commits
    }
    pub fn mark_pending_start(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.pending_commits = inner.pending_commits.saturating_add(1);
    }
    pub fn mark_pending_end(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.pending_commits = inner.pending_commits.saturating_sub(1);
    }
    pub fn sync(&self, earliest_ns: i64, latest_ns: i64) -> Result<(), ClockError> {
        if !self.config.enabled {
            return Err(ClockError::Invalid("redix clock is in legacy mode".into()));
        }
        if earliest_ns < 0 || latest_ns < 0 {
            return Err(ClockError::Invalid(
                "clock sync timestamps must be non-negative".into(),
            ));
        }
        if earliest_ns > latest_ns {
            return Err(ClockError::Invalid(
                "clock sync earliest must not exceed latest".into(),
            ));
        }
        let width_budget = (self.config.interval_width_us as i128) * 1000;
        let error_budget = (self.config.max_clock_error_us as i128) * 1000;
        let requested_width = latest_ns as i128 - earliest_ns as i128;
        if requested_width > width_budget || requested_width / 2 > error_budget {
            return Err(ClockError::Invalid(format!(
                "clock sync interval {}ns exceeds policy budget {}ns",
                requested_width, width_budget
            )));
        }
        let mut inner = self.inner.lock().unwrap();
        if inner.forced_state == Some(ClockState::Disrupted) {
            return Err(ClockError::Disrupted);
        }
        let now = Instant::now();
        if inner.valid_anchor {
            let predicted = self.evolve_at(&inner, now);
            let inter_earliest = predicted.earliest_ns.max(earliest_ns);
            let inter_latest = predicted.latest_ns.min(latest_ns);
            let inter_earliest = inter_earliest.max(inner.safe_earliest_ns);
            if inter_earliest > inter_latest {
                inner.valid_anchor = false;
                inner.forced_state = Some(ClockState::Disrupted);
                inner.epoch = inner.epoch.saturating_add(1);
                drop(inner);
                self.cv.notify_all();
                return Err(ClockError::Disrupted);
            }
            let width = inter_latest as i128 - inter_earliest as i128;
            if width > width_budget || width / 2 > error_budget {
                inner.valid_anchor = false;
                inner.forced_state = Some(ClockState::Disrupted);
                inner.epoch = inner.epoch.saturating_add(1);
                drop(inner);
                self.cv.notify_all();
                return Err(ClockError::Disrupted);
            }
            inner.anchor = now;
            inner.anchor_earliest_ns = inter_earliest;
            inner.anchor_latest_ns = inter_latest;
            inner.safe_earliest_ns = inter_earliest;
        } else {
            if latest_ns < inner.safe_earliest_ns {
                inner.forced_state = Some(ClockState::Disrupted);
                inner.epoch = inner.epoch.saturating_add(1);
                drop(inner);
                self.cv.notify_all();
                return Err(ClockError::Disrupted);
            }
            let earliest_ns = earliest_ns.max(inner.safe_earliest_ns);
            let width = latest_ns as i128 - earliest_ns as i128;
            if width < 0 || width > width_budget || width / 2 > error_budget {
                inner.valid_anchor = false;
                inner.forced_state = Some(ClockState::Disrupted);
                inner.epoch = inner.epoch.saturating_add(1);
                drop(inner);
                self.cv.notify_all();
                return Err(ClockError::Disrupted);
            }
            inner.anchor = now;
            inner.anchor_earliest_ns = earliest_ns;
            inner.anchor_latest_ns = latest_ns;
            inner.safe_earliest_ns = earliest_ns;
            inner.valid_anchor = true;
        }
        inner.forced_state = None;
        inner.free_running = false;
        let interval = self.evolve_at(&inner, now);
        drop(inner);
        self.cv.notify_all();
        self.emit("sync", &interval, None, false, None);
        Ok(())
    }
    pub fn reset(&self) -> Result<(), ClockError> {
        if !self.config.enabled {
            return Err(ClockError::Invalid("redix clock is in legacy mode".into()));
        }
        let mut inner = self.inner.lock().unwrap();
        inner.valid_anchor = false;
        inner.forced_state = None;
        inner.free_running = false;
        inner.epoch = inner.epoch.saturating_add(1);
        let interval = self.evolve_at(&inner, Instant::now());
        drop(inner);
        self.cv.notify_all();
        self.emit("reset", &interval, None, false, None);
        Ok(())
    }
    pub fn set_state(&self, state: ClockState) -> Result<(), ClockError> {
        if !self.config.enabled {
            return Err(ClockError::Invalid("redix clock is in legacy mode".into()));
        }
        let mut inner = self.inner.lock().unwrap();
        if state.trusted() && !inner.valid_anchor {
            return Err(ClockError::Invalid(
                "cannot enter trusted clock state without a synchronized interval".into(),
            ));
        }
        if state == ClockState::Disrupted {
            inner.valid_anchor = false;
            inner.epoch = inner.epoch.saturating_add(1);
        }
        inner.free_running = state == ClockState::FreeRunning;
        inner.forced_state = Some(state);
        let interval = self.evolve(&inner);
        drop(inner);
        self.cv.notify_all();
        self.emit("state", &interval, None, false, None);
        Ok(())
    }
    pub fn assign_commit_ts(&self) -> Result<i64, ClockError> {
        if !self.config.enabled {
            return Ok(self.sample().latest_ms());
        }
        let mut inner = self.inner.lock().unwrap();
        let interval = self.evolve_at(&inner, Instant::now());
        if !interval.trusted() {
            return Err(ClockError::Untrusted(interval.state));
        }
        let ts = interval
            .latest_ms()
            .max(inner.last_issued_ts_ms.saturating_add(1))
            .max(inner.last_commit_ts_ms);
        inner.last_issued_ts_ms = ts;
        Ok(ts)
    }
    pub fn commit_wait(
        &self,
        commit_ts_ms: i64,
        timeout_ms: Option<u64>,
    ) -> Result<u64, ClockError> {
        if !self.config.enabled {
            return Err(ClockError::Invalid("redix clock is in legacy mode".into()));
        }
        let limit = timeout_ms.unwrap_or(self.config.max_wait_ms);
        let commit_ns = commit_ts_ms.saturating_mul(1_000_000);
        let started = Instant::now();
        let deadline = started + Duration::from_millis(limit);
        let mut inner = self.inner.lock().unwrap();
        loop {
            let now = Instant::now();
            let interval = self.evolve_at(&inner, now);
            if !interval.trusted() {
                drop(inner);
                self.emit("reject", &interval, None, false, None);
                return Err(ClockError::Untrusted(interval.state));
            }
            if interval.earliest_ns > commit_ns {
                let waited = now.saturating_duration_since(started).as_millis() as u64;
                inner.last_commit_ts_ms = inner.last_commit_ts_ms.max(commit_ts_ms);
                drop(inner);
                self.emit(
                    "commit",
                    &interval,
                    Some(commit_ns),
                    true,
                    Some(interval.earliest_ns),
                );
                return Ok(waited);
            }
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                let waited_ms = started.elapsed().as_millis() as u64;
                return Err(ClockError::Timeout {
                    waited_ms,
                    commit_ts_ms,
                });
            }
            let delta_ns = (commit_ns as i128 - interval.earliest_ns as i128 + 1).max(1);
            let rate = 1_000_000i128 - self.config.drift_ppm as i128;
            let wait_ns =
                ((delta_ns * 1_000_000 + rate - 1) / rate).clamp(1, i128::from(u64::MAX)) as u64;
            let wait = Duration::from_nanos(wait_ns).min(remaining);
            let (guard, _) = self
                .cv
                .wait_timeout(inner, wait)
                .unwrap_or_else(|e| e.into_inner());
            inner = guard;
        }
    }
    pub fn wait_commit_and_timestamp(&self) -> Result<i64, ClockError> {
        let ts = self.assign_commit_ts()?;
        self.commit_wait(ts, None)?;
        Ok(ts)
    }
    pub fn fencing_token(&self) -> Result<u64, ClockError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if self.config.enabled {
            let interval = self.evolve_at(&inner, Instant::now());
            if !interval.trusted() {
                return Err(ClockError::Untrusted(interval.state));
            }
        }
        let epoch_base = (inner.epoch.min(u32::MAX as u64)) << 32;
        let next = inner
            .last_token
            .saturating_add(1)
            .max(epoch_base.saturating_add(1));
        inner.last_token = next;
        Ok(next)
    }
    /// Advance the monotonic fencing token floor after recovering or replicating leases.
    pub fn raise_fencing_token(&self, min_token: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if min_token > inner.last_token {
            inner.last_token = min_token;
        }
    }
    pub fn last_commit_ts_ms(&self) -> i64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .last_commit_ts_ms
    }
    pub fn epoch(&self) -> u64 {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).epoch
    }
}
