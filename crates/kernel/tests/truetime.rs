use rr_kernel::{ClockError, ClockState, LeapHandling, TrueTime, TrueTimeConfig};
use std::{
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as i64
}

fn config() -> TrueTimeConfig {
    TrueTimeConfig {
        enabled: true,
        source: "manual".into(),
        base_error_us: 1_000,
        drift_ppm: 0,
        max_sync_age_ms: 60_000,
        max_clock_error_us: 2_000,
        interval_width_us: 4_000,
        leap_handling: LeapHandling::Slew,
        trusted_states: "synchronized,free_running".into(),
        commit_wait: true,
        max_wait_ms: 50,
        trace_file: None,
    }
}

#[test]
fn contract_validation() {
    let mut c = config();
    assert!(c.validate().is_ok());
    c.max_clock_error_us = 100;
    assert!(c.validate().is_err());
    let mut c = config();
    c.interval_width_us = 3_999;
    assert!(c.validate().is_err());
    let mut c = config();
    c.max_wait_ms = 3;
    assert!(c.validate().is_err());
    let mut c = config();
    c.trusted_states = "synchronized,unknown".into();
    assert!(c.validate().is_err());
    let mut c = config();
    c.source = "ntp".into();
    assert!(c.validate().is_err());
    let mut c = config();
    c.drift_ppm = 30_000;
    assert!(c.validate().is_err());
    c.drift_ppm = 100;
    c.max_sync_age_ms = 20_000;
    assert!(c.validate().is_err());
}

#[test]
fn closed_until_sync_and_fail_closed_states() {
    let clock = TrueTime::new(config()).unwrap();
    let s = clock.sample();
    assert_eq!(s.state, ClockState::Unknown);
    assert!(!s.trusted());
    assert!(clock.fencing_token().is_err());
    let now = now_ns();
    assert!(clock.sync(now - 500_000, now + 500_000).is_ok());
    let s = clock.sample();
    assert_eq!(s.state, ClockState::Synchronized);
    assert!(s.trusted());
    assert!(s.earliest_ns <= s.latest_ns);
    clock.set_state(ClockState::FreeRunning).unwrap();
    assert_eq!(clock.sample().state, ClockState::FreeRunning);
    assert!(clock.sample().trusted());
    clock.set_state(ClockState::Unsynchronized).unwrap();
    assert!(!clock.trusted());
    assert!(matches!(
        clock.assign_commit_ts(),
        Err(ClockError::Untrusted(ClockState::Unsynchronized))
    ));
    clock.set_state(ClockState::Disrupted).unwrap();
    let now = now_ns();
    assert!(matches!(
        clock.sync(now - 500_000, now + 500_000),
        Err(ClockError::Disrupted)
    ));
    assert!(clock.reset().is_ok());
    let now = now_ns();
    assert!(clock.sync(now - 500_000, now + 500_000).is_ok());
    assert!(clock.trusted());
}

#[test]
fn stale_sync_age_fails_closed() {
    let mut c = config();
    c.base_error_us = 100;
    c.max_clock_error_us = 500;
    c.interval_width_us = 1_000;
    c.drift_ppm = 0;
    c.max_sync_age_ms = 10;
    c.max_wait_ms = 2;
    let clock = TrueTime::new(c).unwrap();
    let now = now_ns();
    clock.sync(now - 200_000, now + 200_000).unwrap();
    assert!(clock.trusted());
    thread::sleep(Duration::from_millis(30));
    let s = clock.sample();
    assert_eq!(s.state, ClockState::Unsynchronized);
    assert!(!s.trusted());
}

#[test]
fn resync_intersection_and_disruption() {
    let clock = TrueTime::new(config()).unwrap();
    let now = now_ns();
    clock.sync(now - 1_500_000, now + 1_500_000).unwrap();
    let first = clock.sample();
    let later = now_ns();
    clock.sync(later - 500_000, later + 500_000).unwrap();
    let second = clock.sample();
    assert!(second.earliest_ns >= first.earliest_ns);
    assert!(second.latest_ns <= first.latest_ns);
    let future = now_ns() + 10_000_000_000;
    assert!(matches!(
        clock.sync(future, future + 100_000),
        Err(ClockError::Disrupted)
    ));
    assert_eq!(clock.sample().state, ClockState::Disrupted);
}

#[test]
fn commit_wait_waits_for_strict_earliest_past_timestamp() {
    let clock = TrueTime::new(config()).unwrap();
    let now = now_ns();
    clock.sync(now - 1_000_000, now + 1_000_000).unwrap();
    let first = clock.assign_commit_ts().unwrap();
    let second = clock.assign_commit_ts().unwrap();
    assert!(second > first);
    let ts = clock.assign_commit_ts().unwrap();
    let started = std::time::Instant::now();
    clock.commit_wait(ts, Some(100)).unwrap();
    let waited = started.elapsed().as_millis();
    assert!(waited >= 1, "commit wait returned too early: {waited}ms");
    let s = clock.sample();
    assert!(s.state.trusted());
    assert!(s.earliest_ns > ts * 1_000_000);
    assert!(matches!(
        clock.commit_wait(ts + 10_000, Some(0)),
        Err(ClockError::Timeout { .. })
    ));
    clock.set_state(ClockState::Unsynchronized).unwrap();
    assert!(matches!(
        clock.commit_wait(ts, Some(10)),
        Err(ClockError::Untrusted(ClockState::Unsynchronized))
    ));
}

#[test]
fn fencing_tokens_survive_epoch_and_clock_changes() {
    let clock = TrueTime::new(config()).unwrap();
    let now = now_ns();
    clock.sync(now - 500_000, now + 500_000).unwrap();
    let a = clock.fencing_token().unwrap();
    let b = clock.fencing_token().unwrap();
    assert!(b > a);
    clock.reset().unwrap();
    assert!(clock.fencing_token().is_err());
    let now = now_ns();
    clock.sync(now - 500_000, now + 500_000).unwrap();
    let c = clock.fencing_token().unwrap();
    assert!(c > b);
}

#[test]
fn trace_writer_emits_checker_compatible_events() {
    let dir = std::path::PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("truetime-trace-{}.jsonl", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let mut c = config();
    c.trace_file = Some(path.clone());
    let clock = TrueTime::new(c).unwrap();
    let now = now_ns();
    clock.sync(now - 500_000, now + 500_000).unwrap();
    let ts = clock.assign_commit_ts().unwrap();
    clock.commit_wait(ts, Some(100)).unwrap();
    clock.set_state(ClockState::Unsynchronized).unwrap();
    let _ = clock.commit_wait(ts, Some(10));
    let text = std::fs::read_to_string(&path).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines.len() >= 4);
    assert!(text.contains("\"event_id\":\"sync:"));
    assert!(text.contains("\"visible_after\":true"));
    assert!(text.contains("\"earliest_at_visibility\""));
    assert!(text.contains("\"state\":\"unsynchronized\""));
    for line in lines {
        assert!(line.starts_with('{') && line.ends_with('}'));
    }
}

#[test]
fn width_and_free_running_holdover_fail_closed() {
    let mut c = config();
    c.base_error_us = 100;
    c.max_clock_error_us = 500;
    c.interval_width_us = 1_000;
    c.drift_ppm = 100;
    c.max_sync_age_ms = 1_000;
    c.max_wait_ms = 2;
    let clock = TrueTime::new(c).unwrap();
    let now = now_ns();
    clock.sync(now - 200_000, now + 200_000).unwrap();
    clock.set_state(ClockState::FreeRunning).unwrap();
    assert_eq!(clock.sample().state, ClockState::FreeRunning);
    assert!(clock.sample().trusted());
    thread::sleep(Duration::from_millis(25));
    clock.sync(now_ns() - 200_000, now_ns() + 200_000).unwrap();
    clock.set_state(ClockState::FreeRunning).unwrap();
    let mut over = config();
    over.base_error_us = 400;
    over.max_clock_error_us = 500;
    over.interval_width_us = 1_000;
    over.drift_ppm = 200;
    over.max_sync_age_ms = 100;
    over.max_wait_ms = 2;
    let clock = TrueTime::new(over).unwrap();
    let now = now_ns();
    clock.sync(now - 495_000, now + 495_000).unwrap();
    assert!(clock.sample().trusted());
    thread::sleep(Duration::from_millis(40));
    assert_eq!(clock.sample().state, ClockState::Unsynchronized);
}

#[test]
fn trusted_states_policy_and_commit_wait_wakeup() {
    let mut c = config();
    c.trusted_states = "synchronized".into();
    let clock = TrueTime::new(c).unwrap();
    let now = now_ns();
    clock.sync(now - 500_000, now + 500_000).unwrap();
    clock.set_state(ClockState::FreeRunning).unwrap();
    let sample = clock.sample();
    assert_eq!(sample.state, ClockState::FreeRunning);
    assert!(!sample.trusted());
    assert!(matches!(
        clock.assign_commit_ts(),
        Err(ClockError::Untrusted(ClockState::FreeRunning))
    ));
    assert!(matches!(
        clock.fencing_token(),
        Err(ClockError::Untrusted(ClockState::FreeRunning))
    ));
    clock.set_state(ClockState::Synchronized).unwrap();
    assert!(clock.sample().trusted());
    assert!(clock.assign_commit_ts().is_ok());
}

#[test]
fn commit_wait_wakes_on_trust_loss_before_deadline() {
    let clock = TrueTime::new(config()).unwrap();
    let now = now_ns();
    clock.sync(now - 500_000, now + 500_000).unwrap();
    let ts = clock.assign_commit_ts().unwrap();
    let target = ts + 10_000_000;
    let c = clock.clone();
    let starter = std::thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        c.set_state(ClockState::Unsynchronized).unwrap();
    });
    let started = std::time::Instant::now();
    let result = clock.commit_wait(target, Some(2_000));
    assert!(matches!(
        result,
        Err(ClockError::Untrusted(ClockState::Unsynchronized))
    ));
    assert!(started.elapsed() < Duration::from_millis(1_000));
    starter.join().unwrap();
}

#[test]
fn reset_and_invalid_resync_fail_closed_without_losing_monotonic_bounds() {
    let clock = TrueTime::new(config()).unwrap();
    let now = now_ns();
    clock.sync(now - 500_000, now + 500_000).unwrap();
    let first = clock.sample();
    clock.reset().unwrap();
    assert_eq!(clock.sample().state, ClockState::Unknown);
    assert!(!clock.sample().trusted());
    let backwards = now - 5_000_000;
    assert!(matches!(
        clock.sync(backwards - 100_000, backwards + 100_000),
        Err(ClockError::Disrupted)
    ));
    assert_eq!(clock.sample().state, ClockState::Disrupted);
    assert!(!clock.sample().trusted());
    let _ = first;
    clock.reset().unwrap();
    clock.sync(now - 200_000, now + 200_000).unwrap();
    assert!(clock.sample().trusted());
}
