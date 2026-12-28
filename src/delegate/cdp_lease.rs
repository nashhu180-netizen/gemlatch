use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::runtime_state::{
    make_directory, process_identity, unix_now, validate_task_id, worker_may_be_alive, write_json,
};

const MAX_LEASE_RECORD_BYTES: usize = 64 * 1024;
const UI_DISPATCH_POLL_MS: u64 = 50;
const LOCK_TICKET_STALE_SEC: u64 = 300;
const LOCK_TELEMETRY_MAX_BYTES: u64 = 512 * 1024;
static LOCK_TICKET_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DispatchPriority {
    High = 0,
    Low = 1,
}

impl DispatchPriority {
    fn as_str(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Low => "low",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct QueueTicket {
    priority: u8,
    ts_ms: u64,
    pid: u32,
    seq: u64,
}

fn parse_ticket_name(name: &str) -> Option<QueueTicket> {
    let stem = name.strip_suffix(".ticket")?;
    let mut parts = stem.split('-');
    let priority = parts.next()?.parse::<u8>().ok()?;
    let ts_ms = parts.next()?.parse::<u64>().ok()?;
    let pid = parts.next()?.parse::<u32>().ok()?;
    let seq = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    Some(QueueTicket {
        priority,
        ts_ms,
        pid,
        seq,
    })
}

struct TicketGuard {
    path: PathBuf,
    ticket: QueueTicket,
}

impl TicketGuard {
    fn create(queue_dir: &Path, priority: DispatchPriority) -> io::Result<Self> {
        let dir = make_directory(queue_dir)?;
        let ts_ms = dispatch_clock_ms();
        let pid = std::process::id();
        let seq = LOCK_TICKET_SEQ.fetch_add(1, Ordering::Relaxed) % 1_000_000;
        let prio = priority as u8;
        let name = format!("{prio}-{ts_ms:016}-{pid}-{seq:06}.ticket");
        let path = dir.join(name);
        let mut f = OpenOptions::new().write(true).create_new(true).open(&path)?;
        let _ = f.write_all(pid.to_string().as_bytes());
        Ok(Self {
            path,
            ticket: QueueTicket {
                priority: prio,
                ts_ms,
                pid,
                seq,
            },
        })
    }
}

impl Drop for TicketGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn has_earlier_live_ticket(queue_dir: &Path, me: &QueueTicket) -> bool {
    let Ok(entries) = fs::read_dir(queue_dir) else {
        return false;
    };
    let now_ms = dispatch_clock_ms();
    let stale_ms = LOCK_TICKET_STALE_SEC.saturating_mul(1000);
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(other) = parse_ticket_name(name) else {
            continue;
        };
        if other.pid == me.pid && other.seq == me.seq && other.ts_ms == me.ts_ms {
            continue;
        }
        let is_stale = now_ms.saturating_sub(other.ts_ms) > stale_ms;
        let is_dead = other.pid != std::process::id() && !worker_may_be_alive(other.pid, None);
        if is_stale || is_dead {
            let _ = fs::remove_file(&path);
            continue;
        }
        if (other.priority, other.ts_ms, other.pid, other.seq)
            < (me.priority, me.ts_ms, me.pid, me.seq)
        {
            return true;
        }
    }
    false
}

fn append_lock_telemetry(
    path: &Path,
    cdp_port: u16,
    priority: DispatchPriority,
    wait_ms: u64,
    hold_ms: u64,
) {
    if let Ok(meta) = fs::symlink_metadata(path)
        && meta.file_type().is_file()
        && meta.len() > LOCK_TELEMETRY_MAX_BYTES
    {
        let _ = OpenOptions::new().write(true).truncate(true).open(path);
    }
    let line = format!(
        "{}\n",
        serde_json::json!({
            "ts_unix": unix_now(),
            "cdp_port": cdp_port,
            "pid": std::process::id(),
            "priority": priority.as_str(),
            "wait_ms": wait_ms,
            "hold_ms": hold_ms,
        })
    );
    if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
        let _ = file.write_all(line.as_bytes());
    }
}

static IN_PROCESS_TARGETS: LazyLock<Mutex<HashSet<(PathBuf, String)>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

type UiDispatchLockMap = HashMap<(PathBuf, u16), Arc<tokio::sync::Mutex<()>>>;

static IN_PROCESS_UI_LOCKS: LazyLock<Mutex<UiDispatchLockMap>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CdpTargetLeaseRecord {
    pub cdp_port: u16,
    pub target_id: String,
    pub task_id: String,
    pub batch_id: Option<String>,
    pub pid: u32,
    pub process_identity: Option<String>,
    pub acquired_unix: u64,
    pub expires_unix: u64,
}

pub fn default_lease_dir(cdp_port: u16) -> PathBuf {
    resolve_lease_dir(
        cdp_port,
        std::env::var_os("GEMLATCH_CDP_LEASE_DIR").map(PathBuf::from),
        std::env::var_os("XDG_RUNTIME_DIR").map(PathBuf::from),
        std::env::var_os("HOME").map(PathBuf::from),
        std::env::temp_dir(),
    )
}

fn resolve_lease_dir(
    cdp_port: u16,
    explicit_dir: Option<PathBuf>,
    xdg_runtime_dir: Option<PathBuf>,
    home_dir: Option<PathBuf>,
    temp_dir: PathBuf,
) -> PathBuf {
    if let Some(dir) = explicit_dir.filter(|p| !p.as_os_str().is_empty()) {
        return dir.join(cdp_port.to_string());
    }
    #[cfg(unix)]
    {
        if let Some(dir) = xdg_runtime_dir.filter(|p| !p.as_os_str().is_empty()) {
            return dir.join("gemlatch-cdp-leases").join(cdp_port.to_string());
        }
        if let Some(dir) = home_dir.filter(|p| !p.as_os_str().is_empty()) {
            return dir
                .join(".cache")
                .join("gemlatch")
                .join("cdp-leases")
                .join(cdp_port.to_string());
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (xdg_runtime_dir, home_dir);
    }
    temp_dir
        .join("gemlatch-cdp-leases")
        .join(cdp_port.to_string())
}

fn sha256_hex(input: &str) -> String {
    Sha256::digest(input.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

struct InProcessTargetReservation {
    key: Option<(PathBuf, String)>,
}

impl InProcessTargetReservation {
    fn acquire(key: (PathBuf, String)) -> Option<Self> {
        let mut held = IN_PROCESS_TARGETS
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        if held.insert(key.clone()) {
            Some(Self { key: Some(key) })
        } else {
            None
        }
    }

    fn take(mut self) -> (PathBuf, String) {
        self.key.take().expect("reservation key already taken")
    }
}

impl Drop for InProcessTargetReservation {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            let mut held = IN_PROCESS_TARGETS
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            held.remove(&key);
        }
    }
}

fn read_existing_record(path: &Path) -> Option<CdpTargetLeaseRecord> {
    let meta = fs::symlink_metadata(path).ok()?;
    if !meta.file_type().is_file() {
        return None;
    }
    let file = File::open(path).ok()?;
    let mut bytes = Vec::new();
    file.take(MAX_LEASE_RECORD_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > MAX_LEASE_RECORD_BYTES {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

pub struct CdpTargetLease {
    key: (PathBuf, String),
    lock_file: File,
    meta_path: PathBuf,
    record: CdpTargetLeaseRecord,
}

impl CdpTargetLease {
    pub fn try_acquire(
        cdp_port: u16,
        target_id: &str,
        task_id: &str,
        batch_id: Option<&str>,
        ttl_sec: u64,
    ) -> io::Result<Option<Self>> {
        let dir = default_lease_dir(cdp_port);
        Self::try_acquire_in_dir(&dir, cdp_port, target_id, task_id, batch_id, ttl_sec)
    }

    pub fn try_acquire_in_dir(
        dir: &Path,
        cdp_port: u16,
        target_id: &str,
        task_id: &str,
        batch_id: Option<&str>,
        ttl_sec: u64,
    ) -> io::Result<Option<Self>> {
        if target_id.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "CDP target_id must not be empty",
            ));
        }
        validate_task_id(task_id)?;

        let canonical_dir = make_directory(dir)?;
        let Some(reservation) =
            InProcessTargetReservation::acquire((canonical_dir.clone(), target_id.to_owned()))
        else {
            return Ok(None);
        };

        let digest = sha256_hex(target_id);
        let lock_path = canonical_dir.join(format!("{digest}.lock"));
        let meta_path = canonical_dir.join(format!("{digest}.json"));

        if let Ok(meta) = fs::symlink_metadata(&lock_path)
            && !meta.file_type().is_file()
        {
            return Err(io::Error::other(
                "CDP lease lock path must be a regular file",
            ));
        }
        if let Ok(meta) = fs::symlink_metadata(&meta_path)
            && !meta.file_type().is_file()
        {
            return Err(io::Error::other(
                "CDP lease metadata path must be a regular file",
            ));
        }

        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;

        match lock_file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(err)) => return Err(err),
        }

        let now = unix_now();
        let pid = std::process::id();
        if let Some(existing) = read_existing_record(&meta_path)
            && existing.pid != pid
            && existing.expires_unix > now
            && worker_may_be_alive(existing.pid, existing.process_identity.as_deref())
        {
            let _ = lock_file.unlock();
            return Ok(None);
        }

        let record = CdpTargetLeaseRecord {
            cdp_port,
            target_id: target_id.to_owned(),
            task_id: task_id.to_owned(),
            batch_id: batch_id.map(str::to_owned),
            pid,
            process_identity: process_identity(pid),
            acquired_unix: now,
            expires_unix: now.saturating_add(ttl_sec.max(1)),
        };
        if let Err(err) = write_json(&meta_path, &record) {
            let _ = lock_file.unlock();
            return Err(err);
        }

        Ok(Some(Self {
            key: reservation.take(),
            lock_file,
            meta_path,
            record,
        }))
    }

    pub fn target_id(&self) -> &str {
        &self.record.target_id
    }

    pub fn record(&self) -> &CdpTargetLeaseRecord {
        &self.record
    }
}

impl Drop for CdpTargetLease {
    fn drop(&mut self) {
        match fs::remove_file(&self.meta_path) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(_) => {}
        }
        let _ = self.lock_file.unlock();
        let mut held = IN_PROCESS_TARGETS
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        held.remove(&self.key);
    }
}

fn dispatch_clock_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub struct CdpUiDispatchGuard {
    lock_file: File,
    _in_process_guard: Option<tokio::sync::OwnedMutexGuard<()>>,
    acquired_at: Instant,
    wait_ms: u64,
    priority: DispatchPriority,
    cdp_port: u16,
    telemetry_path: PathBuf,
}

impl CdpUiDispatchGuard {
    /// Keep the cooldown across CLI exits. The next holder waits under the same
    /// OS lock while the sender immediately starts monitoring its own tab.
    pub async fn release_after_send(mut self, stagger_ms: u64) {
        if stagger_ms == 0 {
            return;
        }
        let next = dispatch_clock_ms().saturating_add(stagger_ms);
        let saved = self
            .lock_file
            .rewind()
            .and_then(|_| self.lock_file.write_all(&next.to_le_bytes()));
        if saved.is_err() {
            tokio::time::sleep(Duration::from_millis(stagger_ms)).await;
        }
    }

    pub async fn acquire(cdp_port: u16, timeout: Duration) -> io::Result<Self> {
        Self::acquire_with_priority(cdp_port, timeout, DispatchPriority::High).await
    }

    pub async fn acquire_with_priority(
        cdp_port: u16,
        timeout: Duration,
        priority: DispatchPriority,
    ) -> io::Result<Self> {
        let dir = default_lease_dir(cdp_port);
        Self::acquire_in_dir_with_priority(&dir, cdp_port, timeout, priority).await
    }

    pub async fn acquire_in_dir(dir: &Path, cdp_port: u16, timeout: Duration) -> io::Result<Self> {
        Self::acquire_in_dir_with_priority(dir, cdp_port, timeout, DispatchPriority::High).await
    }

    pub async fn acquire_in_dir_with_priority(
        dir: &Path,
        cdp_port: u16,
        timeout: Duration,
        priority: DispatchPriority,
    ) -> io::Result<Self> {
        let canonical_dir = make_directory(dir)?;
        let wait_started = Instant::now();
        let deadline = tokio::time::Instant::now() + timeout;
        let queue_dir = canonical_dir.join("lock-queue");
        let _ticket = TicketGuard::create(&queue_dir, priority)?;
        let telemetry_path = canonical_dir.join(format!("lock-hold-{cdp_port}.jsonl"));

        let mutex = {
            let mut map = IN_PROCESS_UI_LOCKS
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            map.entry((canonical_dir.clone(), cdp_port))
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
                .clone()
        };

        let lock_path = canonical_dir.join(format!("ui-dispatch-{cdp_port}.lock"));
        if let Ok(meta) = fs::symlink_metadata(&lock_path)
            && !meta.file_type().is_file()
        {
            return Err(io::Error::other(
                "CDP UI dispatch lock path must be a regular file",
            ));
        }

        let lock_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)?;

        loop {
            if has_earlier_live_ticket(&queue_dir, &_ticket.ticket) {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "timed out waiting for CDP UI dispatch priority queue",
                    ));
                }
                let sleep_for = Duration::from_millis(UI_DISPATCH_POLL_MS)
                    .min(deadline.saturating_duration_since(now));
                tokio::time::sleep(sleep_for).await;
                continue;
            }
            let Ok(in_process_guard) = mutex.clone().try_lock_owned() else {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "timed out waiting for in-process CDP UI dispatch lock",
                    ));
                }
                let sleep_for = Duration::from_millis(UI_DISPATCH_POLL_MS)
                    .min(deadline.saturating_duration_since(now));
                tokio::time::sleep(sleep_for).await;
                continue;
            };
            if has_earlier_live_ticket(&queue_dir, &_ticket.ticket) {
                drop(in_process_guard);
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "timed out waiting for CDP UI dispatch priority queue",
                    ));
                }
                let sleep_for = Duration::from_millis(UI_DISPATCH_POLL_MS)
                    .min(deadline.saturating_duration_since(now));
                tokio::time::sleep(sleep_for).await;
                continue;
            }
            match lock_file.try_lock() {
                Ok(()) => {
                    let mut guard = Self {
                        lock_file,
                        _in_process_guard: Some(in_process_guard),
                        acquired_at: Instant::now(),
                        wait_ms: wait_started.elapsed().as_millis() as u64,
                        priority,
                        cdp_port,
                        telemetry_path,
                    };
                    if guard.lock_file.metadata()?.len() != 0 {
                        let mut bytes = [0; 8];
                        guard.lock_file.read_exact(&mut bytes)?;
                        let delay = u64::from_le_bytes(bytes).saturating_sub(dispatch_clock_ms());
                        if delay > 0 {
                            tokio::time::timeout_at(
                                deadline,
                                tokio::time::sleep(Duration::from_millis(delay)),
                            )
                            .await
                            .map_err(|_| {
                                io::Error::new(io::ErrorKind::TimedOut, "CDP UI dispatch cooldown")
                            })?;
                        }
                    }
                    guard.acquired_at = Instant::now();
                    guard.wait_ms = wait_started.elapsed().as_millis() as u64;
                    return Ok(guard);
                }
                Err(TryLockError::WouldBlock) => {
                    drop(in_process_guard);
                    let now = tokio::time::Instant::now();
                    if now >= deadline {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "timed out waiting for OS CDP UI dispatch lock",
                        ));
                    }
                    let sleep_for = Duration::from_millis(UI_DISPATCH_POLL_MS)
                        .min(deadline.saturating_duration_since(now));
                    tokio::time::sleep(sleep_for).await;
                }
                Err(TryLockError::Error(err)) => return Err(err),
            }
        }
    }
}

impl Drop for CdpUiDispatchGuard {
    fn drop(&mut self) {
        let hold_ms = self.acquired_at.elapsed().as_millis() as u64;
        let _ = self._in_process_guard.take();
        let _ = self.lock_file.unlock();
        append_lock_telemetry(
            &self.telemetry_path,
            self.cdp_port,
            self.priority,
            self.wait_ms,
            hold_ms,
        );
    }
}

const BREAKER_WINDOW_SECS: u64 = 120;
const TRANSIENT_BREAKER_THRESHOLD: u32 = 2;
const TRANSIENT_BREAKER_MAX_TTL_SECS: u64 = 25;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BreakerSeverity {
    Hard,
    Transient,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CircuitBreakerState {
    pub cdp_port: u16,
    pub exit_code: i32,
    pub reason: String,
    pub tripped_unix: u64,
    pub expires_unix: u64,
    #[serde(default)]
    pub consecutive_failures: u32,
    #[serde(default)]
    pub window_expires_unix: u64,
}

fn circuit_breaker_path(dir: &Path, cdp_port: u16) -> PathBuf {
    dir.join(format!("circuit-breaker-{cdp_port}.json"))
}

pub fn circuit_breaker_ttl_secs() -> u64 {
    std::env::var("GEMLATCH_CIRCUIT_BREAKER_SEC")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(60)
        .clamp(0, 600)
}

pub fn check_circuit_breaker(cdp_port: u16) -> Option<CircuitBreakerState> {
    if circuit_breaker_ttl_secs() == 0 {
        return None;
    }
    let dir = default_lease_dir(cdp_port);
    check_circuit_breaker_in_dir(&dir, cdp_port)
}

pub fn check_circuit_breaker_in_dir(dir: &Path, cdp_port: u16) -> Option<CircuitBreakerState> {
    let path = circuit_breaker_path(dir, cdp_port);
    let meta = fs::symlink_metadata(&path).ok()?;
    if !meta.file_type().is_file() || meta.len() > MAX_LEASE_RECORD_BYTES as u64 {
        return None;
    }
    let raw = fs::read_to_string(&path).ok()?;
    let state: CircuitBreakerState = serde_json::from_str(&raw).ok()?;
    let now = unix_now();
    if state.expires_unix > now {
        Some(state)
    } else if state.window_expires_unix > now {
        None
    } else {
        let _ = fs::remove_file(&path);
        None
    }
}

pub fn trip_circuit_breaker(cdp_port: u16, exit_code: i32, reason: &str) {
    let ttl_sec = circuit_breaker_ttl_secs();
    if ttl_sec == 0 {
        return;
    }
    let dir = default_lease_dir(cdp_port);
    trip_circuit_breaker_in_dir(&dir, cdp_port, ttl_sec, exit_code, reason);
}

pub fn trip_circuit_breaker_in_dir(
    dir: &Path,
    cdp_port: u16,
    ttl_sec: u64,
    exit_code: i32,
    reason: &str,
) {
    let _ = record_circuit_breaker_failure_in_dir(
        dir,
        cdp_port,
        ttl_sec,
        exit_code,
        reason,
        BreakerSeverity::Hard,
    );
}

pub fn record_circuit_breaker_failure(
    cdp_port: u16,
    exit_code: i32,
    reason: &str,
    severity: BreakerSeverity,
) -> bool {
    let ttl_sec = circuit_breaker_ttl_secs();
    if ttl_sec == 0 {
        return false;
    }
    let dir = default_lease_dir(cdp_port);
    record_circuit_breaker_failure_in_dir(&dir, cdp_port, ttl_sec, exit_code, reason, severity)
}

pub fn record_circuit_breaker_failure_in_dir(
    dir: &Path,
    cdp_port: u16,
    ttl_sec: u64,
    exit_code: i32,
    reason: &str,
    severity: BreakerSeverity,
) -> bool {
    if ttl_sec == 0 {
        return false;
    }
    let Ok(canonical_dir) = make_directory(dir) else {
        return false;
    };
    let path = circuit_breaker_path(&canonical_dir, cdp_port);
    let now = unix_now();
    let prev = fs::symlink_metadata(&path)
        .ok()
        .filter(|m| m.file_type().is_file() && m.len() <= MAX_LEASE_RECORD_BYTES as u64)
        .and_then(|_| fs::read_to_string(&path).ok())
        .and_then(|raw| serde_json::from_str::<CircuitBreakerState>(&raw).ok())
        .filter(|s| s.expires_unix > now || s.window_expires_unix > now);
    let prev_expires = prev.as_ref().map_or(0, |s| s.expires_unix);
    let count = prev.map_or(1, |s| s.consecutive_failures.saturating_add(1));
    let threshold = match severity {
        BreakerSeverity::Hard => 1,
        BreakerSeverity::Transient => TRANSIENT_BREAKER_THRESHOLD,
    };
    let tripped = count >= threshold;
    let expires_unix = if tripped {
        let effective_ttl = match severity {
            BreakerSeverity::Hard => ttl_sec,
            BreakerSeverity::Transient => ttl_sec.min(TRANSIENT_BREAKER_MAX_TTL_SECS),
        };
        now.saturating_add(effective_ttl).max(prev_expires)
    } else {
        prev_expires
    };
    let window_expires_unix = expires_unix.max(now).saturating_add(BREAKER_WINDOW_SECS);
    let trimmed: String = reason.chars().take(240).collect();
    let state = CircuitBreakerState {
        cdp_port,
        exit_code,
        reason: trimmed,
        tripped_unix: now,
        expires_unix,
        consecutive_failures: count,
        window_expires_unix,
    };
    let _ = write_json(&path, &state);
    tripped || expires_unix > now
}

pub fn reset_circuit_breaker(cdp_port: u16) {
    let dir = default_lease_dir(cdp_port);
    reset_circuit_breaker_in_dir(&dir, cdp_port);
}

pub fn reset_circuit_breaker_in_dir(dir: &Path, cdp_port: u16) {
    let path = circuit_breaker_path(dir, cdp_port);
    let _ = fs::remove_file(path);
}

#[cfg(test)]
mod tests {
    use std::process::{Child, Command, Stdio};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tempfile::tempdir;

    use super::*;

    struct ChildGuard(Child);

    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn spawn_sleeping_child() -> ChildGuard {
        #[cfg(windows)]
        let mut cmd = {
            let mut c = Command::new("ping");
            c.args(["-n", "15", "127.0.0.1"]);
            c
        };
        #[cfg(not(windows))]
        let mut cmd = {
            let mut c = Command::new("sleep");
            c.arg("15");
            c
        };
        let child = cmd
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn sleeping child process");
        ChildGuard(child)
    }

    #[test]
    fn in_process_target_lease_excludes_concurrent_acquire_and_releases_on_drop() {
        let dir = tempdir().unwrap();
        let first = CdpTargetLease::try_acquire_in_dir(
            dir.path(),
            9222,
            "TARGET_ABC",
            "t_1111",
            Some("batch_1"),
            60,
        )
        .unwrap()
        .expect("first lease must succeed");
        assert_eq!(first.target_id(), "TARGET_ABC");
        assert_eq!(first.record().task_id, "t_1111");
        assert_eq!(first.record().batch_id.as_deref(), Some("batch_1"));
        assert_eq!(first.record().cdp_port, 9222);

        let second =
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, "TARGET_ABC", "t_2222", None, 60)
                .unwrap();
        assert!(second.is_none(), "second acquire must fail closed");

        // Different target in same directory succeeds independently.
        let other =
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, "TARGET_XYZ", "t_2222", None, 60)
                .unwrap();
        assert!(other.is_some());

        drop(first);

        let reacquired =
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, "TARGET_ABC", "t_3333", None, 60)
                .unwrap()
                .expect("reacquire after drop must succeed");
        assert_eq!(reacquired.record().task_id, "t_3333");

        // Invalid inputs are rejected.
        assert!(
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, "   ", "t_4444", None, 60)
                .is_err()
        );
        assert!(
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, "TARGET_Z", "../bad", None, 60)
                .is_err()
        );
    }

    #[test]
    fn live_foreign_pid_fails_closed_while_dead_pid_and_expired_lease_are_reclaimed() {
        let dir = tempdir().unwrap();
        let canonical = make_directory(dir.path()).unwrap();
        let target_id = "TARGET_RECOVERY";
        let meta_path = canonical.join(format!("{}.json", sha256_hex(target_id)));

        // Live foreign PID + unexpired TTL => must fail closed (Ok(None)).
        let mut child = spawn_sleeping_child();
        let foreign_pid = child.0.id();
        let foreign_identity = process_identity(foreign_pid);
        let live_record = CdpTargetLeaseRecord {
            cdp_port: 9222,
            target_id: target_id.into(),
            task_id: "t_aaaa".into(),
            batch_id: None,
            pid: foreign_pid,
            process_identity: foreign_identity.clone(),
            acquired_unix: unix_now(),
            expires_unix: unix_now().saturating_add(300),
        };
        write_json(&meta_path, &live_record).unwrap();

        let blocked =
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, target_id, "t_bbbb", None, 60)
                .unwrap();
        assert!(
            blocked.is_none(),
            "live foreign PID metadata must fail closed"
        );

        // Live foreign PID + expired timestamp => safely reclaimed.
        let expired_record = CdpTargetLeaseRecord {
            expires_unix: unix_now().saturating_sub(10),
            ..live_record.clone()
        };
        write_json(&meta_path, &expired_record).unwrap();

        let reclaimed_expired =
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, target_id, "t_cccc", None, 60)
                .unwrap()
                .expect("expired foreign lease must be reclaimed");
        assert_eq!(reclaimed_expired.record().pid, std::process::id());
        drop(reclaimed_expired);

        // Kill child so foreign_pid is now dead, write unexpired metadata => safely reclaimed.
        let _ = child.0.kill();
        let _ = child.0.wait();
        let dead_record = CdpTargetLeaseRecord {
            cdp_port: 9222,
            target_id: target_id.into(),
            task_id: "t_dddd".into(),
            batch_id: None,
            pid: foreign_pid,
            process_identity: foreign_identity,
            acquired_unix: unix_now(),
            expires_unix: unix_now().saturating_add(300),
        };
        write_json(&meta_path, &dead_record).unwrap();

        let reclaimed_dead =
            CdpTargetLease::try_acquire_in_dir(dir.path(), 9222, target_id, "t_eeee", None, 60)
                .unwrap()
                .expect("dead PID metadata must be reclaimed");
        assert_eq!(reclaimed_dead.record().task_id, "t_eeee");
    }

    #[tokio::test]
    async fn next_holder_observes_dispatch_cooldown_after_release() {
        let dir = tempdir().unwrap();
        let acquire = |timeout| CdpUiDispatchGuard::acquire_in_dir(dir.path(), 9222, timeout);
        let first = acquire(Duration::from_secs(1)).await.unwrap();
        first.release_after_send(250).await;
        let Err(err) = acquire(Duration::from_millis(10)).await else {
            panic!("next dispatch started during the cooldown");
        };
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        acquire(Duration::from_secs(2)).await.unwrap();
    }

    #[tokio::test]
    async fn ui_dispatch_guard_strictly_serializes_concurrent_tasks() {
        let dir = tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        let active = Arc::new(AtomicUsize::new(0));
        let overlaps = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..2 {
            let p = dir_path.clone();
            let active = active.clone();
            let overlaps = overlaps.clone();
            handles.push(tokio::spawn(async move {
                let _guard = CdpUiDispatchGuard::acquire_in_dir(&p, 9222, Duration::from_secs(5))
                    .await
                    .expect("acquire UI dispatch guard");
                let prev = active.fetch_add(1, Ordering::SeqCst);
                if prev > 0 {
                    overlaps.fetch_add(1, Ordering::SeqCst);
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                active.fetch_sub(1, Ordering::SeqCst);
            }));
        }

        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(overlaps.load(Ordering::SeqCst), 0);
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn resolve_lease_dir_prefers_explicit_then_stable_unix_dirs_over_tmpdir() {
        let explicit = PathBuf::from("/custom/leases");
        assert_eq!(
            resolve_lease_dir(
                9222,
                Some(explicit),
                Some(PathBuf::from("/run/user/1000")),
                Some(PathBuf::from("/home/u")),
                PathBuf::from("/tmp/a"),
            ),
            PathBuf::from("/custom/leases/9222")
        );

        #[cfg(unix)]
        {
            let xdg = PathBuf::from("/run/user/1000");
            assert_eq!(
                resolve_lease_dir(
                    9222,
                    None,
                    Some(xdg.clone()),
                    Some(PathBuf::from("/home/u")),
                    PathBuf::from("/tmp/script-a"),
                ),
                resolve_lease_dir(
                    9222,
                    None,
                    Some(xdg),
                    Some(PathBuf::from("/home/u")),
                    PathBuf::from("/tmp/script-b"),
                )
            );
            assert_eq!(
                resolve_lease_dir(
                    9222,
                    None,
                    None,
                    Some(PathBuf::from("/home/u")),
                    PathBuf::from("/tmp/script-a"),
                ),
                PathBuf::from("/home/u/.cache/gemlatch/cdp-leases/9222")
            );
        }

        assert_eq!(
            resolve_lease_dir(9222, None, None, None, PathBuf::from("/tmp/fallback")),
            PathBuf::from("/tmp/fallback/gemlatch-cdp-leases/9222")
        );
    }

    #[test]
    fn circuit_breaker_trips_expires_and_respects_zero_ttl() {
        let dir = tempdir().unwrap();
        assert!(check_circuit_breaker_in_dir(dir.path(), 9222).is_none());

        trip_circuit_breaker_in_dir(dir.path(), 9222, 0, 12, "disabled");
        assert!(!circuit_breaker_path(dir.path(), 9222).exists());
        assert!(check_circuit_breaker_in_dir(dir.path(), 9222).is_none());

        trip_circuit_breaker_in_dir(dir.path(), 9222, 60, 12, "send timeout");
        let active = check_circuit_breaker_in_dir(dir.path(), 9222).expect("active marker");
        assert_eq!(active.cdp_port, 9222);
        assert_eq!(active.exit_code, 12);
        assert_eq!(active.reason, "send timeout");

        let expired = CircuitBreakerState {
            cdp_port: 9222,
            exit_code: 13,
            reason: "stale".into(),
            tripped_unix: 1,
            expires_unix: unix_now().saturating_sub(1),
            consecutive_failures: 1,
            window_expires_unix: 0,
        };
        let path = circuit_breaker_path(dir.path(), 9222);
        write_json(&path, &expired).unwrap();
        assert!(check_circuit_breaker_in_dir(dir.path(), 9222).is_none());
        assert!(!path.exists());
    }

    #[test]
    fn circuit_breaker_transient_requires_two_failures_and_caps_ttl() {
        let dir = tempdir().unwrap();
        let path = circuit_breaker_path(dir.path(), 9222);

        let tripped1 = record_circuit_breaker_failure_in_dir(
            dir.path(),
            9222,
            60,
            13,
            "ui mode none",
            BreakerSeverity::Transient,
        );
        assert!(!tripped1);
        assert!(check_circuit_breaker_in_dir(dir.path(), 9222).is_none());
        assert!(path.exists());

        let now = unix_now();
        let tripped2 = record_circuit_breaker_failure_in_dir(
            dir.path(),
            9222,
            60,
            13,
            "ui mode none again",
            BreakerSeverity::Transient,
        );
        assert!(tripped2);
        let active = check_circuit_breaker_in_dir(dir.path(), 9222).expect("active after 2nd");
        assert_eq!(active.consecutive_failures, 2);
        assert!(active.expires_unix <= now + TRANSIENT_BREAKER_MAX_TTL_SECS + 1);
    }

    #[test]
    fn circuit_breaker_reset_clears_transient_count() {
        let dir = tempdir().unwrap();
        assert!(!record_circuit_breaker_failure_in_dir(
            dir.path(),
            9222,
            60,
            13,
            "transient 1",
            BreakerSeverity::Transient,
        ));
        reset_circuit_breaker_in_dir(dir.path(), 9222);
        assert!(!circuit_breaker_path(dir.path(), 9222).exists());
        assert!(!record_circuit_breaker_failure_in_dir(
            dir.path(),
            9222,
            60,
            13,
            "transient after reset",
            BreakerSeverity::Transient,
        ));
        assert!(check_circuit_breaker_in_dir(dir.path(), 9222).is_none());
    }

    #[test]
    fn circuit_breaker_hard_trips_immediately_with_full_ttl() {
        let dir = tempdir().unwrap();
        let now = unix_now();
        assert!(record_circuit_breaker_failure_in_dir(
            dir.path(),
            9222,
            60,
            12,
            "send_state_unknown",
            BreakerSeverity::Hard,
        ));
        let active = check_circuit_breaker_in_dir(dir.path(), 9222).expect("hard trip");
        assert_eq!(active.consecutive_failures, 1);
        assert!(active.expires_unix >= now + 59);
    }

    #[test]
    fn circuit_breaker_legacy_json_deserializes() {
        let dir = tempdir().unwrap();
        let path = circuit_breaker_path(dir.path(), 9222);
        let future = unix_now().saturating_add(45);
        let legacy = format!(
            r#"{{"cdp_port":9222,"exit_code":12,"reason":"legacy","tripped_unix":1,"expires_unix":{future}}}"#
        );
        fs::write(&path, legacy).unwrap();
        let active = check_circuit_breaker_in_dir(dir.path(), 9222).expect("legacy active");
        assert_eq!(active.consecutive_failures, 0);
        assert_eq!(active.window_expires_unix, 0);
        assert_eq!(active.reason, "legacy");
    }

    #[tokio::test]
    async fn high_priority_acquires_before_low_priority_and_logs_telemetry() {
        let dir = tempdir().unwrap();
        let holder = CdpUiDispatchGuard::acquire_in_dir_with_priority(
            dir.path(),
            9222,
            Duration::from_secs(2),
            DispatchPriority::High,
        )
        .await
        .unwrap();

        let order = Arc::new(Mutex::new(Vec::new()));
        let dir_low = dir.path().to_path_buf();
        let order_low = Arc::clone(&order);
        let low_task = tokio::spawn(async move {
            let _g = CdpUiDispatchGuard::acquire_in_dir_with_priority(
                &dir_low,
                9222,
                Duration::from_secs(5),
                DispatchPriority::Low,
            )
            .await
            .unwrap();
            order_low.lock().unwrap().push("low");
        });
        tokio::time::sleep(Duration::from_millis(80)).await;

        let dir_high = dir.path().to_path_buf();
        let order_high = Arc::clone(&order);
        let high_task = tokio::spawn(async move {
            let _g = CdpUiDispatchGuard::acquire_in_dir_with_priority(
                &dir_high,
                9222,
                Duration::from_secs(5),
                DispatchPriority::High,
            )
            .await
            .unwrap();
            order_high.lock().unwrap().push("high");
        });
        tokio::time::sleep(Duration::from_millis(80)).await;

        drop(holder);
        low_task.await.unwrap();
        high_task.await.unwrap();

        assert_eq!(*order.lock().unwrap(), vec!["high", "low"]);
        let telemetry = fs::read_to_string(dir.path().join("lock-hold-9222.jsonl")).unwrap();
        let lines: Vec<serde_json::Value> = telemetry
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(lines.len() >= 3);
        assert!(lines.iter().all(|v| v.get("wait_ms").is_some() && v.get("hold_ms").is_some()));
    }

    #[tokio::test]
    async fn stale_ticket_with_dead_pid_is_reaped() {
        let dir = tempdir().unwrap();
        let queue_dir = make_directory(&dir.path().join("lock-queue")).unwrap();
        let stale = queue_dir.join("0-0000000000000001-99999999-000001.ticket");
        fs::write(&stale, b"99999999").unwrap();

        let _guard = CdpUiDispatchGuard::acquire_in_dir_with_priority(
            dir.path(),
            9222,
            Duration::from_secs(2),
            DispatchPriority::Low,
        )
        .await
        .unwrap();
        assert!(!stale.exists());
    }
}
