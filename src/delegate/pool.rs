//! Pre-warmed idle `/app` tab pool (`gemlatch pool prepare|status|prune`).
//!
//! Inspired by GeminiDock's pre-warmed conversation pool: hydrate 1..=3 blank
//! Gemini Web `/app?hl=en` tabs asynchronously *outside* the global UI dispatch
//! lock so incoming `gemlatch delegate` tasks claim a ready tab immediately
//! instead of stalling on cold hydration and tripping `ui_mode=None` gates.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{Value, json};

use crate::cdp::{CdpClient, close_tab, list_targets, open_tab};
use crate::gemini_dom::{
    DomSelectors, PageProbe, ensure_ui_mode, ensure_web_model_candidates, probe_page,
    ui_mode_matches,
};

use super::cdp_lease::{CdpTargetLease, CdpUiDispatchGuard, DispatchPriority};
use super::session::is_fresh_gemini_app_url;
use super::{GEMINI_APP_URL, parse_web_model_candidates};

pub const DEFAULT_POOL_TARGET: usize = 2;
pub const MAX_POOL_TABS: usize = 3;
const MAX_STATUS_PROBES: usize = 6;
const POOL_LEASE_TTL_SEC: u64 = 120;
const COLD_RELOAD_AFTER_SEC: u64 = 15;

#[derive(Clone, Debug)]
pub struct PoolPrepareOptions {
    pub cdp_port: u16,
    pub count: usize,
    pub ui_mode: Option<String>,
    pub web_model: Option<String>,
    pub ready_timeout_sec: u64,
    pub selectors_path: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PoolTabKind {
    WarmIdle,
    ColdOrDraftIdle,
    LeasedBusy,
    Conversation,
}

#[derive(Clone, Debug, Serialize)]
pub struct PoolTabInfo {
    pub id: String,
    pub url: String,
    pub kind: PoolTabKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_ready: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_empty: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ui_mode: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub web_model: Option<String>,
}

pub fn classify_pool_tab(
    url: &str,
    leased: bool,
    probe: Option<&PageProbe>,
    require_ui_mode: bool,
) -> PoolTabKind {
    if leased {
        return PoolTabKind::LeasedBusy;
    }
    if !is_fresh_gemini_app_url(url) {
        return PoolTabKind::Conversation;
    }
    let Some(probe) = probe else {
        return PoolTabKind::ColdOrDraftIdle;
    };
    if !probe.url.is_empty() && !is_fresh_gemini_app_url(&probe.url) {
        return PoolTabKind::Conversation;
    }
    let base_idle = probe.input_ready
        && probe.input_empty
        && probe.reply_count == 0
        && !probe.generating
        && !probe.approval_card_visible
        && !probe.login_redirect
        && !probe.captcha_required
        && !probe.rate_limited;
    if !base_idle {
        return PoolTabKind::ColdOrDraftIdle;
    }
    if require_ui_mode && probe.ui_mode.is_none() {
        return PoolTabKind::ColdOrDraftIdle;
    }
    PoolTabKind::WarmIdle
}

/// Select excess unleased empty fresh `/app` tabs to prune while always
/// keeping at least `keep` warm tabs and at least 1 page tab total.
/// `ColdOrDraftIdle` entries passed here must already have `input_empty == Some(true)`.
pub fn select_prune_targets(
    tabs: &[(String, PoolTabKind, bool)],
    keep: usize,
    total_page_tabs: usize,
) -> Vec<String> {
    let mut max_removable = total_page_tabs.saturating_sub(1);
    let mut kept_warm = 0usize;
    let mut prune = Vec::new();
    // Prune unleased empty cold tabs first, then excess warm tabs above `keep`.
    for (id, kind, input_empty) in tabs {
        if max_removable == 0 {
            break;
        }
        if *kind == PoolTabKind::ColdOrDraftIdle && *input_empty {
            prune.push(id.clone());
            max_removable -= 1;
        }
    }
    for (id, kind, _) in tabs {
        if max_removable == 0 {
            break;
        }
        if *kind == PoolTabKind::WarmIdle {
            if kept_warm < keep {
                kept_warm += 1;
            } else {
                prune.push(id.clone());
                max_removable -= 1;
            }
        }
    }
    prune
}

fn load_selectors(path: Option<&Path>) -> DomSelectors {
    DomSelectors::load_optional(path).unwrap_or_default()
}

fn is_warm_for_mode(probe: &PageProbe, ui_mode: Option<&str>) -> bool {
    let base_idle = probe.input_ready
        && probe.input_empty
        && probe.reply_count == 0
        && !probe.generating
        && !probe.approval_card_visible
        && !probe.login_redirect
        && !probe.captcha_required
        && !probe.rate_limited;
    if !base_idle {
        return false;
    }
    match ui_mode {
        Some(expected) => ui_mode_matches(probe.ui_mode.as_deref(), expected),
        None => probe.ui_mode.is_some(),
    }
}

async fn probe_tab_quick(ws_url: &str, selectors: &DomSelectors) -> Option<PageProbe> {
    let cdp = CdpClient::connect(ws_url, Duration::from_secs(2))
        .await
        .ok()?;
    tokio::time::timeout(Duration::from_secs(2), probe_page(&cdp, selectors))
        .await
        .ok()?
        .ok()
}

fn pool_lease_task_id(target_id: &str) -> String {
    let hex: String = target_id
        .bytes()
        .filter(|b| b.is_ascii_hexdigit())
        .take(32)
        .map(|b| (b as char).to_ascii_lowercase())
        .collect();
    if hex.is_empty() {
        "t_00000000".to_owned()
    } else {
        format!("t_{hex}")
    }
}

async fn scan_pool_tabs(
    cdp_port: u16,
    selectors: &DomSelectors,
    require_ui_mode: bool,
) -> Result<(usize, Vec<PoolTabInfo>), String> {
    let targets = list_targets(cdp_port, Duration::from_secs(3))
        .await
        .map_err(|e| format!("failed to list Chrome targets on 127.0.0.1:{cdp_port}: {e}"))?;
    let pages: Vec<_> = targets
        .into_iter()
        .filter(|t| t.target_type == "page")
        .collect();
    let total_page_tabs = pages.len();
    let mut probed = 0usize;
    let mut infos = Vec::new();
    for tab in pages {
        if !is_fresh_gemini_app_url(&tab.url) {
            infos.push(PoolTabInfo {
                id: tab.id,
                url: tab.url,
                kind: PoolTabKind::Conversation,
                input_ready: None,
                input_empty: None,
                ui_mode: None,
                web_model: None,
            });
            continue;
        }
        let probe_lease = match CdpTargetLease::try_acquire(
            cdp_port,
            &tab.id,
            &pool_lease_task_id(&tab.id),
            None,
            15,
        ) {
            Ok(Some(lease)) => Some(lease),
            Ok(None) | Err(_) => None,
        };
        if probe_lease.is_none() {
            infos.push(PoolTabInfo {
                id: tab.id,
                url: tab.url,
                kind: PoolTabKind::LeasedBusy,
                input_ready: None,
                input_empty: None,
                ui_mode: None,
                web_model: None,
            });
            continue;
        }
        let probe = if probed < MAX_STATUS_PROBES {
            probed += 1;
            match tab.web_socket_debugger_url.as_deref() {
                Some(ws) => probe_tab_quick(ws, selectors).await,
                None => None,
            }
        } else {
            None
        };
        drop(probe_lease);
        let kind = classify_pool_tab(&tab.url, false, probe.as_ref(), require_ui_mode);
        infos.push(PoolTabInfo {
            id: tab.id,
            url: tab.url,
            kind,
            input_ready: probe.as_ref().map(|p| p.input_ready),
            input_empty: probe.as_ref().map(|p| p.input_empty),
            ui_mode: probe.as_ref().and_then(|p| p.ui_mode.clone()),
            web_model: probe.as_ref().and_then(|p| p.web_model.clone()),
        });
    }
    Ok((total_page_tabs, infos))
}

fn summarize_counts(tabs: &[PoolTabInfo]) -> (usize, usize, usize, usize) {
    let mut warm_idle = 0;
    let mut cold_or_draft_idle = 0;
    let mut leased_busy = 0;
    let mut conversations = 0;
    for t in tabs {
        match t.kind {
            PoolTabKind::WarmIdle => warm_idle += 1,
            PoolTabKind::ColdOrDraftIdle => cold_or_draft_idle += 1,
            PoolTabKind::LeasedBusy => leased_busy += 1,
            PoolTabKind::Conversation => conversations += 1,
        }
    }
    (warm_idle, cold_or_draft_idle, leased_busy, conversations)
}

fn print_json(value: &Value) {
    println!(
        "{}",
        serde_json::to_string_pretty(value).unwrap_or_else(|_| "{}".into())
    );
}

pub async fn run_pool_status(cdp_port: u16, selectors_path: Option<&Path>) -> i32 {
    let selectors = load_selectors(selectors_path);
    match scan_pool_tabs(cdp_port, &selectors, true).await {
        Ok((total_page_tabs, tabs)) => {
            let (warm_idle, cold_or_draft_idle, leased_busy, conversations) =
                summarize_counts(&tabs);
            print_json(&json!({
                "ok": true,
                "cdp_port": cdp_port,
                "total_page_tabs": total_page_tabs,
                "warm_idle": warm_idle,
                "cold_or_draft_idle": cold_or_draft_idle,
                "leased_busy": leased_busy,
                "conversations": conversations,
                "tabs": tabs,
            }));
            super::EXIT_COMPLETED
        }
        Err(err) => {
            print_json(&json!({
                "ok": false,
                "cdp_port": cdp_port,
                "error": err,
            }));
            super::EXIT_CDP_UNAVAILABLE
        }
    }
}

async fn wait_and_warm_tab(
    cdp_port: u16,
    tab_id: &str,
    ws_url: &str,
    selectors: &DomSelectors,
    ui_mode: Option<&str>,
    web_model_candidates: &[String],
    ready_timeout: Duration,
) -> (bool, Option<String>) {
    let Ok(cdp) = CdpClient::connect(ws_url, Duration::from_secs(5)).await else {
        return (false, Some("cdp connect failed".into()));
    };
    let deadline = Instant::now() + ready_timeout;
    let mut input_ready_without_mode_since: Option<Instant> = None;
    let mut reloaded_once = false;
    let mut hydrated = false;

    while Instant::now() < deadline {
        let probe = match tokio::time::timeout(Duration::from_secs(3), probe_page(&cdp, selectors))
            .await
        {
            Ok(Ok(p)) => p,
            _ => {
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
        };
        if probe.login_redirect || probe.captcha_required || probe.rate_limited {
            return (
                false,
                Some("blocked by login, captcha, or rate limit".into()),
            );
        }
        if !probe.input_empty && probe.input_ready {
            return (false, Some("unsent draft detected on fresh tab".into()));
        }
        if probe.input_ready && probe.reply_count == 0 && !probe.generating {
            let mode_ok = ui_mode.is_none() || probe.ui_mode.is_some();
            if mode_ok {
                hydrated = true;
                break;
            }
            let waited = input_ready_without_mode_since
                .get_or_insert_with(Instant::now)
                .elapsed();
            if !reloaded_once && waited >= Duration::from_secs(COLD_RELOAD_AFTER_SEC) {
                reloaded_once = true;
                input_ready_without_mode_since = None;
                let _ = cdp.reload(true).await;
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    if !hydrated {
        return (false, Some(format!("tab {tab_id} timed out waiting for hydration")));
    }

    let mut warning = None;
    if let Some(req_mode) = ui_mode {
        let need_switch = match probe_page(&cdp, selectors).await {
            Ok(p) => !ui_mode_matches(p.ui_mode.as_deref(), req_mode),
            Err(_) => true,
        };
        if need_switch {
            let Ok(_guard) = CdpUiDispatchGuard::acquire_with_priority(
                cdp_port,
                Duration::from_secs(30),
                DispatchPriority::Low,
            )
            .await
            else {
                return (false, Some("failed to acquire UI lock for mode switch".into()));
            };
            if let Err(err) = ensure_ui_mode(&cdp, selectors, req_mode).await {
                return (false, Some(format!("ensure_ui_mode failed: {err}")));
            }
        }
    }

    if !web_model_candidates.is_empty() {
        let Ok(_guard) = CdpUiDispatchGuard::acquire_with_priority(
            cdp_port,
            Duration::from_secs(20),
            DispatchPriority::Low,
        )
        .await
        else {
            return (true, Some("skipped web_model: UI lock busy".into()));
        };
        if let Err(err) = ensure_web_model_candidates(&cdp, selectors, web_model_candidates).await {
            warning = Some(format!("best-effort web_model skipped: {err}"));
        }
    }

    (true, warning)
}

pub async fn run_pool_prepare(opts: PoolPrepareOptions) -> i32 {
    let selectors = load_selectors(opts.selectors_path.as_deref());
    let target_count = opts.count.clamp(1, MAX_POOL_TABS);
    let ready_timeout = Duration::from_secs(opts.ready_timeout_sec.clamp(10, 180));
    let web_model_candidates = opts
        .web_model
        .as_deref()
        .map(|raw| parse_web_model_candidates(&[raw.to_owned()]))
        .unwrap_or_default();

    let Ok((_, existing_tabs)) = scan_pool_tabs(opts.cdp_port, &selectors, true).await else {
        print_json(&json!({
            "ok": false,
            "cdp_port": opts.cdp_port,
            "error": format!("failed to reach Chrome CDP on 127.0.0.1:{}", opts.cdp_port),
        }));
        return super::EXIT_CDP_UNAVAILABLE;
    };

    let mut ready_before = 0usize;
    let mut warnings: Vec<String> = Vec::new();
    let mut opened = 0usize;
    let mut warmed = 0usize;
    let mut failed = 0usize;

    // Count existing hydrated idle tabs; switch mode if needed when already hydrated.
    let targets = list_targets(opts.cdp_port, Duration::from_secs(3))
        .await
        .unwrap_or_default();
    for info in &existing_tabs {
        if info.kind != PoolTabKind::WarmIdle {
            continue;
        }
        let Some(target) = targets.iter().find(|t| t.id == info.id) else {
            continue;
        };
        let Some(ws) = target.web_socket_debugger_url.as_deref() else {
            continue;
        };
        let Some(lease) = CdpTargetLease::try_acquire(
            opts.cdp_port,
            &info.id,
            &pool_lease_task_id(&info.id),
            None,
            POOL_LEASE_TTL_SEC,
        )
        .ok()
        .flatten() else {
            continue;
        };
        let probe = probe_tab_quick(ws, &selectors).await;
        if let Some(ref p) = probe
            && is_warm_for_mode(p, opts.ui_mode.as_deref())
        {
            ready_before += 1;
            drop(lease);
            continue;
        }
        if let Some(req_mode) = opts.ui_mode.as_deref()
            && probe.as_ref().is_some_and(|p| p.input_empty && p.input_ready && p.reply_count == 0)
        {
            let (ok, warn) = wait_and_warm_tab(
                opts.cdp_port,
                &info.id,
                ws,
                &selectors,
                Some(req_mode),
                &web_model_candidates,
                Duration::from_secs(15),
            )
            .await;
            if let Some(w) = warn {
                warnings.push(w);
            }
            if ok {
                ready_before += 1;
            }
        }
        drop(lease);
    }

    let need = target_count.saturating_sub(ready_before);
    for _ in 0..need {
        let Ok(ui_guard) = CdpUiDispatchGuard::acquire_with_priority(
            opts.cdp_port,
            Duration::from_secs(30),
            DispatchPriority::Low,
        )
        .await
        else {
            failed += 1;
            warnings.push("failed to acquire UI lock to open pool tab".into());
            break;
        };
        let tab = match open_tab(opts.cdp_port, GEMINI_APP_URL, Duration::from_secs(5)).await {
            Ok(t) => t,
            Err(err) => {
                drop(ui_guard);
                failed += 1;
                warnings.push(format!("open_tab failed: {err}"));
                continue;
            }
        };
        opened += 1;
        let lease_res = CdpTargetLease::try_acquire(
            opts.cdp_port,
            &tab.id,
            &pool_lease_task_id(&tab.id),
            None,
            POOL_LEASE_TTL_SEC,
        );
        // Release UI lock before waiting for cold hydration so live tasks are not blocked.
        drop(ui_guard);

        let lease = match lease_res {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                warnings.push(format!("tab {} claimed by another worker during warm", tab.id));
                continue;
            }
            Err(err) => {
                failed += 1;
                warnings.push(format!("tab {} lease failed: {err}", tab.id));
                continue;
            }
        };
        let Some(ws) = tab.web_socket_debugger_url.as_deref() else {
            drop(lease);
            failed += 1;
            continue;
        };
        let (ok, warn) = wait_and_warm_tab(
            opts.cdp_port,
            &tab.id,
            ws,
            &selectors,
            opts.ui_mode.as_deref(),
            &web_model_candidates,
            ready_timeout,
        )
        .await;
        if let Some(w) = warn {
            warnings.push(w);
        }
        drop(lease);
        if ok {
            warmed += 1;
        } else {
            failed += 1;
            if let Ok(all) = list_targets(opts.cdp_port, Duration::from_secs(2)).await
                && all.iter().filter(|t| t.target_type == "page").count() >= 2
            {
                let _ = close_tab(opts.cdp_port, &tab.id, Duration::from_secs(2)).await;
            }
        }
    }

    let final_tabs = scan_pool_tabs(opts.cdp_port, &selectors, true)
        .await
        .map(|(_, t)| t)
        .unwrap_or_default();
    let (ready_after, _, _, _) = summarize_counts(&final_tabs);
    let ok = ready_after >= 1;
    print_json(&json!({
        "ok": ok,
        "cdp_port": opts.cdp_port,
        "target_count": target_count,
        "ready_before": ready_before,
        "opened": opened,
        "warmed": warmed,
        "failed": failed,
        "ready_after": ready_after,
        "warnings": warnings,
        "tabs": final_tabs,
    }));
    if ok {
        super::EXIT_COMPLETED
    } else {
        super::EXIT_CDP_UNAVAILABLE
    }
}

pub async fn run_pool_prune(
    cdp_port: u16,
    keep: usize,
    include_drafts: bool,
    selectors_path: Option<&Path>,
) -> i32 {
    let selectors = load_selectors(selectors_path);
    let keep = keep.min(MAX_POOL_TABS);
    let Ok((total_page_tabs, tabs)) = scan_pool_tabs(cdp_port, &selectors, true).await else {
        print_json(&json!({
            "ok": false,
            "cdp_port": cdp_port,
            "error": format!("failed to reach Chrome CDP on 127.0.0.1:{cdp_port}"),
        }));
        return super::EXIT_CDP_UNAVAILABLE;
    };
    let candidates: Vec<(String, PoolTabKind, bool)> = tabs
        .iter()
        .map(|t| (t.id.clone(), t.kind, include_drafts || t.input_empty == Some(true)))
        .collect();
    let to_prune = select_prune_targets(&candidates, keep, total_page_tabs);
    let mut closed = Vec::new();
    for id in to_prune {
        if close_tab(cdp_port, &id, Duration::from_secs(2)).await.is_ok() {
            closed.push(id);
        }
    }
    print_json(&json!({
        "ok": true,
        "cdp_port": cdp_port,
        "keep": keep,
        "include_drafts": include_drafts,
        "closed_count": closed.len(),
        "closed_ids": closed,
        "remaining_page_tabs": total_page_tabs.saturating_sub(closed.len()),
    }));
    super::EXIT_COMPLETED
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idle_probe(ui_mode: Option<&str>, input_empty: bool) -> PageProbe {
        PageProbe {
            url: GEMINI_APP_URL.to_owned(),
            ready_state: "complete".to_owned(),
            logged_in: true,
            input_ready: true,
            input_empty,
            ui_mode: ui_mode.map(str::to_owned),
            ..PageProbe::default()
        }
    }

    #[test]
    fn classify_pool_tab_handles_all_states() {
        assert_eq!(
            classify_pool_tab(GEMINI_APP_URL, true, None, true),
            PoolTabKind::LeasedBusy
        );
        assert_eq!(
            classify_pool_tab("https://gemini.google.com/app/abc123", false, None, true),
            PoolTabKind::Conversation
        );
        let warm = idle_probe(Some("task"), true);
        assert_eq!(
            classify_pool_tab(GEMINI_APP_URL, false, Some(&warm), true),
            PoolTabKind::WarmIdle
        );
        let cold = idle_probe(None, true);
        assert_eq!(
            classify_pool_tab(GEMINI_APP_URL, false, Some(&cold), true),
            PoolTabKind::ColdOrDraftIdle
        );
        assert_eq!(
            classify_pool_tab(GEMINI_APP_URL, false, Some(&cold), false),
            PoolTabKind::WarmIdle
        );
        let draft = idle_probe(Some("task"), false);
        assert_eq!(
            classify_pool_tab(GEMINI_APP_URL, false, Some(&draft), true),
            PoolTabKind::ColdOrDraftIdle
        );
    }

    #[test]
    fn select_prune_targets_preserves_busy_drafts_conversations_and_last_tab() {
        let tabs = vec![
            ("conv".into(), PoolTabKind::Conversation, false),
            ("busy".into(), PoolTabKind::LeasedBusy, false),
            ("draft".into(), PoolTabKind::ColdOrDraftIdle, false),
            ("cold_empty".into(), PoolTabKind::ColdOrDraftIdle, true),
            ("warm1".into(), PoolTabKind::WarmIdle, true),
            ("warm2".into(), PoolTabKind::WarmIdle, true),
            ("warm3".into(), PoolTabKind::WarmIdle, true),
        ];
        assert_eq!(
            select_prune_targets(&tabs, 2, 7),
            vec!["cold_empty".to_owned(), "warm3".to_owned()]
        );
        // When include_drafts=true, unleased draft tabs are pruned while busy/conv remain protected.
        let with_drafts: Vec<_> = tabs
            .iter()
            .map(|(id, kind, empty)| (id.clone(), *kind, *empty || *kind == PoolTabKind::ColdOrDraftIdle))
            .collect();
        assert_eq!(
            select_prune_targets(&with_drafts, 2, 7),
            vec!["draft".to_owned(), "cold_empty".to_owned(), "warm3".to_owned()]
        );
        // Never close the last remaining page tab, even with include_drafts=true.
        let single = vec![("only".into(), PoolTabKind::ColdOrDraftIdle, true)];
        assert!(select_prune_targets(&single, 0, 1).is_empty());
        let single_warm = vec![("only".into(), PoolTabKind::WarmIdle, true)];
        assert!(select_prune_targets(&single_warm, 0, 1).is_empty());
    }

    #[test]
    fn pool_lease_task_id_satisfies_validate_task_id() {
        let id = pool_lease_task_id("63064988663937E93793E59F12388F75");
        assert!(crate::runtime_state::validate_task_id(&id).is_ok(), "{id}");
        let fallback = pool_lease_task_id("non-hex");
        assert!(crate::runtime_state::validate_task_id(&fallback).is_ok(), "{fallback}");
    }
}
