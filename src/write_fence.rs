//! Code-level write fence for `safe_patch`.
//!
//! The fence is matched against the workspace-relative path of every file a
//! patch would create or modify. It only constrains `safe_patch`: it is not an
//! OS sandbox, and `scoped_exec`, `shell_exec` and acceptance commands are not
//! limited by it.

use globset::GlobBuilder;

#[derive(Debug, thiserror::Error)]
#[error("invalid write fence pattern {pattern:?}: {source}")]
pub struct WriteFenceError {
    pub pattern: String,
    #[source]
    pub source: Box<dyn std::error::Error + Send + Sync>,
}

#[derive(Debug, thiserror::Error)]
pub enum Violation {
    #[error("path is forbidden by the write fence pattern {pattern:?}")]
    Forbidden { pattern: String },
    #[error(
        "path is outside the allowed write scope; allowed_write_globs: [{}]",
        allowed.join(", ")
    )]
    NotAllowed { allowed: Vec<String> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightConflict {
    pub requested: String,
    pub reason: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Allow,
    Forbid,
}

#[derive(Clone, Debug)]
struct Pattern {
    kind: Kind,
    raw: String,
    matcher: globset::GlobMatcher,
}

/// One layer of the fence. The allowlist supplies the static layer; a
/// delegated task may add a second, stricter layer for its own lifetime.
#[derive(Clone, Debug, Default)]
pub struct WriteFence {
    patterns: Vec<Pattern>,
}

impl WriteFence {
    pub fn new(
        allowed: impl IntoIterator<Item = String>,
        forbidden: impl IntoIterator<Item = String>,
    ) -> Result<Self, WriteFenceError> {
        let compile = |raw: String| {
            if raw.trim().is_empty() {
                return Err(WriteFenceError {
                    pattern: raw,
                    source: std::io::Error::other("empty glob").into(),
                });
            }
            let regex = GlobBuilder::new(&raw)
                // `*` must never cross a path separator.
                .literal_separator(true)
                // `.GITHUB/workflows/ci.yml` must not bypass `.github/**`.
                .case_insensitive(cfg!(any(windows, target_os = "macos")))
                .backslash_escape(true)
                .build()
                .map_err(|source| WriteFenceError {
                    pattern: raw.clone(),
                    source: Box::new(source),
                })?;
            Ok(regex.compile_matcher())
        };
        let mut patterns = Vec::new();
        for (kind, raw) in allowed
            .into_iter()
            .map(|raw| (Kind::Allow, raw))
            .chain(forbidden.into_iter().map(|raw| (Kind::Forbid, raw)))
        {
            patterns.push(Pattern {
                kind,
                raw: raw.clone(),
                matcher: compile(raw)?,
            });
        }
        Ok(Self { patterns })
    }

    pub fn is_empty(&self) -> bool {
        self.patterns.is_empty()
    }

    fn allowed_patterns(&self) -> Vec<String> {
        self.patterns
            .iter()
            .filter(|pattern| pattern.kind == Kind::Allow)
            .map(|pattern| pattern.raw.clone())
            .collect()
    }

    /// Checks every layer. All layers are trusted configuration, so a file is
    /// writable only when no layer forbids it and every narrowing layer allows it.
    pub fn check_layers(relative: &str, layers: &[&WriteFence]) -> Result<(), Violation> {
        let mut allowed = Vec::new();
        for layer in layers {
            for pattern in &layer.patterns {
                if pattern.kind == Kind::Forbid && pattern.matcher.is_match(relative) {
                    return Err(Violation::Forbidden {
                        pattern: pattern.raw.clone(),
                    });
                }
            }
            let layer_allowed = layer.allowed_patterns();
            if layer_allowed.is_empty() {
                continue;
            }
            let matched = layer
                .patterns
                .iter()
                .any(|pattern| pattern.kind == Kind::Allow && pattern.matcher.is_match(relative));
            if !matched {
                allowed.extend(layer_allowed);
            }
        }
        if allowed.is_empty() {
            Ok(())
        } else {
            Err(Violation::NotAllowed { allowed })
        }
    }

    /// Pre-dispatch check of requested task-level `allowed_write_globs` against
    /// this static repository fence. Literal paths must pass `check_layers`
    /// verbatim; glob patterns are rejected when they sit definitely inside a
    /// `dir/**` forbidden pattern or cannot overlap any static allow entry.
    pub fn check_requested_globs(
        &self,
        requested_allowed: &[String],
    ) -> Result<(), Vec<PreflightConflict>> {
        if self.is_empty() || requested_allowed.is_empty() {
            return Ok(());
        }
        let static_allowed: Vec<&Pattern> = self
            .patterns
            .iter()
            .filter(|pattern| pattern.kind == Kind::Allow)
            .collect();
        let static_forbidden: Vec<&Pattern> = self
            .patterns
            .iter()
            .filter(|pattern| pattern.kind == Kind::Forbid)
            .collect();
        let allowed_raw = self.allowed_patterns();
        let mut conflicts = Vec::new();
        for raw in requested_allowed {
            let norm = normalize_relative(std::path::Path::new(raw));
            if !has_glob_meta(&norm) {
                if let Err(violation) = WriteFence::check_layers(&norm, &[self]) {
                    conflicts.push(PreflightConflict {
                        requested: raw.clone(),
                        reason: violation.to_string(),
                    });
                }
                continue;
            }
            let req_dir_prefix = literal_dir_prefix(&norm);
            let mut forbidden_match = None;
            for forbid in &static_forbidden {
                if let Some(dir) = forbid.raw.strip_suffix("/**") {
                    let dir_prefix = format!(
                        "{}/",
                        normalize_relative(std::path::Path::new(dir)).trim_end_matches('/')
                    );
                    if prefix_eq_or_within(req_dir_prefix, &dir_prefix) {
                        forbidden_match = Some(forbid.raw.as_str());
                        break;
                    }
                }
            }
            if let Some(pattern) = forbidden_match {
                conflicts.push(PreflightConflict {
                    requested: raw.clone(),
                    reason: format!("glob is forbidden by the write fence pattern {pattern:?}"),
                });
                continue;
            }
            if !static_allowed.is_empty() {
                let req_matcher = match GlobBuilder::new(&norm)
                    .literal_separator(true)
                    .case_insensitive(cfg!(any(windows, target_os = "macos")))
                    .backslash_escape(true)
                    .build()
                {
                    Ok(glob) => glob.compile_matcher(),
                    Err(err) => {
                        conflicts.push(PreflightConflict {
                            requested: raw.clone(),
                            reason: format!("invalid glob pattern: {err}"),
                        });
                        continue;
                    }
                };
                let overlaps = static_allowed.iter().any(|s| {
                    if s.matcher.is_match(&norm) || req_matcher.is_match(&s.raw) {
                        return true;
                    }
                    if has_glob_meta(&s.raw) {
                        let static_dir = literal_dir_prefix(&s.raw);
                        return prefix_eq_or_within(req_dir_prefix, static_dir)
                            || prefix_eq_or_within(static_dir, req_dir_prefix);
                    }
                    false
                });
                if !overlaps {
                    conflicts.push(PreflightConflict {
                        requested: raw.clone(),
                        reason: format!(
                            "glob does not intersect static allowed_write_globs: [{}]",
                            allowed_raw.join(", ")
                        ),
                    });
                }
            }
        }
        if conflicts.is_empty() {
            Ok(())
        } else {
            Err(conflicts)
        }
    }
}

fn has_glob_meta(pattern: &str) -> bool {
    pattern
        .bytes()
        .any(|b| matches!(b, b'*' | b'?' | b'[' | b']' | b'{' | b'}'))
}

fn literal_dir_prefix(pattern: &str) -> &str {
    let before_meta = pattern
        .find(['*', '?', '[', ']', '{', '}'])
        .map_or(pattern, |idx| &pattern[..idx]);
    before_meta.rfind('/').map_or("", |idx| &before_meta[..=idx])
}

fn prefix_eq_or_within(a: &str, b: &str) -> bool {
    if cfg!(any(windows, target_os = "macos")) {
        a.to_ascii_lowercase().starts_with(&b.to_ascii_lowercase())
    } else {
        a.starts_with(b)
    }
}

/// Workspace-relative path with forward slashes, as the fence patterns see it.
pub fn normalize_relative(path: &std::path::Path) -> String {
    let mut text = path.to_string_lossy().replace('\\', "/");
    while let Some(stripped) = text.strip_prefix("./") {
        text = stripped.to_owned();
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fence(allowed: &[&str], forbidden: &[&str]) -> WriteFence {
        WriteFence::new(
            allowed.iter().map(|s| s.to_string()),
            forbidden.iter().map(|s| s.to_string()),
        )
        .unwrap()
    }

    #[test]
    fn defaults_never_narrow_and_empty_patterns_are_rejected() {
        let empty = WriteFence::default();
        assert!(empty.is_empty());
        assert!(WriteFence::check_layers("any/where.txt", &[&empty]).is_ok());
        assert!(WriteFence::new(["".to_owned()], []).is_err());
        assert!(WriteFence::new([], ["  ".to_owned()]).is_err());
    }

    #[test]
    fn allowed_globs_narrow_and_star_never_crosses_separators() {
        let fence = fence(&["src/**", "docs/*.md"], &[]);
        assert!(WriteFence::check_layers("src/tools/read.rs", &[&fence]).is_ok());
        assert!(WriteFence::check_layers("docs/setup.md", &[&fence]).is_ok());
        assert!(matches!(
            WriteFence::check_layers("Cargo.toml", &[&fence]),
            Err(Violation::NotAllowed { .. })
        ));
        // `*.md` is a single path component: nested documents are not covered.
        assert!(WriteFence::check_layers("docs/guide/setup.md", &[&fence]).is_err());
    }

    #[test]
    fn forbidden_paths_win_over_allow_and_case_variants_do_not_bypass() {
        let fence = fence(&["**"], &[".github/**", "Cargo.toml"]);
        assert!(matches!(
            WriteFence::check_layers(".github/workflows/ci.yml", &[&fence]),
            Err(Violation::Forbidden { .. })
        ));
        assert!(matches!(
            WriteFence::check_layers("Cargo.toml", &[&fence]),
            Err(Violation::Forbidden { .. })
        ));
        assert!(WriteFence::check_layers("src/main.rs", &[&fence]).is_ok());
        // Windows and macOS file systems are case-insensitive by default.
        if cfg!(any(windows, target_os = "macos")) {
            assert!(matches!(
                WriteFence::check_layers(".GITHUB/workflows/ci.yml", &[&fence]),
                Err(Violation::Forbidden { .. })
            ));
            assert!(WriteFence::check_layers("cargo.TOML", &[&fence]).is_err());
        }
    }

    #[test]
    fn layers_intersect_and_task_scope_cannot_widen_the_static_fence() {
        let static_layer = fence(&["src/**"], &["src/legacy/**"]);
        let task_layer = fence(&["src/tools/**"], &["src/tools/patch.rs"]);
        let layers = [&static_layer, &task_layer];
        assert!(WriteFence::check_layers("src/tools/read.rs", &layers).is_ok());
        // Allowed by the task but not by the allowlist.
        assert!(matches!(
            WriteFence::check_layers("src/main.rs", &layers),
            Err(Violation::NotAllowed { .. })
        ));
        // Allowed by the allowlist but not by the task.
        assert!(matches!(
            WriteFence::check_layers("src/git_diff.rs", &layers),
            Err(Violation::NotAllowed { .. })
        ));
        assert!(matches!(
            WriteFence::check_layers("src/tools/patch.rs", &layers),
            Err(Violation::Forbidden { .. })
        ));
        let widened = fence(&["**"], &[]);
        assert!(WriteFence::check_layers("Cargo.toml", &[&static_layer, &widened]).is_err());
    }

    #[test]
    fn relative_paths_are_normalized() {
        let fence = fence(&["src/**"], &[]);
        assert!(
            WriteFence::check_layers(
                &normalize_relative(std::path::Path::new("./src/a.rs")),
                &[&fence]
            )
            .is_ok()
        );
        assert_eq!(
            normalize_relative(std::path::Path::new(".\\src\\a.rs")),
            "src/a.rs"
        );
    }

    #[test]
    fn preflight_checks_literal_paths_against_allow_and_forbid() {
        let legacy_vip = fence(
            &["backend/app/bot_prereqs.py", "backend/tests/test_vip337.py"],
            &["prototype/**", ".env*"],
        );
        assert!(
            legacy_vip
                .check_requested_globs(&["backend/app/bot_prereqs.py".into()])
                .is_ok()
        );
        let err = legacy_vip
            .check_requested_globs(&[
                "backend/app/bot_front_core.py".into(),
                "prototype/index.html".into(),
                "backend/app/bot_prereqs.py".into(),
            ])
            .unwrap_err();
        assert_eq!(err.len(), 2);
        assert_eq!(err[0].requested, "backend/app/bot_front_core.py");
        assert!(err[0].reason.contains("outside the allowed write scope"));
        assert_eq!(err[1].requested, "prototype/index.html");
        assert!(err[1].reason.contains("forbidden"));
    }

    #[test]
    fn preflight_checks_glob_overlap_and_forbidden_dir_prefixes() {
        let dir_fence = fence(&["backend/app/**", "docs/hl/**"], &["prototype/**"]);
        // Glob inside static directory glob -> Ok.
        assert!(
            dir_fence
                .check_requested_globs(&["backend/app/bot_*.py".into()])
                .is_ok()
        );
        // Glob disjoint from static directory glob -> Err.
        assert!(
            dir_fence
                .check_requested_globs(&["frontend/src/*.ts".into()])
                .is_err()
        );
        // Glob under forbidden /** prefix -> Err.
        let err = dir_fence
            .check_requested_globs(&["prototype/*.html".into()])
            .unwrap_err();
        assert_eq!(err.len(), 1);
        assert!(err[0].reason.contains("forbidden"));

        // Literal-only static allowlist vs glob.
        let lit_fence = fence(&["backend/app/old.py"], &[]);
        assert!(
            lit_fence
                .check_requested_globs(&["backend/app/bot_*.py".into()])
                .is_err()
        );
        assert!(
            lit_fence
                .check_requested_globs(&["backend/app/*.py".into()])
                .is_ok()
        );

        // Ambiguous glob-vs-glob in the same directory -> Ok (no false positive).
        let glob_fence = fence(&["src/a*.rs"], &[]);
        assert!(glob_fence.check_requested_globs(&["src/*b.rs".into()]).is_ok());

        // Empty static fence -> always Ok.
        let empty = WriteFence::default();
        assert!(empty.check_requested_globs(&["anything/**".into()]).is_ok());
    }
}
