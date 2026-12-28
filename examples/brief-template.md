# Task Brief Template (GemLatch Delegation)

> **Best practice**: Provide **file pointers** (`--context-file` or relative paths below) rather than pasting full file contents. Gemini Web reads repository files on demand via GemLatch MCP tools (`workspace_snapshot`, `code_search`, `batch_read`, `git_diff`). Keep reads incremental and avoid asking it to ingest oversized files (>~400 KiB) in one shot.

## 1. Goal & Context
- What problem this task solves and the desired outcome.
- Key decisions or constraints that are **not** visible in the code itself.

## 2. Key File Pointers
- `path/to/primary_file.ext` — why it matters (e.g., entry point / handler / config).
- `path/to/test_file.ext` — existing test pattern to follow.

## 3. Scope & Constraints
- **Allowed writes**: list exact repo-relative paths (ensure `<repo>-allowlist.toml` covers them).
- **Do not touch**: unrelated modules, secrets, credentials, or live daemons.
- **Formatting / fixtures**: specify exact fixture formats (e.g., hex key length, encoding) when tests require them.

## 4. Acceptance Criteria
- Targeted, seconds-level verification command(s) to run (e.g., single-file unit test or syntax check; run full suites locally after fetching the patch).
- What to summarize in `report_task_done` (changed files, verification output, residual risks if any).
