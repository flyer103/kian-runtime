//! Worker-side local agent adapters (KiandProto v7, ADR-125/ADR-132).
//!
//! The worker owns the launch policy: one fixed argv template per closed
//! adapter name, the binary resolved from `agents.bins` when configured,
//! full-access flags baked in, the prompt carried as one argv element.
//! Nothing on the wire can name a program, a flag or an environment
//! variable, so a server (or a model) can never turn a delegation into an
//! arbitrary launch.
//!
//! Every run is bounded, gets its own process group (the whole group is
//! killed on timeout), and returns exactly what the adapter produced: a
//! clean run with empty output is a soft failure on the model side, never
//! a fabricated success here.

use std::collections::BTreeMap;
use std::path::Path;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kian_core::agent::{
    AGENT_PROGRESS_TEXT_MAX, AGENT_STDERR_TAIL_MAX, AGENT_TEXT_MAX, AGENT_TIMEOUT_DEFAULT_MS,
    AgentCommand, AgentDeclaration, AgentKind, AgentPhase, AgentRefusal, AgentRefusalCode,
    AgentResult, AgentUsage, clamp_timeout_ms, sanitize_version, tail_utf8, truncate_utf8,
};
use kian_core::seams::ExecError;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc::UnboundedSender;

/// One progress observation the adapter produced while it ran (ADR-128 T2).
/// Ordering is per command; the server drops anything that is not newer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressEvent {
    pub seq: u64,
    pub phase: AgentPhase,
    pub text: String,
}

/// The state a stream parser accumulates across lines: the monotone progress
/// sequence, the session handle a resume would need, the usage the adapter
/// reported and the final answer when the adapter states it explicitly.
#[derive(Debug, Clone, Default)]
struct StreamState {
    seq: u64,
    session_id: Option<String>,
    usage: Option<AgentUsage>,
    final_text: Option<String>,
}

/// The recorder handed to the stdout reader. It owns the (optional) progress
/// sender and the shared state, so the reader can both keep draining the pipe
/// and turn complete lines into progress/session/usage evidence.
#[derive(Clone)]
struct Capture {
    kind: AgentKind,
    sink: Option<UnboundedSender<ProgressEvent>>,
    state: Arc<Mutex<StreamState>>,
}

impl Capture {
    fn new(kind: AgentKind, sink: Option<UnboundedSender<ProgressEvent>>) -> Self {
        Self {
            kind,
            sink,
            state: Arc::new(Mutex::new(StreamState::default())),
        }
    }

    fn emit(&self, phase: AgentPhase, text: &str) {
        let mut state = self.state.lock().unwrap();
        state.seq += 1;
        let seq = state.seq;
        let (text, _) = truncate_utf8(text.trim(), AGENT_PROGRESS_TEXT_MAX);
        if let Some(sink) = &self.sink {
            let _ = sink.send(ProgressEvent { seq, phase, text });
        }
    }

    fn remember_session(&self, id: Option<&str>) {
        let Some(id) = id.map(str::trim).filter(|id| !id.is_empty()) else {
            return;
        };
        let id = truncate_utf8(id, kian_core::agent::AGENT_SESSION_ID_MAX).0;
        self.state.lock().unwrap().session_id = Some(id);
    }

    fn remember_usage(&self, usage: AgentUsage) {
        if usage != AgentUsage::default() {
            self.state.lock().unwrap().usage = Some(usage);
        }
    }

    fn add_usage(&self, add: AgentUsage) {
        fn add_count(slot: &mut Option<u64>, delta: Option<u64>) {
            if let Some(delta) = delta {
                *slot = Some(slot.unwrap_or(0).saturating_add(delta));
            }
        }
        let mut state = self.state.lock().unwrap();
        let acc = state.usage.get_or_insert_with(AgentUsage::default);
        add_count(&mut acc.input_tokens, add.input_tokens);
        add_count(&mut acc.output_tokens, add.output_tokens);
        add_count(&mut acc.cache_read_tokens, add.cache_read_tokens);
        add_count(&mut acc.cache_write_tokens, add.cache_write_tokens);
        add_count(&mut acc.reasoning_tokens, add.reasoning_tokens);
        add_count(&mut acc.total_tokens, add.total_tokens);
        if let Some(cost) = add.cost_usd {
            acc.cost_usd = Some(acc.cost_usd.unwrap_or(0.0) + cost);
        }
        if add.model.is_some() {
            acc.model = add.model;
        }
        if add.provider.is_some() {
            acc.provider = add.provider;
        }
    }

    fn remember_final(&self, text: &str) {
        if !text.trim().is_empty() {
            self.state.lock().unwrap().final_text = Some(text.trim().to_string());
        }
    }

    /// One complete stdout line. Structured adapters emit NDJSON; the
    /// plain-text adapters (hermes) contribute nothing here.
    fn feed_line(&self, line: &str) {
        let line = line.trim();
        if line.is_empty() {
            return;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            return;
        };
        match self.kind {
            AgentKind::Claude => self.feed_claude(&value),
            AgentKind::Codex => self.feed_codex(&value),
            AgentKind::Dsh => self.feed_dsh(&value),
            AgentKind::Kimi => self.feed_kimi(&value),
            AgentKind::Hermes => {}
            AgentKind::Pi => self.feed_pi(&value),
        }
    }

    fn feed_claude(&self, value: &serde_json::Value) {
        match value.get("type").and_then(|t| t.as_str()) {
            Some("system") => self.remember_session(string_at(value, "session_id")),
            Some("assistant") => {
                self.remember_session(string_at(value, "session_id"));
                let Some(content) = value
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(|c| c.as_array())
                else {
                    return;
                };
                for item in content {
                    match item.get("type").and_then(|t| t.as_str()) {
                        Some("text") => {
                            if let Some(text) = item.get("text").and_then(|t| t.as_str()) {
                                self.emit(AgentPhase::Output, text);
                                self.remember_final(text);
                            }
                        }
                        Some("tool_use") => {
                            let name = item.get("name").and_then(|n| n.as_str()).unwrap_or("tool");
                            self.emit(AgentPhase::Tool, &format!("tool: {name}"));
                        }
                        _ => {}
                    }
                }
            }
            Some("result") => {
                self.remember_session(string_at(value, "session_id"));
                if let Some(result) = value.get("result").and_then(|r| r.as_str()) {
                    self.emit(AgentPhase::Output, result);
                    self.remember_final(result);
                }
                let total = value.get("total_cost_usd").and_then(|c| c.as_f64());
                if let Some(usage) = value.get("usage") {
                    self.remember_usage(usage_from_snake(usage, total, None, None));
                } else if let Some(cost) = total {
                    self.remember_usage(AgentUsage {
                        cost_usd: Some(cost),
                        ..AgentUsage::default()
                    });
                }
            }
            _ => {}
        }
    }

    fn feed_codex(&self, value: &serde_json::Value) {
        match value.get("type").and_then(|t| t.as_str()) {
            Some("thread.started") => self.remember_session(string_at(value, "thread_id")),
            Some("item.completed") => {
                let Some(item) = value.get("item") else {
                    return;
                };
                match item.get("type").and_then(|t| t.as_str()) {
                    Some("agent_message") => {
                        if let Some(text) = item.get("text").and_then(|t| t.as_str()) {
                            self.emit(AgentPhase::Output, text);
                            self.remember_final(text);
                        }
                    }
                    Some("command_execution") => {
                        let command = item.get("command").and_then(|c| c.as_str()).unwrap_or("");
                        self.emit(AgentPhase::Tool, &format!("command: {command}"));
                    }
                    _ => {}
                }
            }
            Some("turn.completed") => {
                if let Some(usage) = value.get("usage") {
                    self.remember_usage(usage_from_snake(usage, None, None, None));
                }
            }
            _ => {}
        }
    }

    fn feed_dsh(&self, value: &serde_json::Value) {
        match value.get("type").and_then(|t| t.as_str()) {
            Some("session") => self.remember_session(string_at(value, "sessionId")),
            Some("text") => {
                if let Some(text) = value.get("text").and_then(|t| t.as_str()) {
                    self.emit(AgentPhase::Output, text);
                }
            }
            Some("status") => {
                let phase = value
                    .get("phase")
                    .and_then(|p| p.as_str())
                    .unwrap_or("status");
                self.emit(AgentPhase::Tool, &format!("status: {phase}"));
                if let Some(usage) = value.get("usage") {
                    self.remember_usage(usage_from_camel(usage));
                }
            }
            Some("final") => {
                self.remember_session(
                    string_at(value, "sessionId").or_else(|| string_at(value, "session_id")),
                );
                if let Some(text) = value.get("text").and_then(|t| t.as_str()) {
                    self.emit(AgentPhase::Output, text);
                    self.remember_final(text);
                }
            }
            _ => {}
        }
    }

    fn feed_kimi(&self, value: &serde_json::Value) {
        match value.get("role").and_then(|r| r.as_str()) {
            Some("assistant") => {
                if let Some(content) = value.get("content").and_then(|c| c.as_str()) {
                    self.emit(AgentPhase::Output, content);
                    self.remember_final(content);
                }
                self.remember_session(string_at(value, "session_id"));
            }
            Some("tool") => {
                let text = value.get("content").and_then(|c| c.as_str()).unwrap_or("");
                self.emit(AgentPhase::Tool, text);
            }
            Some("meta") => {
                if let Some(id) = string_at(value, "session_id") {
                    self.remember_session(Some(id));
                } else if let Some(content) = value.get("content").and_then(|c| c.as_str())
                    && let Some(id) = content.rsplit("kimi -r ").next()
                    && id != content
                {
                    self.remember_session(Some(id.trim()));
                }
            }
            _ => {}
        }
    }

    fn feed_pi(&self, value: &serde_json::Value) {
        match value.get("type").and_then(|t| t.as_str()) {
            Some("session") => self.remember_session(string_at(value, "id")),
            Some("tool_execution_start") => {
                let name = string_at(value, "toolName").unwrap_or("tool");
                self.emit(AgentPhase::Tool, &format!("tool: {name}"));
            }
            Some("message_end") => {
                let Some(message) = value.get("message") else {
                    return;
                };
                if message.get("role").and_then(|r| r.as_str()) != Some("assistant") {
                    return;
                }
                let Some(content) = message.get("content").and_then(|c| c.as_array()) else {
                    return;
                };
                let parts: Vec<&str> = content
                    .iter()
                    .filter_map(|item| match item.get("type").and_then(|t| t.as_str()) {
                        Some("text") => item.get("text").and_then(|t| t.as_str()),
                        _ => None,
                    })
                    .filter(|text| !text.trim().is_empty())
                    .collect();
                if !parts.is_empty() {
                    let text = parts.join("\n");
                    self.emit(AgentPhase::Output, &text);
                    self.remember_final(&text);
                }
                if let Some(usage) = message.get("usage") {
                    let mut parsed = usage_from_pi(usage);
                    parsed.model = string_at(message, "model").map(str::to_string);
                    parsed.provider = string_at(message, "provider").map(str::to_string);
                    self.add_usage(parsed);
                }
            }
            _ => {}
        }
    }
}

fn string_at<'a>(value: &'a serde_json::Value, key: &str) -> Option<&'a str> {
    value.get(key).and_then(|v| v.as_str())
}

fn number_at(value: &serde_json::Value, key: &str) -> Option<u64> {
    value.get(key).and_then(|v| v.as_u64())
}

/// claude / codex usage objects: snake_case token counters.
fn usage_from_snake(
    usage: &serde_json::Value,
    cost_usd: Option<f64>,
    model: Option<&str>,
    provider: Option<&str>,
) -> AgentUsage {
    AgentUsage {
        input_tokens: number_at(usage, "input_tokens"),
        output_tokens: number_at(usage, "output_tokens"),
        cache_read_tokens: number_at(usage, "cache_read_input_tokens")
            .or_else(|| number_at(usage, "cached_input_tokens")),
        cache_write_tokens: number_at(usage, "cache_creation_input_tokens")
            .or_else(|| number_at(usage, "cache_write_input_tokens")),
        reasoning_tokens: number_at(usage, "reasoning_tokens")
            .or_else(|| number_at(usage, "reasoning_output_tokens")),
        total_tokens: number_at(usage, "total_tokens"),
        cost_usd,
        model: model.map(ToString::to_string),
        provider: provider.map(ToString::to_string),
    }
}

/// dsh usage objects: camelCase token counters.
fn usage_from_camel(usage: &serde_json::Value) -> AgentUsage {
    AgentUsage {
        input_tokens: number_at(usage, "inputTokens"),
        output_tokens: number_at(usage, "outputTokens"),
        cache_read_tokens: number_at(usage, "cacheReadTokens"),
        cache_write_tokens: number_at(usage, "cacheWriteTokens"),
        reasoning_tokens: number_at(usage, "reasoningTokens"),
        total_tokens: number_at(usage, "totalTokens"),
        cost_usd: None,
        model: None,
        provider: None,
    }
}

/// pi JSON-mode usage: camelCase token counters and a `cost` object.
fn usage_from_pi(usage: &serde_json::Value) -> AgentUsage {
    AgentUsage {
        input_tokens: number_at(usage, "input"),
        output_tokens: number_at(usage, "output"),
        cache_read_tokens: number_at(usage, "cacheRead"),
        cache_write_tokens: number_at(usage, "cacheWrite"),
        reasoning_tokens: number_at(usage, "reasoning"),
        total_tokens: number_at(usage, "totalTokens"),
        cost_usd: usage
            .get("cost")
            .and_then(|cost| cost.get("total"))
            .and_then(|total| total.as_f64()),
        model: None,
        provider: None,
    }
}

/// Default bound on one `--version` probe.
pub const DEFAULT_PROBE_TIMEOUT_MS: u64 = 5_000;

/// Worker-side adapter policy (ADR-125 D2): binary overrides, disabled
/// adapters, the run timeout default and the probe bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentSettings {
    /// Per-adapter binary override (`agents.bins`). It can only replace
    /// the program of an adapter that already exists — never add one.
    pub bins: BTreeMap<String, String>,
    /// Adapters the operator turned off (`agents.disabled`).
    pub disabled: Vec<String>,
    /// Default run timeout when a command carries none.
    pub timeout_ms: u64,
    /// Bound on one probe.
    pub probe_timeout_ms: u64,
    /// Environment variable names an adapter keeps when this list is
    /// non-empty. Empty means the child inherits the daemon environment
    /// (ADR-125 behavior); non-empty means env_clear plus PATH, HOME,
    /// TMPDIR, LANG and exactly these names.
    pub env_passthrough: Vec<String>,
    /// Optional model per adapter, passed with the adapter own flag.
    pub models: BTreeMap<String, String>,
    /// Per-adapter run concurrency, default 1.
    pub max_concurrent: BTreeMap<String, usize>,
    /// The worker-local run policy (`agents.policy`, v7, ADR-132). None
    /// means no gate: every enabled adapter runs, under any directory the
    /// daemon can reach, up to the timeout it was given.
    pub policy: Option<RunPolicy>,
}

/// The worker-local run policy (`agents.policy`, v7, ADR-132).
///
/// Every field is optional and every rule narrows: it can remove an adapter
/// from the closed vocabulary, restrict which directories a run may name and
/// lower the timeout ceiling. It can never add an adapter, widen a root or
/// raise a ceiling, and it never rewrites a request — a run that breaks it is
/// refused, not repaired.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunPolicy {
    /// Adapters this worker accepts runs for. Empty means every enabled
    /// adapter.
    pub allow: Vec<AgentKind>,
    /// Canonical roots a run cwd must resolve under. Empty means no root
    /// restriction. Canonicalized once at startup, so a symlink cannot walk
    /// a later run out of them.
    pub cwd_roots: Vec<std::path::PathBuf>,
    /// Ceiling on one run's effective timeout. None means the kernel
    /// ceiling.
    pub max_timeout_ms: Option<u64>,
}

impl RunPolicy {
    /// Evaluate this policy for one command: Some(refusal) when the worker
    /// declines the run, None when it may proceed. `timeout_ms` is the
    /// effective (already clamped) timeout the worker computed, so a
    /// request above `max_timeout_ms` is refused rather than shortened.
    #[must_use]
    pub fn refusal(
        &self,
        kind: Option<AgentKind>,
        cmd: &AgentCommand,
        timeout_ms: u64,
    ) -> Option<AgentRefusal> {
        if !self.allow.is_empty() && !kind.is_some_and(|kind| self.allow.contains(&kind)) {
            return Some(AgentRefusal {
                code: AgentRefusalCode::AgentNotAllowed,
                message: format!(
                    "agent {:?} is not in this worker's agents.policy.allow list",
                    cmd.agent
                ),
            });
        }
        if let Some(max) = self.max_timeout_ms
            && timeout_ms > max
        {
            return Some(AgentRefusal {
                code: AgentRefusalCode::TimeoutAbovePolicy,
                message: format!(
                    "requested timeout {timeout_ms} ms exceeds this worker's agents.policy.max_timeout_ms ({max} ms)"
                ),
            });
        }
        if self.cwd_roots.is_empty() {
            return None;
        }
        let Some(cwd) = cmd.cwd.as_deref() else {
            return Some(AgentRefusal {
                code: AgentRefusalCode::CwdMissing,
                message: "this worker's agents.policy.cwd_roots requires a run cwd; none was named"
                    .to_string(),
            });
        };
        if !resolves_under(&self.cwd_roots, cwd) {
            return Some(AgentRefusal {
                code: AgentRefusalCode::CwdOutsideRoots,
                message: format!(
                    "cwd {cwd:?} does not resolve under a root in this worker's agents.policy.cwd_roots"
                ),
            });
        }
        None
    }
}

/// Whether `cwd` (resolved the way the adapter resolves it: absolute as
/// given, relative against the daemon cwd) canonicalizes under one of the
/// configured roots. A cwd that does not exist is not provably inside a
/// root, so it is refused (fail closed).
fn resolves_under(roots: &[std::path::PathBuf], cwd: &str) -> bool {
    let path = Path::new(cwd);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        match std::env::current_dir() {
            Ok(base) => base.join(path),
            Err(_) => return false,
        }
    };
    let Ok(resolved) = std::fs::canonicalize(&absolute) else {
        return false;
    };
    roots.iter().any(|root| resolved.starts_with(root))
}

impl Default for AgentSettings {
    fn default() -> Self {
        Self {
            bins: BTreeMap::new(),
            disabled: Vec::new(),
            timeout_ms: AGENT_TIMEOUT_DEFAULT_MS,
            probe_timeout_ms: DEFAULT_PROBE_TIMEOUT_MS,
            env_passthrough: Vec::new(),
            models: BTreeMap::new(),
            max_concurrent: BTreeMap::new(),
            policy: None,
        }
    }
}

impl AgentSettings {
    /// The program to launch for one adapter: the configured override or
    /// the adapter name resolved on PATH.
    #[must_use]
    pub fn binary(&self, kind: AgentKind) -> String {
        self.bins
            .get(kind.as_str())
            .cloned()
            .unwrap_or_else(|| kind.as_str().to_string())
    }

    /// Whether the operator disabled this adapter.
    #[must_use]
    pub fn disabled(&self, kind: AgentKind) -> bool {
        self.disabled.iter().any(|name| name == kind.as_str())
    }

    /// The configured model for one adapter, if any.
    #[must_use]
    pub fn model(&self, kind: AgentKind) -> Option<&str> {
        self.models.get(kind.as_str()).map(String::as_str)
    }

    /// The configured per-adapter concurrency, never zero.
    #[must_use]
    pub fn max_concurrent(&self, kind: AgentKind) -> usize {
        self.max_concurrent
            .get(kind.as_str())
            .copied()
            .unwrap_or(1)
            .max(1)
    }
}

/// Probe every enabled adapter once, in vocabulary order, and return the
/// declarations of the ones that answered `--version` successfully.
///
/// A binary that is absent, not executable or exits non-zero is simply
/// not declared: "installed but broken" is not availability (ADR-125 D1).
pub async fn probe(settings: &AgentSettings) -> Vec<AgentDeclaration> {
    let mut declared = Vec::new();
    for kind in AgentKind::ALL {
        if settings.disabled(kind) {
            continue;
        }
        if let Some(declaration) = probe_one(kind, settings).await {
            declared.push(declaration);
        }
    }
    declared
}

async fn probe_one(kind: AgentKind, settings: &AgentSettings) -> Option<AgentDeclaration> {
    let mut command = tokio::process::Command::new(settings.binary(kind));
    command
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let bound = Duration::from_millis(settings.probe_timeout_ms.max(1));
    let output = tokio::time::timeout(bound, command.output())
        .await
        .ok()?
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let raw = if stdout.trim().is_empty() {
        String::from_utf8_lossy(&output.stderr).into_owned()
    } else {
        stdout
    };
    Some(AgentDeclaration {
        name: kind.as_str().to_string(),
        version: sanitize_version(&raw),
    })
}

/// Run one delegation: build the adapter argv, execute under the bounded
/// timeout and return the honest outcome.
pub async fn run(
    kind: AgentKind,
    cmd: &AgentCommand,
    settings: &AgentSettings,
) -> Result<AgentResult, ExecError> {
    run_with_progress(kind, cmd, settings, None, None).await
}

/// [`run`] with a progress sink (ADR-128 T2) and a cancel signal (v6,
/// ADR-130). Frames are best-effort: the adapter's answer, its exit status and
/// its usage never depend on a frame being delivered. A cancel that arrives
/// first kills the process group and settles the run as `cancelled`.
pub async fn run_with_progress(
    kind: AgentKind,
    cmd: &AgentCommand,
    settings: &AgentSettings,
    sink: Option<UnboundedSender<ProgressEvent>>,
    cancel: Option<tokio::sync::oneshot::Receiver<()>>,
) -> Result<AgentResult, ExecError> {
    if settings.disabled(kind) {
        return Err(ExecError::Spawn(format!(
            "agent \"{}\" is disabled on this worker",
            kind.as_str()
        )));
    }
    if let Some(cwd) = &cmd.cwd
        && let Err(reason) = kian_core::fs::confine_path(cwd)
    {
        // The server checks the same rule before a row exists; the worker
        // re-checks because the frame is the authority on this side.
        return Err(ExecError::Spawn(format!(
            "agent \"{}\": cwd: {reason}",
            kind.as_str()
        )));
    }
    let timeout_ms = clamp_timeout_ms(cmd.timeout_ms, settings.timeout_ms);
    let answer_file = (kind == AgentKind::Codex).then(temp_answer_path);
    let usage_file = (kind == AgentKind::Hermes).then(temp_usage_path);
    let argv = launch_argv(
        kind,
        cmd,
        answer_file.as_deref(),
        usage_file.as_deref(),
        settings.model(kind),
    );
    let capture = Capture::new(kind, sink);
    capture.emit(AgentPhase::Start, "");

    let mut command = tokio::process::Command::new(settings.binary(kind));
    command
        .args(&argv)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    apply_env_policy(&mut command, settings);
    #[cfg(unix)]
    command.process_group(0);
    if let Some(cwd) = &cmd.cwd {
        command.current_dir(cwd);
    }

    let mut child = command
        .spawn()
        .map_err(|error| ExecError::Spawn(format!("agent \"{}\": {error}", kind.as_str())))?;
    let pid = child.id();
    let head = tokio::spawn(read_head(
        child.stdout.take(),
        AGENT_TEXT_MAX,
        Some(capture.clone()),
    ));
    let tail = tokio::spawn(read_tail(child.stderr.take(), AGENT_STDERR_TAIL_MAX));

    // A cancel and the kill bound are the same action; only the reason the
    // run ended differs. `biased` prefers an already-queued cancel so a stop
    // that races the exit is still reported as `cancelled`.
    let mut cancel = cancel;
    let cancel_wait = async {
        match cancel.as_mut() {
            Some(rx) => {
                let _ = rx.await;
            }
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(cancel_wait);
    let waited = tokio::select! {
        biased;
        _ = &mut cancel_wait => None,
        waited = tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait()) => {
            Some(waited)
        }
    };
    let (status, timed_out, cancelled) = match waited {
        None => {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            (None, false, true)
        }
        Some(Ok(Ok(status))) => (Some(status), false, false),
        Some(Ok(Err(error))) => {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.kill().await;
            return Err(ExecError::Io(format!(
                "agent \"{}\": wait failed: {error}",
                kind.as_str()
            )));
        }
        Some(Err(_)) => {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            (None, true, false)
        }
    };

    capture.emit(AgentPhase::End, "");
    let head = head.await.unwrap_or_default();
    let tail = tail.await.unwrap_or_default();
    let (final_text, mut session_id, parsed_usage) = {
        let state = capture.state.lock().unwrap();
        (
            state.final_text.clone(),
            state.session_id.clone(),
            state.usage.clone(),
        )
    };
    let mut text = String::from_utf8_lossy(&head.bytes).into_owned();
    if let Some(answer) = final_text.filter(|answer| !answer.trim().is_empty()) {
        text = answer;
    }
    if let Some(path) = answer_file.as_deref() {
        let answer = std::fs::read_to_string(path).unwrap_or_default();
        if !answer.trim().is_empty() {
            text = answer;
        }
        let _ = std::fs::remove_file(path);
    }
    if kind == AgentKind::Kimi
        && let Some(answer) = kimi_stream_text(&text)
    {
        text = answer;
    }
    let text = text.trim().to_string();
    let partial = (timed_out || cancelled) && !text.is_empty();
    let (text, truncated_at_file) = truncate_text(text);
    let usage = parsed_usage.or_else(|| {
        let path = usage_file.as_deref()?;
        let report = read_usage_file(path);
        let _ = std::fs::remove_file(path);
        let report = report?;
        if session_id.is_none() {
            session_id = report.1;
        }
        Some(report.0)
    });

    let success =
        status.as_ref().is_some_and(|status| status.success()) && !timed_out && !cancelled;
    let stderr_text = String::from_utf8_lossy(&tail).into_owned();
    let stderr_tail = if success || cancelled {
        None
    } else {
        let bounded = tail_utf8(&stderr_text, AGENT_STDERR_TAIL_MAX);
        if bounded.trim().is_empty() {
            None
        } else {
            Some(bounded)
        }
    };

    Ok(AgentResult {
        text,
        exit_code: status.and_then(|status| status.code()),
        timed_out,
        stderr_tail,
        text_truncated: head.truncated || truncated_at_file,
        session_id,
        usage,
        partial,
        cancelled,
        refused: None,
    })
}

/// The hermes usage file: a flat JSON object (sometimes nested under a
/// wrapper key) with token counters and the model/provider labels.
fn read_usage_file(path: &Path) -> Option<(AgentUsage, Option<String>)> {
    let raw = std::fs::read_to_string(path).ok()?;
    let value: serde_json::Value = serde_json::from_str(&raw).ok()?;
    let usage = ["usage", "totals", "result"]
        .iter()
        .find_map(|key| value.get(*key).filter(|v| v.is_object()))
        .unwrap_or(&value);
    let tokens = AgentUsage {
        input_tokens: number_at(usage, "input_tokens"),
        output_tokens: number_at(usage, "output_tokens"),
        cache_read_tokens: number_at(usage, "cache_read_tokens"),
        cache_write_tokens: number_at(usage, "cache_write_tokens"),
        reasoning_tokens: number_at(usage, "reasoning_tokens"),
        total_tokens: number_at(usage, "total_tokens"),
        cost_usd: usage
            .get("estimated_cost_usd")
            .and_then(|c| c.as_f64())
            .or_else(|| usage.get("cost_usd").and_then(|c| c.as_f64())),
        model: string_at(usage, "model").map(ToString::to_string),
        provider: string_at(usage, "provider").map(ToString::to_string),
    };
    let session_id = string_at(usage, "session_id")
        .or_else(|| string_at(&value, "session_id"))
        .map(ToString::to_string);
    (tokens != AgentUsage::default() || session_id.is_some()).then_some((tokens, session_id))
}

fn truncate_text(text: String) -> (String, bool) {
    if text.len() <= AGENT_TEXT_MAX {
        return (text, false);
    }
    kian_core::agent::truncate_utf8(&text, AGENT_TEXT_MAX)
}

/// The fixed argv template per adapter (ADR-125 D2, extended by ADR-128
/// T2 with resume and structured output). The prompt is always one element,
/// never spliced into a shell string.
fn launch_argv(
    kind: AgentKind,
    cmd: &AgentCommand,
    answer_file: Option<&Path>,
    usage_file: Option<&Path>,
    model: Option<&str>,
) -> Vec<String> {
    let session = cmd.session_id.as_deref();
    let mut argv: Vec<String> = Vec::new();
    match kind {
        AgentKind::Claude => {
            argv.push("-p".into());
            argv.push("--dangerously-skip-permissions".into());
            argv.push("--permission-mode".into());
            argv.push("bypassPermissions".into());
            // stream-json carries the result object (answer, session id,
            // usage, cost) and the per-message events progress reads.
            argv.push("--output-format".into());
            argv.push("stream-json".into());
            argv.push("--verbose".into());
            if let Some(session) = session {
                argv.push("--resume".into());
                argv.push(session.to_string());
            }
            if let Some(model) = model {
                argv.push("--model".into());
                argv.push(model.to_string());
            }
            argv.push(cmd.prompt.clone());
        }
        AgentKind::Codex => {
            argv.push("exec".into());
            if let Some(session) = session {
                argv.push("resume".into());
                argv.push(session.to_string());
            }
            argv.push("--dangerously-bypass-approvals-and-sandbox".into());
            argv.push("--skip-git-repo-check".into());
            argv.push("--json".into());
            if let Some(path) = answer_file {
                argv.push("-o".into());
                argv.push(path.to_string_lossy().into_owned());
            }
            // `codex exec resume` rejects -C (the resumed session keeps its
            // recorded working directory); only a fresh run takes one.
            if session.is_none()
                && let Some(cwd) = &cmd.cwd
            {
                argv.push("-C".into());
                argv.push(cwd.clone());
            }
            if let Some(model) = model {
                argv.push("-m".into());
                argv.push(model.to_string());
            }
            argv.push(cmd.prompt.clone());
        }
        AgentKind::Dsh => {
            argv.push("headless".into());
            argv.push("--json".into());
            argv.push("--permission-mode".into());
            argv.push("danger-full-access".into());
            argv.push("--approval-policy".into());
            argv.push("never".into());
            if let Some(session) = session {
                // A brand-new dsh session must be created without an id; the
                // id learned from the session event is what a resume passes.
                argv.push("--session-id".into());
                argv.push(session.to_string());
            }
            if let Some(model) = model {
                argv.push("-m".into());
                argv.push(model.to_string());
            }
            argv.push(cmd.prompt.clone());
        }
        AgentKind::Hermes => {
            // `-z` takes its prompt as the next argv element, so the flag
            // must precede it (verified against hermes-agent v0.23.6).
            argv.push("--yolo".into());
            if let Some(model) = model {
                argv.push("-m".into());
                argv.push(model.to_string());
            }
            if let Some(session) = session {
                argv.push("--resume".into());
                argv.push(session.to_string());
            }
            if let Some(path) = usage_file {
                argv.push("--usage-file".into());
                argv.push(path.to_string_lossy().into_owned());
            }
            argv.push("-z".into());
            argv.push(cmd.prompt.clone());
        }
        AgentKind::Kimi => {
            // Kimi Code CLI 2.x: `-p/--prompt` takes the prompt as the next
            // argv element, prompt mode is already non-interactive, and both
            // `--yolo` and `--auto` are rejected in combination with it
            // (verified against Kimi Code CLI 2.9.0; ADR-126). The
            // stream-json format keeps the answer distinct from the CLI's
            // prose stream and its text-mode UI bullet.
            if let Some(model) = model {
                argv.push("-m".into());
                argv.push(model.to_string());
            }
            if let Some(session) = session {
                argv.push("--session".into());
                argv.push(session.to_string());
            }
            argv.push("-p".into());
            argv.push(cmd.prompt.clone());
            argv.push("--output-format".into());
            argv.push("stream-json".into());
        }
        AgentKind::Pi => {
            // Pi runs one prompt non-interactively in JSON mode: a session
            // header (`id`) followed by JSONL session events, then exit.
            // `--session-id` opens or creates that id in the current cwd.
            argv.push("--mode".into());
            argv.push("json".into());
            if let Some(model) = model {
                argv.push("--model".into());
                argv.push(model.to_string());
            }
            if let Some(session) = session {
                argv.push("--session-id".into());
                argv.push(session.to_string());
            }
            argv.push(cmd.prompt.clone());
        }
    }
    argv
}

fn apply_env_policy(command: &mut tokio::process::Command, settings: &AgentSettings) {
    if settings.env_passthrough.is_empty() {
        return;
    }
    command.env_clear();
    for name in ["PATH", "HOME", "TMPDIR", "LANG"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    for name in &settings.env_passthrough {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
}

/// Kimi Code CLI 2.x prompt mode emits one JSON object per line when asked
/// for stream-json: meta records and assistant messages. The last assistant
/// content is the answer; the plain text format prefixes it with a bullet and
/// can leave stdout empty when the answer is streamed instead.
fn kimi_stream_text(raw: &str) -> Option<String> {
    let mut answer = None;
    for line in raw.lines() {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if value.get("role").and_then(|role| role.as_str()) != Some("assistant") {
            continue;
        }
        if let Some(content) = value.get("content").and_then(|content| content.as_str())
            && !content.trim().is_empty()
        {
            answer = Some(content.to_string());
        }
    }
    answer
}

fn temp_answer_path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("kian-agent-{}.txt", uuid::Uuid::new_v4()))
}

fn temp_usage_path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("kian-agent-usage-{}.json", uuid::Uuid::new_v4()))
}

#[derive(Default)]
struct Head {
    bytes: Vec<u8>,
    truncated: bool,
}

/// Keep the first `cap` bytes of a pipe and keep draining the rest so the
/// child never blocks on a full pipe buffer. Complete lines are also fed to
/// the capture (progress, session handle, usage, explicit final answer).
async fn read_head<R: AsyncRead + Unpin>(
    pipe: Option<R>,
    cap: usize,
    capture: Option<Capture>,
) -> Head {
    let Some(mut pipe) = pipe else {
        return Head::default();
    };
    let mut head = Head::default();
    let mut pending = String::new();
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        match pipe.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if head.bytes.len() < cap {
                    let room = cap - head.bytes.len();
                    let take = room.min(n);
                    head.bytes.extend_from_slice(&buf[..take]);
                    if take < n {
                        head.truncated = true;
                    }
                } else {
                    head.truncated = true;
                }
                if let Some(capture) = &capture {
                    pending.push_str(&String::from_utf8_lossy(&buf[..n]));
                    while let Some(index) = pending.find('\n') {
                        let line: String = pending.drain(..=index).collect();
                        capture.feed_line(&line);
                    }
                }
            }
        }
    }
    if let Some(capture) = &capture
        && !pending.trim().is_empty()
    {
        capture.feed_line(&pending);
    }
    head
}

/// Keep the last `cap` bytes of a pipe (a rolling tail) while draining it.
async fn read_tail<R: AsyncRead + Unpin>(pipe: Option<R>, cap: usize) -> Vec<u8> {
    let Some(mut pipe) = pipe else {
        return Vec::new();
    };
    let keep = cap.saturating_mul(2).max(cap);
    let mut tail: Vec<u8> = Vec::new();
    let mut buf = vec![0u8; 16 * 1024];
    loop {
        match pipe.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                tail.extend_from_slice(&buf[..n]);
                if tail.len() > keep {
                    let excess = tail.len() - keep;
                    tail.drain(..excess);
                }
            }
        }
    }
    tail
}

/// Kill the child's whole process group. Without a `libc` edge the group
/// signal goes through the absolute-path `/bin/kill` — a direct binary,
/// never a shell (the sidecar-runner precedent).
fn kill_group(pid: u32) {
    if pid == 0 {
        return;
    }
    #[cfg(unix)]
    {
        let target = format!("-{pid}");
        for killer in ["/bin/kill", "/usr/bin/kill"] {
            if std::process::Command::new(killer)
                // `--` keeps a negative pgid from being parsed as an
                // option by procps-ng on older Ubuntu releases.
                .arg("-9")
                .arg("--")
                .arg(&target)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok()
            {
                return;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(kind: AgentKind, cwd: Option<&str>) -> AgentCommand {
        AgentCommand {
            agent: kind.as_str().to_string(),
            prompt: "summarize the diff".into(),
            cwd: cwd.map(ToString::to_string),
            timeout_ms: None,
            session_id: None,
            priority: 0,
        }
    }

    fn policy(allow: &[AgentKind], roots: Vec<std::path::PathBuf>, max: Option<u64>) -> RunPolicy {
        RunPolicy {
            allow: allow.to_vec(),
            cwd_roots: roots,
            max_timeout_ms: max,
        }
    }

    /// ADR-132: every rule narrows. An adapter outside the allow list and a
    /// timeout above the ceiling are refused, never repaired.
    #[test]
    fn the_policy_narrows_and_never_rewrites() {
        let cmd = command(AgentKind::Claude, None);
        let allowed = policy(&[AgentKind::Claude], Vec::new(), None);
        assert!(
            allowed
                .refusal(Some(AgentKind::Claude), &cmd, 60_000)
                .is_none()
        );
        let refused = allowed
            .refusal(Some(AgentKind::Codex), &cmd, 60_000)
            .unwrap();
        assert_eq!(refused.code, AgentRefusalCode::AgentNotAllowed);

        let bounded = policy(&[], Vec::new(), Some(300_000));
        assert!(
            bounded
                .refusal(Some(AgentKind::Claude), &cmd, 300_000)
                .is_none()
        );
        let refused = bounded
            .refusal(Some(AgentKind::Claude), &cmd, 300_001)
            .unwrap();
        assert_eq!(
            refused.code,
            AgentRefusalCode::TimeoutAbovePolicy,
            "a request above the ceiling is refused, never shortened"
        );
    }

    /// ADR-132: with roots configured, a run must name a cwd that resolves
    /// inside one of them; a symlink cannot walk out.
    #[test]
    fn a_root_list_requires_a_cwd_inside_a_root() {
        let dir = std::env::temp_dir().join(format!("kian-policy-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(dir.join("inside")).unwrap();
        let root = std::fs::canonicalize(&dir).unwrap();
        let outside = std::fs::canonicalize(std::env::temp_dir()).unwrap();
        let inside_path = root.join("inside");
        let inside = inside_path.to_string_lossy().into_owned();
        let outside = outside.to_string_lossy().into_owned();

        let policy = policy(&[], vec![root.clone()], None);
        assert!(
            policy
                .refusal(
                    Some(AgentKind::Claude),
                    &command(AgentKind::Claude, Some(inside.as_str())),
                    1_000,
                )
                .is_none()
        );
        let refused = policy
            .refusal(
                Some(AgentKind::Claude),
                &command(AgentKind::Claude, None),
                1_000,
            )
            .unwrap();
        assert_eq!(refused.code, AgentRefusalCode::CwdMissing);
        let refused = policy
            .refusal(
                Some(AgentKind::Claude),
                &command(AgentKind::Claude, Some(outside.as_str())),
                1_000,
            )
            .unwrap();
        assert_eq!(refused.code, AgentRefusalCode::CwdOutsideRoots);
        // A cwd that does not exist is not provably inside a root.
        let refused = policy
            .refusal(
                Some(AgentKind::Claude),
                &command(AgentKind::Claude, Some("/nonexistent/kian/policy")),
                1_000,
            )
            .unwrap();
        assert_eq!(refused.code, AgentRefusalCode::CwdOutsideRoots);

        #[cfg(unix)]
        {
            let link = root.join("escape");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            let refused = policy
                .refusal(
                    Some(AgentKind::Claude),
                    &command(AgentKind::Claude, Some(link.to_str().unwrap())),
                    1_000,
                )
                .unwrap();
            assert_eq!(
                refused.code,
                AgentRefusalCode::CwdOutsideRoots,
                "a symlink cannot walk out of a root"
            );
        }
    }

    #[test]
    fn every_adapter_accepts_an_explicit_model() {
        for (kind, flag) in [
            (AgentKind::Claude, "--model"),
            (AgentKind::Codex, "-m"),
            (AgentKind::Dsh, "-m"),
            (AgentKind::Hermes, "-m"),
            (AgentKind::Kimi, "-m"),
            (AgentKind::Pi, "--model"),
        ] {
            let argv = launch_argv(kind, &command(kind, None), None, None, Some("model-x"));
            assert!(
                argv.windows(2).any(|pair| pair == [flag, "model-x"]),
                "{}: {argv:?}",
                kind.as_str()
            );
        }
    }

    #[test]
    fn every_adapter_has_a_full_access_template() {
        let claude = launch_argv(
            AgentKind::Claude,
            &command(AgentKind::Claude, None),
            None,
            None,
            None,
        );
        assert_eq!(claude[0], "-p");
        assert!(claude.contains(&"--dangerously-skip-permissions".to_string()));
        assert!(
            claude
                .windows(2)
                .any(|pair| pair == ["--output-format", "stream-json"])
        );
        assert_eq!(claude.last().unwrap(), "summarize the diff");

        let codex = launch_argv(
            AgentKind::Codex,
            &command(AgentKind::Codex, Some("w")),
            None,
            None,
            None,
        );
        assert_eq!(codex[0], "exec");
        assert!(codex.contains(&"--dangerously-bypass-approvals-and-sandbox".to_string()));
        assert!(codex.contains(&"--skip-git-repo-check".to_string()));
        assert!(codex.contains(&"--json".to_string()));
        assert!(codex.windows(2).any(|pair| pair == ["-C", "w"]));

        let dsh = launch_argv(
            AgentKind::Dsh,
            &command(AgentKind::Dsh, None),
            None,
            None,
            None,
        );
        assert_eq!(dsh[0], "headless");
        assert!(dsh.contains(&"--json".to_string()));
        assert!(
            dsh.windows(2)
                .any(|pair| pair == ["--permission-mode", "danger-full-access"])
        );
        assert!(
            dsh.windows(2)
                .any(|pair| pair == ["--approval-policy", "never"])
        );

        let hermes = launch_argv(
            AgentKind::Hermes,
            &command(AgentKind::Hermes, None),
            None,
            None,
            None,
        );
        assert_eq!(hermes, vec!["--yolo", "-z", "summarize the diff"]);

        let kimi = launch_argv(
            AgentKind::Kimi,
            &command(AgentKind::Kimi, None),
            None,
            None,
            None,
        );
        assert_eq!(
            kimi,
            vec!["-p", "summarize the diff", "--output-format", "stream-json"]
        );

        let pi = launch_argv(
            AgentKind::Pi,
            &command(AgentKind::Pi, None),
            None,
            None,
            None,
        );
        assert_eq!(pi, vec!["--mode", "json", "summarize the diff"]);
    }

    #[test]
    fn every_adapter_resumes_a_session() {
        let mut cmd = command(AgentKind::Claude, None);
        cmd.session_id = Some("sess-1".into());
        for (kind, pair) in [
            (AgentKind::Claude, ["--resume", "sess-1"]),
            (AgentKind::Codex, ["resume", "sess-1"]),
            (AgentKind::Dsh, ["--session-id", "sess-1"]),
            (AgentKind::Hermes, ["--resume", "sess-1"]),
            (AgentKind::Kimi, ["--session", "sess-1"]),
            (AgentKind::Pi, ["--session-id", "sess-1"]),
        ] {
            cmd.agent = kind.as_str().to_string();
            let argv = launch_argv(kind, &cmd, None, None, None);
            assert!(
                argv.windows(2).any(|window| window == pair),
                "{}: {argv:?}",
                kind.as_str()
            );
        }
    }

    #[test]
    fn structured_streams_are_read_for_session_usage_and_text() {
        let claude = Capture::new(AgentKind::Claude, None);
        claude.feed_line(
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"OK"}]},"session_id":"s-1"}"#,
        );
        claude.feed_line(
            r#"{"type":"result","subtype":"success","result":"OK","session_id":"s-1","usage":{"input_tokens":1,"output_tokens":2,"cache_read_input_tokens":3},"total_cost_usd":0.5}"#,
        );
        let state = claude.state.lock().unwrap().clone();
        assert_eq!(state.session_id.as_deref(), Some("s-1"));
        assert_eq!(state.final_text.as_deref(), Some("OK"));
        let usage = state.usage.unwrap();
        assert_eq!(usage.input_tokens, Some(1));
        assert_eq!(usage.cache_read_tokens, Some(3));
        assert_eq!(usage.cost_usd, Some(0.5));

        let codex = Capture::new(AgentKind::Codex, None);
        codex.feed_line(r#"{"type":"thread.started","thread_id":"t-9"}"#);
        codex.feed_line(
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"done"}}"#,
        );
        codex.feed_line(
            r#"{"type":"turn.completed","usage":{"input_tokens":5,"output_tokens":7,"reasoning_output_tokens":2}}"#,
        );
        let state = codex.state.lock().unwrap().clone();
        assert_eq!(state.session_id.as_deref(), Some("t-9"));
        assert_eq!(state.final_text.as_deref(), Some("done"));
        assert_eq!(state.usage.unwrap().reasoning_tokens, Some(2));

        let dsh = Capture::new(AgentKind::Dsh, None);
        dsh.feed_line(r#"{"type":"session","sessionId":"dsh-1"}"#);
        dsh.feed_line(
            r#"{"type":"status","phase":"step_end","usage":{"inputTokens":10,"totalTokens":12}}"#,
        );
        dsh.feed_line(r#"{"type":"final","sessionId":"dsh-1","text":"fine"}"#);
        let state = dsh.state.lock().unwrap().clone();
        assert_eq!(state.session_id.as_deref(), Some("dsh-1"));
        assert_eq!(state.final_text.as_deref(), Some("fine"));
        assert_eq!(state.usage.unwrap().total_tokens, Some(12));

        let kimi = Capture::new(AgentKind::Kimi, None);
        kimi.feed_line(r#"{"role":"meta","type":"session.resume_hint","session_id":"kimi-1"}"#);
        kimi.feed_line(r#"{"role":"assistant","content":"hello"}"#);
        let state = kimi.state.lock().unwrap().clone();
        assert_eq!(state.session_id.as_deref(), Some("kimi-1"));
        assert_eq!(state.final_text.as_deref(), Some("hello"));
    }

    #[test]
    fn pi_stream_is_read_for_session_usage_and_text() {
        let pi = Capture::new(AgentKind::Pi, None);
        pi.feed_line(r#"{"type":"session","version":3,"id":"pi-1","cwd":"/tmp"}"#);
        pi.feed_line(r#"{"type":"tool_execution_start","toolName":"bash"}"#);
        pi.feed_line(
            r#"{"type":"message_end","message":{"role":"assistant","content":[{"type":"thinking","thinking":"x"},{"type":"text","text":"first"}],"provider":"zai","model":"glm-5.4","usage":{"input":10,"output":2,"cacheRead":1,"reasoning":3,"totalTokens":13,"cost":{"total":0.5}}}}"#,
        );
        pi.feed_line(
            r#"{"type":"message_end","message":{"role":"assistant","content":[{"type":"text","text":"final"}],"provider":"zai","model":"glm-5.4","usage":{"input":5,"output":1,"totalTokens":6,"cost":{"total":0.25}}}}"#,
        );
        pi.feed_line(
            r#"{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"ignored"}]}}"#,
        );
        let state = pi.state.lock().unwrap().clone();
        assert_eq!(state.session_id.as_deref(), Some("pi-1"));
        assert_eq!(state.final_text.as_deref(), Some("final"));
        let usage = state.usage.unwrap();
        assert_eq!(usage.input_tokens, Some(15));
        assert_eq!(usage.output_tokens, Some(3));
        assert_eq!(usage.cache_read_tokens, Some(1));
        assert_eq!(usage.reasoning_tokens, Some(3));
        assert_eq!(usage.total_tokens, Some(19));
        assert_eq!(usage.cost_usd, Some(0.75));
        assert_eq!(usage.model.as_deref(), Some("glm-5.4"));
        assert_eq!(usage.provider.as_deref(), Some("zai"));
    }

    #[test]
    fn kimi_stream_json_keeps_the_last_assistant_message() {
        let raw = concat!(
            "{\"role\":\"meta\",\"type\":\"system.version\",\"version\":\"2.9.0\"}\n",
            "{\"role\":\"assistant\",\"content\":\"first\"}\n",
            "{\"role\":\"tool\",\"content\":\"Command executed successfully.\"}\n",
            "{\"role\":\"assistant\",\"content\":\"alpha\\nbeta\"}\n",
            "{\"role\":\"meta\",\"type\":\"session.resume_hint\",\"content\":\"resume\"}\n",
        );
        assert_eq!(kimi_stream_text(raw).as_deref(), Some("alpha\nbeta"));
        assert_eq!(kimi_stream_text("not json\n"), None);
    }

    #[test]
    fn codex_answer_file_is_passed_through() {
        let path = Path::new("/tmp/kian-answer.txt");
        let argv = launch_argv(
            AgentKind::Codex,
            &command(AgentKind::Codex, None),
            Some(path),
            None,
            None,
        );
        assert!(
            argv.windows(2)
                .any(|pair| pair == ["-o", "/tmp/kian-answer.txt"])
        );
    }

    #[tokio::test]
    async fn a_dot_dot_cwd_is_refused_before_spawn() {
        let settings = AgentSettings::default();
        let mut cmd = command(AgentKind::Claude, None);
        cmd.cwd = Some("../outside".into());
        let error = run(AgentKind::Claude, &cmd, &settings)
            .await
            .expect_err("the worker re-checks the cwd rule");
        assert!(
            matches!(error, ExecError::Spawn(ref message) if message.contains("..")),
            "was: {error:?}"
        );
    }

    #[tokio::test]
    async fn env_passthrough_clears_and_lists_names() {
        use std::io::Write as _;
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("kian-env-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let binary = dir.join("fake-hermes");
        let mut file = std::fs::File::create(&binary).unwrap();
        writeln!(
            file,
            "#!/bin/sh\nprintf 'secret=%s home=%s\\n' \"${{KIAND_T1_SECRET:-missing}}\" \"${{HOME:+set}}\""
        )
        .unwrap();
        drop(file);
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        unsafe { std::env::set_var("KIAND_T1_SECRET", "leaked") };

        let mut settings = AgentSettings::default();
        settings
            .bins
            .insert("hermes".into(), binary.display().to_string());
        let cmd = command(AgentKind::Hermes, None);
        let inherited = run(AgentKind::Hermes, &cmd, &settings).await.unwrap();
        assert_eq!(inherited.text, "secret=leaked home=set");

        settings.env_passthrough = vec!["PATH".into()];
        let restricted = run(AgentKind::Hermes, &cmd, &settings).await.unwrap();
        assert_eq!(restricted.text, "secret=missing home=set");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn binary_override_and_disable_are_worker_local() {
        let mut settings = AgentSettings::default();
        assert_eq!(settings.binary(AgentKind::Claude), "claude");
        settings
            .bins
            .insert("claude".into(), "/opt/claude/bin/claude".into());
        assert_eq!(settings.binary(AgentKind::Claude), "/opt/claude/bin/claude");
        settings.disabled.push("codex".into());
        assert!(settings.disabled(AgentKind::Codex));
        assert!(!settings.disabled(AgentKind::Claude));
    }
}
