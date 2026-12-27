//! Worker-delegated local agent contract (KiandProto v5, ADR-125/ADR-128).
//!
//! Pure types plus the value rules both halves apply: the closed adapter
//! vocabulary, the declaration sanitizer, the command/result bounds and
//! the UTF-8-safe truncation helpers. No I/O and no launch policy lives
//! here — the argv template per adapter is the worker own code, so a
//! server (or a model) can never turn a delegation into an arbitrary
//! program launch.
//!
//! A declaration is evidence of a successful probe at registration time.
//! It is neither authority nor a live guarantee (the ADR-032 rule,
//! extended by one sentence): the binary can disappear between
//! declaration and run, and the run then fails honestly.

use serde::{Deserialize, Serialize};

/// The maximum number of agents one worker may declare in a register
/// frame. Headroom for vocabulary growth, not a promise (ADR-125 D1).
pub const MAX_AGENTS: usize = 8;

/// Longest accepted agent name (all six current names are six bytes or
/// fewer).
pub const AGENT_NAME_MAX: usize = 16;

/// Longest accepted version string: the first line of the CLI own
/// --version output, trimmed and bounded.
pub const AGENT_VERSION_MAX: usize = 64;

/// Largest prompt the server hands a worker (bytes). Checked before a
/// queue row exists, so an oversized prompt never costs a round trip.
pub const AGENT_PROMPT_MAX: usize = 256 * 1024;

/// Largest answer text a worker returns (bytes). A longer answer is
/// truncated with text_truncated: true, never silently dropped.
pub const AGENT_TEXT_MAX: usize = 1 << 20;

/// How much of a failed run stderr is kept (the tail).
pub const AGENT_STDERR_TAIL_MAX: usize = 4 * 1024;

/// Lower bound of a run timeout (a sub-second agent run is a mistake).
pub const AGENT_TIMEOUT_MIN_MS: u64 = 1_000;

/// Upper bound of a run timeout (six hours).
pub const AGENT_TIMEOUT_MAX_MS: u64 = 21_600_000;

/// Default run timeout when the command carries none (thirty minutes).
pub const AGENT_TIMEOUT_DEFAULT_MS: u64 = 1_800_000;

/// Longest accepted resume handle (opaque to the server; the worker maps it
/// onto the adapter own resume flag).
pub const AGENT_SESSION_ID_MAX: usize = 128;

/// Largest progress line a worker pushes for one run (bytes). A longer line
/// is truncated, never dropped.
pub const AGENT_PROGRESS_TEXT_MAX: usize = 4 * 1024;

/// Lowest accepted queue priority (the agent_start knob).
pub const AGENT_PRIORITY_MIN: i32 = -100;

/// Highest accepted queue priority.
pub const AGENT_PRIORITY_MAX: i32 = 100;

/// The closed adapter vocabulary. A name outside this set is dropped from
/// a declaration and refused at invocation time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentKind {
    Codex,
    Claude,
    Dsh,
    Hermes,
    Kimi,
    Pi,
}

impl AgentKind {
    /// Every adapter the worker knows, in the order the worker probes them.
    pub const ALL: [Self; 6] = [
        Self::Codex,
        Self::Claude,
        Self::Dsh,
        Self::Hermes,
        Self::Kimi,
        Self::Pi,
    ];

    /// The wire / tool-facing name.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
            Self::Dsh => "dsh",
            Self::Hermes => "hermes",
            Self::Kimi => "kimi",
            Self::Pi => "pi",
        }
    }

    /// Parse a wire name; anything outside the closed set is None.
    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "codex" => Some(Self::Codex),
            "claude" => Some(Self::Claude),
            "dsh" => Some(Self::Dsh),
            "hermes" => Some(Self::Hermes),
            "kimi" => Some(Self::Kimi),
            "pi" => Some(Self::Pi),
            _ => None,
        }
    }
}

/// One agent a worker declared in its register frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentDeclaration {
    /// One of the six adapter names.
    pub name: String,
    /// The sanitized first line of the adapter own --version output.
    pub version: String,
}

/// One delegation sent to a bound worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentCommand {
    /// Adapter name; validated against the closed set by the worker.
    pub agent: String,
    /// The whole task, verbatim.
    pub prompt: String,
    /// Working directory for the run; None means the worker default.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Run bound in milliseconds; None means agents.timeout_ms.
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    /// Opaque resume handle from a previous run; None starts a new
    /// conversation. The server never interprets it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Queue priority for an async run; 0 (the default) is ordinary.
    #[serde(default, skip_serializing_if = "is_zero_priority")]
    pub priority: i32,
}

fn is_zero_priority(value: &i32) -> bool {
    *value == 0
}

/// The honest outcome of one agent run. Not `Eq`: usage carries a float.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentResult {
    /// The final answer text (truncated at AGENT_TEXT_MAX).
    pub text: String,
    /// None when the adapter was killed or did not exit normally.
    #[serde(default)]
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    /// The tail of stderr for a failed run; None for a clean exit with
    /// no stderr to report.
    #[serde(default)]
    pub stderr_tail: Option<String>,
    /// True iff text was cut at AGENT_TEXT_MAX.
    #[serde(default)]
    pub text_truncated: bool,
    /// The resume handle for the next run; None when the adapter did not
    /// expose one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Token usage and cost when the adapter reported it; None means not
    /// observed (never zero).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<AgentUsage>,
    /// True iff the run was killed on its timeout and text is the partial
    /// output that had arrived.
    #[serde(default)]
    pub partial: bool,
    /// True iff the server asked the worker to stop this run (v6, ADR-130)
    /// and the worker killed it. A cancelled run is its own outcome: it is
    /// neither a failure nor a timeout, and `exit_code` is None.
    #[serde(default)]
    pub cancelled: bool,
    /// Some iff the worker declined to run this command under its own
    /// `agents.policy` (v7, ADR-132). A refused run never started: text is
    /// empty, `exit_code` is None, and it is neither a timeout nor a
    /// failure. The reason is typed so the server can surface it verbatim.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refused: Option<AgentRefusal>,
}

/// Why a worker declined to run an agent command (v7, ADR-132). The set is
/// closed: a policy can only refuse for one of these reasons, and every
/// reason is a static fact about the worker's configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRefusal {
    pub code: AgentRefusalCode,
    /// One operator-facing sentence; never a stack trace.
    pub message: String,
}

/// The closed refusal vocabulary (v7, ADR-132).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRefusalCode {
    /// The adapter is not in `agents.policy.allow`.
    AgentNotAllowed,
    /// A root list is configured and the command names no cwd.
    CwdMissing,
    /// The command cwd does not resolve under a configured root.
    CwdOutsideRoots,
    /// The effective timeout exceeds `agents.policy.max_timeout_ms`.
    TimeoutAbovePolicy,
}

/// Token accounting one adapter reported. Every field is optional: an
/// adapter that does not expose usage omits the whole object.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AgentUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
}

/// The phase one progress line reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentPhase {
    Start,
    Output,
    Tool,
    End,
}

/// One best-effort progress line pushed while a run is in flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProgress {
    pub seq: u64,
    pub phase: AgentPhase,
    pub text: String,
}

/// Sanitize one --version line: first line only, trimmed, control
/// characters removed, bounded to AGENT_VERSION_MAX bytes on a char
/// boundary. Empty input becomes "unknown" so a working adapter is never
/// dropped for lacking a version string.
#[must_use]
pub fn sanitize_version(raw: &str) -> String {
    let first = raw.lines().next().unwrap_or("").trim();
    let cleaned: String = first
        .chars()
        .filter(|c| !c.is_control())
        .collect::<String>()
        .trim()
        .to_string();
    let cleaned = if cleaned.is_empty() {
        "unknown".to_string()
    } else {
        cleaned
    };
    let (bounded, _) = truncate_utf8(&cleaned, AGENT_VERSION_MAX);
    bounded
}

/// The server-side view of a worker declared agent list: drop unknown
/// names, duplicates, malformed entries and anything past MAX_AGENTS,
/// keeping declaration order. The caller audits the count difference
/// (never the raw strings).
#[must_use]
pub fn sanitize_agents(declared: &[AgentDeclaration]) -> Vec<AgentDeclaration> {
    let mut accepted: Vec<AgentDeclaration> = Vec::with_capacity(declared.len().min(MAX_AGENTS));
    for raw in declared {
        let name = raw.name.trim();
        if AgentKind::parse(name).is_none() || accepted.len() >= MAX_AGENTS {
            continue;
        }
        if accepted.iter().any(|existing| existing.name == name) {
            continue;
        }
        accepted.push(AgentDeclaration {
            name: name.to_string(),
            version: sanitize_version(&raw.version),
        });
    }
    accepted
}

/// Clamp a requested timeout into the accepted band. None means the
/// worker configured default (the caller passes it in so the two halves
/// stay independently testable).
#[must_use]
pub fn clamp_timeout_ms(requested: Option<u64>, default_ms: u64) -> u64 {
    let default = default_ms.clamp(AGENT_TIMEOUT_MIN_MS, AGENT_TIMEOUT_MAX_MS);
    requested
        .unwrap_or(default)
        .clamp(AGENT_TIMEOUT_MIN_MS, AGENT_TIMEOUT_MAX_MS)
}

/// Validate the parts of a command the server must reject **before** it
/// creates a queue row: a bounded prompt and a lexically confined cwd.
/// The timeout is clamped by the worker, never a refusal reason.
pub fn validate_agent_command(cmd: &AgentCommand) -> Result<(), String> {
    if cmd.prompt.len() > AGENT_PROMPT_MAX {
        return Err(format!(
            "prompt is {} bytes; the limit is {} bytes",
            cmd.prompt.len(),
            AGENT_PROMPT_MAX
        ));
    }
    if let Some(cwd) = &cmd.cwd {
        crate::fs::confine_path(cwd)?;
    }
    if let Some(session_id) = &cmd.session_id {
        if session_id.is_empty() {
            return Err("session_id is empty".into());
        }
        if session_id.len() > AGENT_SESSION_ID_MAX {
            return Err(format!(
                "session_id is {} bytes; the limit is {} bytes",
                session_id.len(),
                AGENT_SESSION_ID_MAX
            ));
        }
        if session_id.chars().any(char::is_control) {
            return Err("session_id contains a control character".into());
        }
    }
    Ok(())
}

/// Truncate at a UTF-8 boundary (max bytes) and report whether the input
/// was cut.
#[must_use]
pub fn truncate_utf8(text: &str, max: usize) -> (String, bool) {
    if text.len() <= max {
        return (text.to_string(), false);
    }
    let mut end = max;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[..end].to_string(), true)
}

/// Keep the last max bytes at a UTF-8 boundary (a stderr tail).
#[must_use]
pub fn tail_utf8(text: &str, max: usize) -> String {
    if text.len() <= max {
        return text.to_string();
    }
    let mut start = text.len() - max;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vocabulary_is_closed_and_round_trips() {
        for kind in AgentKind::ALL {
            assert_eq!(AgentKind::parse(kind.as_str()), Some(kind));
            assert_eq!(
                serde_json::to_value(kind).unwrap(),
                serde_json::json!(kind.as_str())
            );
        }
        assert_eq!(AgentKind::parse("opencode"), None);
        assert_eq!(AgentKind::parse("Claude"), None);
        assert_eq!(AgentKind::ALL.len(), 6);
    }

    #[test]
    fn declaration_sanitizer_drops_unknown_duplicates_and_overflow() {
        let declared = vec![
            AgentDeclaration {
                name: "claude".into(),
                version: "2.1.318".into(),
            },
            AgentDeclaration {
                name: " claude ".into(),
                version: "dup".into(),
            },
            AgentDeclaration {
                name: "opencode".into(),
                version: "1".into(),
            },
            AgentDeclaration {
                name: "codex".into(),
                version: "codex-cli 0.166.0\nextra line".into(),
            },
        ];
        let accepted = sanitize_agents(&declared);
        assert_eq!(accepted.len(), 2);
        assert_eq!(accepted[0].name, "claude");
        assert_eq!(accepted[1].version, "codex-cli 0.166.0");

        let many: Vec<AgentDeclaration> = AgentKind::ALL
            .iter()
            .cycle()
            .take(MAX_AGENTS + 4)
            .map(|kind| AgentDeclaration {
                name: kind.as_str().into(),
                version: "1".into(),
            })
            .collect();
        assert_eq!(sanitize_agents(&many).len(), 6);
    }

    #[test]
    fn version_is_bounded_on_a_char_boundary_and_never_empty() {
        assert_eq!(sanitize_version("  claude 2.1.318  "), "claude 2.1.318");
        assert_eq!(sanitize_version(""), "unknown");
        assert_eq!(sanitize_version("\n\t "), "unknown");
        let long = "é".repeat(100);
        let out = sanitize_version(&long);
        assert!(out.len() <= AGENT_VERSION_MAX);
        assert!(out.is_char_boundary(out.len()));
    }

    #[test]
    fn command_validation_bounds_prompt_and_cwd() {
        let ok = AgentCommand {
            agent: "codex".into(),
            prompt: "do the thing".into(),
            cwd: Some("work/repo".into()),
            timeout_ms: None,
            session_id: None,
            priority: 0,
        };
        assert!(validate_agent_command(&ok).is_ok());

        let too_long = AgentCommand {
            prompt: "x".repeat(AGENT_PROMPT_MAX + 1),
            ..ok.clone()
        };
        assert!(
            validate_agent_command(&too_long)
                .unwrap_err()
                .contains("limit")
        );

        let climbing = AgentCommand {
            cwd: Some("../etc".into()),
            ..ok
        };
        assert!(validate_agent_command(&climbing).is_err());
    }

    #[test]
    fn timeout_is_clamped_into_the_band() {
        assert_eq!(clamp_timeout_ms(None, AGENT_TIMEOUT_DEFAULT_MS), 1_800_000);
        assert_eq!(clamp_timeout_ms(Some(0), AGENT_TIMEOUT_DEFAULT_MS), 1_000);
        assert_eq!(
            clamp_timeout_ms(Some(u64::MAX), AGENT_TIMEOUT_DEFAULT_MS),
            AGENT_TIMEOUT_MAX_MS
        );
        assert_eq!(
            clamp_timeout_ms(Some(60_000), AGENT_TIMEOUT_DEFAULT_MS),
            60_000
        );
    }

    #[test]
    fn truncation_helpers_keep_utf8_intact() {
        let (out, cut) = truncate_utf8("héllo", 2);
        assert_eq!(out, "h");
        assert!(cut);
        let (out, cut) = truncate_utf8("héllo", 100);
        assert_eq!(out, "héllo");
        assert!(!cut);

        let tail = tail_utf8("héllo", 2);
        assert_eq!(tail, "lo");
    }

    #[test]
    fn result_wire_shape_is_fixed() {
        let result = AgentResult {
            text: "done".into(),
            exit_code: Some(0),
            timed_out: false,
            stderr_tail: None,
            text_truncated: false,
            session_id: None,
            usage: None,
            partial: false,
            cancelled: false,
            refused: None,
        };
        assert_eq!(
            serde_json::to_value(&result).unwrap(),
            serde_json::json!({
                "text": "done",
                "exit_code": 0,
                "timed_out": false,
                "stderr_tail": null,
                "text_truncated": false,
                "partial": false,
                "cancelled": false
            })
        );

        let cancelled = AgentResult {
            cancelled: true,
            ..result
        };
        assert_eq!(
            serde_json::to_value(&cancelled).unwrap()["cancelled"],
            serde_json::json!(true)
        );
        let absent: AgentResult =
            serde_json::from_value(serde_json::json!({"text": "x", "timed_out": false})).unwrap();
        assert!(!absent.cancelled, "a v5 result defaults to not cancelled");
        assert!(absent.refused.is_none(), "a v6 result carries no refusal");
    }

    #[test]
    fn a_refusal_is_typed_and_closed() {
        let refused = AgentResult {
            text: String::new(),
            exit_code: None,
            timed_out: false,
            stderr_tail: None,
            text_truncated: false,
            session_id: None,
            usage: None,
            partial: false,
            cancelled: false,
            refused: Some(AgentRefusal {
                code: AgentRefusalCode::CwdOutsideRoots,
                message: "cwd is outside the configured roots".into(),
            }),
        };
        let value = serde_json::to_value(&refused).unwrap();
        assert_eq!(value["refused"]["code"], "cwd_outside_roots");
        assert_eq!(value["text"], "");
        assert!(value["exit_code"].is_null());

        let unknown: Result<AgentRefusal, _> = serde_json::from_value(serde_json::json!({
            "code": "policy_looked_wrong",
            "message": "x"
        }));
        assert!(unknown.is_err(), "the refusal vocabulary is closed");
    }
}
