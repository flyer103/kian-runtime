//! KiandProto v0 wire types (DESIGN §4.3).
//!
//! Two frame directions over one bidirectional stream:
//! - [`ServerFrame`] — server → endpoint (welcome, command, ping, bye);
//! - [`EndpointFrame`] — endpoint → server (hello, heartbeat, result).
//!
//! Every message is serde-serialized JSON; each frame carries the protocol
//! `v` it was written for (or a handshake that pins it). v0 is provisional:
//! wire-format churn is expected when bundle lands `kian-exec`.

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufRead, AsyncBufReadExt as _};
use uuid::Uuid;

use kian_core::agent::{AgentCommand, AgentDeclaration, AgentPhase, AgentResult};
use kian_core::fs::{FsCommand, FsResult};
use kian_core::seams::{ExecCommand, ExecResult};

/// Version of the KiandProto wire protocol implemented by this crate.
pub const PROTOCOL_VERSION: u32 = 7;

/// Largest accepted frame line. Every legal v5 frame fits; a longer line
/// is a transport error and closes the connection (ADR-128 T1).
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// Read one newline-delimited frame without letting a hostile or buggy
/// peer grow the buffer past [`MAX_FRAME_BYTES`]. The final line may end
/// at EOF without a newline.
pub async fn read_frame<R: AsyncBufRead + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<String>> {
    read_frame_with_limit(reader, MAX_FRAME_BYTES).await
}

async fn read_frame_with_limit<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
) -> std::io::Result<Option<String>> {
    let mut out: Vec<u8> = Vec::new();
    let mut oversized = false;
    let mut any = false;
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if !any {
                return Ok(None);
            }
            break;
        }
        any = true;
        let newline = available.iter().position(|byte| *byte == 10);
        let consume = newline.map_or(available.len(), |pos| pos + 1);
        let mut chunk = &available[..consume];
        if newline.is_some() {
            chunk = &chunk[..chunk.len() - 1];
        }
        if !oversized {
            if out.len() + chunk.len() > limit {
                oversized = true;
                out.clear();
            } else {
                out.extend_from_slice(chunk);
            }
        }
        reader.consume(consume);
        if newline.is_some() {
            break;
        }
    }
    if oversized {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("KiandProto frame exceeds {limit} bytes"),
        ));
    }
    String::from_utf8(out).map(Some).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "KiandProto frame is not UTF-8",
        )
    })
}

/// The closed register-refusal reason set (v1) — this crate's own
/// independent declaration of the server half's contract (the mirror
/// discipline; see the module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalReason {
    VersionMismatch,
    BadToken,
    DuplicateStatic,
    IdConflict,
    Disabled,
}

impl RefusalReason {
    /// The wire name (`version_mismatch`, `bad_token`, ...). Error text
    /// and log lines use this, never a Debug rendering.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::VersionMismatch => "version_mismatch",
            Self::BadToken => "bad_token",
            Self::DuplicateStatic => "duplicate_static",
            Self::IdConflict => "id_conflict",
            Self::Disabled => "disabled",
        }
    }
}

/// The shared worker token as it travels inside a register frame.
///
/// Redacting on purpose: `Debug`/`Display` print `<redacted>` so `{:?}`
/// of a whole frame — the common accidental leak path — can never print
/// the value. Serialization is the bare string.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisterToken(String);

impl RegisterToken {
    pub fn new(value: String) -> Self {
        Self(value)
    }

    /// The raw value — the server compares constant-time; never log it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for RegisterToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

impl std::fmt::Display for RegisterToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Correlation id for one command execution. Scopes exactly one in-flight
/// execution — never persisted, never a session key (brain–hand
/// separation).
pub type CommandId = Uuid;

/// Serializable command failure mirroring the exec seam's `ExecError`
/// (which is not serde-shaped; it stays a core type).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandError {
    pub code: ErrorCode,
    pub message: String,
}

/// Failure categories, pre-aligned with `kian_core::seams::ExecError`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Spawn,
    Timeout,
    Io,
}

/// Server → endpoint frames.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    /// Handshake answer: server accepts the endpoint at version `v`.
    /// `heartbeat_ms`, when present, overrides the endpoint's configured
    /// heartbeat interval (server-directed liveness cadence).
    Welcome {
        #[serde(default)]
        v: u32,
        heartbeat_ms: Option<u64>,
    },
    /// Execute one command; answer with a [`EndpointFrame::CommandResult`]
    /// carrying the same `id`.
    Command { id: CommandId, cmd: ExecCommand },
    /// Execute one filesystem command (v2, ADR-023); answer with an
    /// [`EndpointFrame::FsCommandResult`] carrying the same `id`.
    #[serde(rename = "fs_command")]
    FsCommandFrame { id: CommandId, cmd: FsCommand },
    /// Run one delegation on this machine (v4, ADR-125); answer with an
    /// [`EndpointFrame::AgentResultFrame`] carrying the same `id`. An
    /// unknown adapter name is a typed error, never a fallback program.
    #[serde(rename = "agent_command")]
    AgentCommandFrame { id: CommandId, cmd: AgentCommand },
    /// Stop one in-flight agent run (v6, ADR-130). Idempotent: a cancel for
    /// an unknown, finished or duplicated id is ignored, and the run's own
    /// `agent_result` (with `cancelled`) remains the only settlement.
    #[serde(rename = "agent_cancel")]
    AgentCancel { id: CommandId },
    /// Liveness probe; the endpoint answers with an immediate heartbeat.
    Ping,
    /// Graceful close.
    Bye,
    /// Typed register refusal (v1): the server closes the connection
    /// right after this frame. `detail` interpolates only the
    /// `endpoint_id` and protocol versions — never a token.
    Rejected {
        reason: RefusalReason,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

/// Endpoint → server frames.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EndpointFrame {
    /// Handshake opener: endpoint announces its protocol version and
    /// concurrency cap. `max_concurrent` lets the server reason about
    /// in-flight pressure without any extra round trip.
    Hello {
        v: u32,
        endpoint_id: String,
        max_concurrent: u32,
    },
    /// Worker-dial registration handshake (v1): announce identity,
    /// optional description, the shared worker token, the protocol
    /// revision (`version` — the frozen spelling; `hello` says `v`) and
    /// the concurrency cap. Answered by `welcome` or a typed `rejected`.
    Register {
        endpoint_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        token: RegisterToken,
        version: u32,
        max_concurrent: u32,
        /// The worker's declared capabilities (v3, ADR-029). Optional;
        /// omitted when empty.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        capabilities: Vec<String>,
        /// The adapters this worker probed successfully at startup (v4,
        /// ADR-125). Optional; omitted when empty, so every v3 register
        /// byte is unchanged. Ordered by probe order.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        agents: Vec<AgentDeclaration>,
    },
    /// Liveness signal, emitted on the negotiated interval and on ping.
    /// `inflight` reports this connection's executing commands.
    Heartbeat {
        endpoint_id: String,
        ts_ms: u64,
        inflight: u32,
    },
    /// Result of one [`ServerFrame::Command`]. Exactly one of
    /// `result` / `error` is present (enforced by the constructors).
    #[serde(rename = "result")]
    CommandResult {
        id: CommandId,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<ExecResult>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<CommandError>,
    },
    /// Result of one [`ServerFrame::FsCommandFrame`] (v2, ADR-023).
    /// Exactly one of `result` / `error` is present.
    #[serde(rename = "fs_result")]
    FsCommandResult {
        id: CommandId,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<FsResult>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<CommandError>,
    },
    /// Result of one [`ServerFrame::AgentCommandFrame`] (v4, ADR-125).
    /// Exactly one of `result` / `error` is present.
    #[serde(rename = "agent_result")]
    AgentResultFrame {
        id: CommandId,
        #[serde(skip_serializing_if = "Option::is_none")]
        result: Option<AgentResult>,
        #[serde(skip_serializing_if = "Option::is_none")]
        error: Option<CommandError>,
    },
    /// Best-effort progress for one in-flight agent run (v5, ADR-128 D3).
    /// Never cached and never settles the row; a lost line is lost.
    #[serde(rename = "agent_progress")]
    AgentProgress {
        id: CommandId,
        seq: u64,
        phase: AgentPhase,
        text: String,
        at_ms: u64,
    },
    /// Graceful leave (v1): same bytes as the server's `bye`.
    Bye,
}

impl EndpointFrame {
    /// Build a successful command result frame.
    pub fn command_ok(id: CommandId, result: ExecResult) -> Self {
        Self::CommandResult {
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Build a failed command result frame.
    pub fn command_failed(id: CommandId, error: CommandError) -> Self {
        Self::CommandResult {
            id,
            result: None,
            error: Some(error),
        }
    }

    /// Build a successful filesystem result frame (v2).
    pub fn fs_ok(id: CommandId, result: FsResult) -> Self {
        Self::FsCommandResult {
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Build a failed filesystem result frame (v2).
    pub fn fs_failed(id: CommandId, error: CommandError) -> Self {
        Self::FsCommandResult {
            id,
            result: None,
            error: Some(error),
        }
    }

    /// The correlation id when this is a result frame (either family).
    pub fn command_id(&self) -> Option<CommandId> {
        match self {
            Self::CommandResult { id, .. }
            | Self::FsCommandResult { id, .. }
            | Self::AgentResultFrame { id, .. } => Some(*id),
            _ => None,
        }
    }

    /// Build a successful agent result frame (v4).
    pub fn agent_ok(id: CommandId, result: AgentResult) -> Self {
        Self::AgentResultFrame {
            id,
            result: Some(result),
            error: None,
        }
    }

    /// Build a failed agent result frame (v4).
    pub fn agent_failed(id: CommandId, error: CommandError) -> Self {
        Self::AgentResultFrame {
            id,
            result: None,
            error: Some(error),
        }
    }

    /// Build one progress line (v5).
    pub fn agent_progress(
        id: CommandId,
        seq: u64,
        phase: AgentPhase,
        text: String,
        at_ms: u64,
    ) -> Self {
        Self::AgentProgress {
            id,
            seq,
            phase,
            text,
            at_ms,
        }
    }

    /// Split a progress line into its parts (v5).
    pub fn progress_parts(&self) -> Option<(CommandId, u64, AgentPhase, String, u64)> {
        match self {
            Self::AgentProgress {
                id,
                seq,
                phase,
                text,
                at_ms,
            } => Some((*id, *seq, *phase, text.clone(), *at_ms)),
            _ => None,
        }
    }

    /// Split an agent result frame into its outcome parts (v4).
    pub fn agent_result_parts(
        &self,
    ) -> Option<(CommandId, Option<AgentResult>, Option<CommandError>)> {
        match self {
            Self::AgentResultFrame { id, result, error } => {
                Some((*id, result.clone(), error.clone()))
            }
            _ => None,
        }
    }

    /// Split a filesystem result frame into its outcome parts (v2).
    pub fn fs_result_parts(&self) -> Option<(CommandId, Option<FsResult>, Option<CommandError>)> {
        match self {
            Self::FsCommandResult { id, result, error } => {
                Some((*id, result.clone(), error.clone()))
            }
            _ => None,
        }
    }

    /// Outcome of a result frame: `Ok` or the command failure.
    ///
    /// # Panics
    /// If called on a non-result frame or a malformed one (both impossible
    /// through the constructors).
    pub fn outcome(&self) -> Result<&ExecResult, &CommandError> {
        match self {
            Self::CommandResult {
                result: Some(result),
                error: None,
                ..
            } => Ok(result),
            Self::CommandResult {
                result: None,
                error: Some(error),
                ..
            } => Err(error),
            _ => panic!("command result frame must carry exactly one of result/error"),
        }
    }
}

impl From<kian_core::seams::ExecError> for CommandError {
    fn from(err: kian_core::seams::ExecError) -> Self {
        match err {
            kian_core::seams::ExecError::Spawn(message) => Self {
                code: ErrorCode::Spawn,
                message,
            },
            kian_core::seams::ExecError::Timeout => Self {
                code: ErrorCode::Timeout,
                message: "execution timed out".into(),
            },
            kian_core::seams::ExecError::Io(message) => Self {
                code: ErrorCode::Io,
                message,
            },
        }
    }
}

/// Serialize a server frame as one JSON line (no trailing newline).
pub fn encode_server_frame(frame: &ServerFrame) -> String {
    serde_json::to_string(frame).expect("server frames always serialize")
}

/// Serialize an endpoint frame as one JSON line (no trailing newline).
pub fn encode_endpoint_frame(frame: &EndpointFrame) -> String {
    serde_json::to_string(frame).expect("endpoint frames always serialize")
}

/// Parse one server frame line.
pub fn decode_server_frame(line: &str) -> Result<ServerFrame, serde_json::Error> {
    serde_json::from_str(line)
}

/// Parse one endpoint frame line.
pub fn decode_endpoint_frame(line: &str) -> Result<EndpointFrame, serde_json::Error> {
    serde_json::from_str(line)
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use uuid::Uuid;

    use super::*;

    /// v1 golden: the full register frame — description present, token as
    /// a bare string, revision spelled `version` (locked asymmetry).
    #[test]
    fn v1_golden_register_full() {
        let frame = EndpointFrame::Register {
            endpoint_id: "builder-1".into(),
            description: Some("linux builder".into()),
            token: RegisterToken::new("t0ken-not-a-secret".into()),
            version: 1,
            max_concurrent: 4,
            capabilities: Vec::new(),
            agents: Vec::new(),
        };
        assert_eq!(
            serde_json::to_value(&frame).unwrap(),
            json!({
                "type": "register",
                "endpoint_id": "builder-1",
                "description": "linux builder",
                "token": "t0ken-not-a-secret",
                "version": 1,
                "max_concurrent": 4
            })
        );
    }

    /// v1 golden: register without a description omits the key entirely
    /// (there is no `"description":null` form).
    #[test]
    fn v1_golden_register_without_description() {
        let frame = EndpointFrame::Register {
            endpoint_id: "builder-1".into(),
            description: None,
            token: RegisterToken::new("t0ken-not-a-secret".into()),
            version: 1,
            max_concurrent: 4,
            capabilities: Vec::new(),
            agents: Vec::new(),
        };
        let value = serde_json::to_value(&frame).unwrap();
        assert_eq!(
            value,
            json!({
                "type": "register",
                "endpoint_id": "builder-1",
                "token": "t0ken-not-a-secret",
                "version": 1,
                "max_concurrent": 4
            })
        );
        assert!(value.get("description").is_none());
    }

    /// v5 golden: the register frame carries the optional capability list
    /// and the optional declared-agent list; both are omitted when empty,
    /// never `null`. A v4 worker and a v3 worker share this frame shape —
    /// only `version` and the additive keys differ.
    #[test]
    fn v5_golden_register_with_capabilities_and_agents() {
        let frame = EndpointFrame::Register {
            endpoint_id: "iphone".into(),
            description: Some("iPhone worker".into()),
            token: RegisterToken::new("t0ken-not-a-secret".into()),
            version: PROTOCOL_VERSION,
            max_concurrent: 1,
            capabilities: vec!["exec".into(), "apple-calendar".into()],
            agents: Vec::new(),
        };
        assert_eq!(
            serde_json::to_value(&frame).unwrap(),
            json!({
                "type": "register",
                "endpoint_id": "iphone",
                "description": "iPhone worker",
                "token": "t0ken-not-a-secret",
                "version": 7,
                "max_concurrent": 1,
                "capabilities": ["exec", "apple-calendar"]
            })
        );

        let with_agents = EndpointFrame::Register {
            endpoint_id: "mac-mini".into(),
            description: None,
            token: RegisterToken::new("t0ken-not-a-secret".into()),
            version: PROTOCOL_VERSION,
            max_concurrent: 2,
            capabilities: Vec::new(),
            agents: vec![
                AgentDeclaration {
                    name: "codex".into(),
                    version: "codex-cli 0.166.0".into(),
                },
                AgentDeclaration {
                    name: "claude".into(),
                    version: "2.1.318".into(),
                },
            ],
        };
        assert_eq!(
            serde_json::to_value(&with_agents).unwrap(),
            json!({
                "type": "register",
                "endpoint_id": "mac-mini",
                "token": "t0ken-not-a-secret",
                "version": 7,
                "max_concurrent": 2,
                "agents": [
                    {"name": "codex", "version": "codex-cli 0.166.0"},
                    {"name": "claude", "version": "2.1.318"}
                ]
            })
        );
        // A v3 register (no agents key) still decodes into empty.
        let v3: EndpointFrame = serde_json::from_value(json!({
            "type": "register",
            "endpoint_id": "old",
            "token": "t",
            "version": 3,
            "max_concurrent": 1
        }))
        .unwrap();
        match v3 {
            EndpointFrame::Register { agents, .. } => assert!(agents.is_empty()),
            other => panic!("expected register, got {other:?}"),
        }
        let empty = EndpointFrame::Register {
            endpoint_id: "builder-1".into(),
            description: None,
            token: RegisterToken::new("t0ken-not-a-secret".into()),
            version: PROTOCOL_VERSION,
            max_concurrent: 4,
            capabilities: Vec::new(),
            agents: Vec::new(),
        };
        assert!(
            serde_json::to_value(&empty)
                .unwrap()
                .get("capabilities")
                .is_none()
        );
    }

    /// v1 golden: the worker's bye is `{"type":"bye"}`.
    #[test]
    fn v1_golden_bye() {
        assert_eq!(
            serde_json::to_value(&EndpointFrame::Bye).unwrap(),
            json!({"type": "bye"})
        );
    }

    /// v1 decode goldens: welcome (both heartbeat forms) and every
    /// refusal reason parse into typed values — a mismatch is a typed
    /// error path, never a panic.
    #[test]
    fn v1_decode_goldens_welcome_and_every_rejection() {
        let welcome: ServerFrame =
            serde_json::from_value(json!({"type": "welcome", "v": 1, "heartbeat_ms": 10000}))
                .unwrap();
        assert_eq!(
            welcome,
            ServerFrame::Welcome {
                v: 1,
                heartbeat_ms: Some(10_000)
            }
        );

        let welcome_none: ServerFrame =
            serde_json::from_value(json!({"type": "welcome", "v": 1, "heartbeat_ms": null}))
                .unwrap();
        assert_eq!(
            welcome_none,
            ServerFrame::Welcome {
                v: 1,
                heartbeat_ms: None
            }
        );

        for (reason, wire) in [
            (RefusalReason::VersionMismatch, "version_mismatch"),
            (RefusalReason::BadToken, "bad_token"),
            (RefusalReason::DuplicateStatic, "duplicate_static"),
            (RefusalReason::IdConflict, "id_conflict"),
            (RefusalReason::Disabled, "disabled"),
        ] {
            let frame: ServerFrame = serde_json::from_value(json!({
                "type": "rejected",
                "reason": wire
            }))
            .unwrap();
            assert_eq!(
                frame,
                ServerFrame::Rejected {
                    reason,
                    detail: None
                }
            );
            // Round-trips back to the minimal bytes.
            assert_eq!(
                serde_json::to_value(&frame).unwrap(),
                json!({"type": "rejected", "reason": wire})
            );
        }

        let with_detail: ServerFrame = serde_json::from_value(json!({
            "type": "rejected",
            "reason": "version_mismatch",
            "detail": "server speaks KiandProto 1; worker announced 0"
        }))
        .unwrap();
        assert_eq!(
            with_detail,
            ServerFrame::Rejected {
                reason: RefusalReason::VersionMismatch,
                detail: Some("server speaks KiandProto 1; worker announced 0".into()),
            }
        );

        // The reason set is closed: an unknown string is a decode error.
        assert!(serde_json::from_value::<RefusalReason>(json!("nope")).is_err());
    }

    /// P3: the token newtype redacts in Debug/Display; the wire form is
    /// the bare string. `{:?}` of a whole register frame must not leak.
    #[test]
    fn v1_register_token_debug_is_redacted() {
        let token = RegisterToken::new("t0ken-not-a-secret".into());
        assert!(!format!("{token:?}").contains("t0ken-not-a-secret"));
        assert!(format!("{token:?}").contains("<redacted>"));
        assert!(!format!("{token}").contains("t0ken-not-a-secret"));
        assert_eq!(
            serde_json::to_value(&token).unwrap(),
            json!("t0ken-not-a-secret")
        );
        let frame = EndpointFrame::Register {
            endpoint_id: "builder-1".into(),
            description: None,
            token,
            version: 1,
            max_concurrent: 4,
            capabilities: Vec::new(),
            agents: Vec::new(),
        };
        assert!(!format!("{frame:?}").contains("t0ken-not-a-secret"));
    }

    fn cmd(argv: &[&str]) -> ExecCommand {
        ExecCommand {
            argv: argv.iter().map(|s| s.to_string()).collect(),
            env: Default::default(),
            cwd: None,
            timeout_ms: None,
        }
    }

    fn rt<T>(val: &T)
    where
        T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
    {
        let ser = serde_json::to_value(val).unwrap();
        let back: T = serde_json::from_value(ser).unwrap();
        assert_eq!(&back, val);
    }

    /// Golden JSON shapes for every frame variant — the wire contract of
    /// KiandProto v0. Churn is expected for bundle; until then these are
    /// frozen so the in-process mock and this crate cannot drift apart
    /// silently.
    #[test]
    fn frames_golden_json_and_round_trip() {
        let id = Uuid::nil();

        let welcome = ServerFrame::Welcome {
            v: 1,
            heartbeat_ms: Some(100),
        };
        assert_eq!(
            serde_json::to_value(&welcome).unwrap(),
            json!({"type": "welcome", "v": 1, "heartbeat_ms": 100})
        );

        let command = ServerFrame::Command {
            id,
            cmd: cmd(&["ls"]),
        };
        assert_eq!(
            serde_json::to_value(&command).unwrap(),
            json!({
                "type": "command",
                "id": "00000000-0000-0000-0000-000000000000",
                "cmd": {"argv": ["ls"], "env": {}, "cwd": null, "timeout_ms": null}
            })
        );

        assert_eq!(
            serde_json::to_value(&ServerFrame::Ping).unwrap(),
            json!({"type": "ping"})
        );
        assert_eq!(
            serde_json::to_value(&ServerFrame::Bye).unwrap(),
            json!({"type": "bye"})
        );

        let hello = EndpointFrame::Hello {
            v: 1,
            endpoint_id: "dev".into(),
            max_concurrent: 4,
        };
        assert_eq!(
            serde_json::to_value(&hello).unwrap(),
            json!({"type": "hello", "v": 1, "endpoint_id": "dev", "max_concurrent": 4})
        );

        let heartbeat = EndpointFrame::Heartbeat {
            endpoint_id: "dev".into(),
            ts_ms: 7,
            inflight: 2,
        };
        assert_eq!(
            serde_json::to_value(&heartbeat).unwrap(),
            json!({"type": "heartbeat", "endpoint_id": "dev", "ts_ms": 7, "inflight": 2})
        );

        let ok = EndpointFrame::command_ok(
            id,
            ExecResult {
                exit_code: Some(0),
                stdout: "out".into(),
                stderr: String::new(),
                timed_out: false,
                redactions: Vec::new(),
            },
        );
        assert_eq!(
            serde_json::to_value(&ok).unwrap(),
            json!({
                "type": "result",
                "id": "00000000-0000-0000-0000-000000000000",
                "result": {"exit_code": 0, "stdout": "out", "stderr": "", "timed_out": false}
            })
        );

        let failed = EndpointFrame::command_failed(
            id,
            CommandError {
                code: ErrorCode::Timeout,
                message: "execution timed out".into(),
            },
        );
        assert_eq!(
            serde_json::to_value(&failed).unwrap(),
            json!({
                "type": "result",
                "id": "00000000-0000-0000-0000-000000000000",
                "error": {"code": "timeout", "message": "execution timed out"}
            })
        );

        // v5: an agent result carries the resume handle, usage and the
        // partial flag; omitted members stay absent, never null.
        let agent = EndpointFrame::agent_ok(
            id,
            AgentResult {
                text: "ok".into(),
                exit_code: Some(0),
                timed_out: false,
                stderr_tail: None,
                text_truncated: false,
                session_id: Some("sess-1".into()),
                usage: Some(kian_core::agent::AgentUsage {
                    input_tokens: Some(3),
                    output_tokens: Some(2),
                    ..Default::default()
                }),
                partial: false,
                cancelled: false,
                refused: None,
            },
        );
        assert_eq!(
            serde_json::to_value(&agent).unwrap(),
            json!({
                "type": "agent_result",
                "id": "00000000-0000-0000-0000-000000000000",
                "result": {
                    "text": "ok",
                    "exit_code": 0,
                    "timed_out": false,
                    "stderr_tail": null,
                    "text_truncated": false,
                    "session_id": "sess-1",
                    "usage": {"input_tokens": 3, "output_tokens": 2},
                    "partial": false,
                    "cancelled": false
                }
            })
        );

        let progress = EndpointFrame::agent_progress(
            id,
            3,
            kian_core::agent::AgentPhase::Output,
            "working".into(),
            7,
        );
        assert_eq!(
            serde_json::to_value(&progress).unwrap(),
            json!({
                "type": "agent_progress",
                "id": "00000000-0000-0000-0000-000000000000",
                "seq": 3,
                "phase": "output",
                "text": "working",
                "at_ms": 7
            })
        );
        assert_eq!(progress.command_id(), None);
        assert!(progress.progress_parts().is_some());

        // Round-trips through the serde value tree.
        rt(&welcome);
        rt(&command);
        rt(&ServerFrame::Ping);
        rt(&ServerFrame::Bye);
        rt(&hello);
        rt(&heartbeat);
        rt(&ok);
        rt(&failed);

        // Exactly one of result/error on the wire.
        assert!(ok.outcome().is_ok());
        assert!(failed.outcome().is_err());
        assert_eq!(ok.command_id(), Some(id));
    }

    /// A welcome without a version field decodes with `v == 0`
    /// (`#[serde(default)]`, frozen v0 byte behavior). Since v1 the
    /// endpoint must treat that as a version mismatch — the default is
    /// *not* the current version.
    #[test]
    fn welcome_version_defaults_when_absent() {
        let welcome: ServerFrame = serde_json::from_value(json!({"type": "welcome"})).unwrap();
        assert_eq!(
            welcome,
            ServerFrame::Welcome {
                v: 0,
                heartbeat_ms: None
            }
        );
        assert_ne!(
            welcome,
            ServerFrame::Welcome {
                v: PROTOCOL_VERSION,
                heartbeat_ms: None
            }
        );
    }

    /// The line codec round-trips both directions.
    #[test]
    fn encode_decode_line_round_trip() {
        let frames = vec![
            ServerFrame::Welcome {
                v: 1,
                heartbeat_ms: Some(250),
            },
            ServerFrame::Rejected {
                reason: RefusalReason::BadToken,
                detail: None,
            },
            ServerFrame::Rejected {
                reason: RefusalReason::VersionMismatch,
                detail: Some("server speaks KiandProto 1; worker announced 0".into()),
            },
            ServerFrame::Command {
                id: Uuid::new_v4(),
                cmd: cmd(&["echo", "hi"]),
            },
            ServerFrame::Ping,
            ServerFrame::Bye,
        ];
        for frame in &frames {
            assert_eq!(
                &decode_server_frame(&encode_server_frame(frame)).unwrap(),
                frame
            );
        }

        let endpoint_frames = vec![
            EndpointFrame::Hello {
                v: 1,
                endpoint_id: "e".into(),
                max_concurrent: 1,
            },
            EndpointFrame::Register {
                endpoint_id: "builder-1".into(),
                description: None,
                token: RegisterToken::new("t0ken-not-a-secret".into()),
                version: PROTOCOL_VERSION,
                max_concurrent: 4,
                capabilities: Vec::new(),
                agents: Vec::new(),
            },
            EndpointFrame::Bye,
            EndpointFrame::Heartbeat {
                endpoint_id: "e".into(),
                ts_ms: 42,
                inflight: 1,
            },
            EndpointFrame::command_ok(
                Uuid::new_v4(),
                ExecResult {
                    exit_code: None,
                    stdout: String::new(),
                    stderr: String::new(),
                    timed_out: true,
                    redactions: Vec::new(),
                },
            ),
            EndpointFrame::command_failed(
                Uuid::new_v4(),
                kian_core::seams::ExecError::Spawn("no such binary".into()).into(),
            ),
        ];
        for frame in &endpoint_frames {
            assert_eq!(
                &decode_endpoint_frame(&encode_endpoint_frame(frame)).unwrap(),
                frame
            );
        }
    }

    #[tokio::test]
    async fn frame_reader_refuses_an_oversized_line() {
        let mut small = tokio::io::BufReader::new(&b"1234567890\n"[..]);
        assert!(read_frame_with_limit(&mut small, 4).await.is_err());

        let mut exact = tokio::io::BufReader::new(&b"1234\n"[..]);
        assert_eq!(
            read_frame_with_limit(&mut exact, 4)
                .await
                .unwrap()
                .as_deref(),
            Some("1234")
        );

        let mut eof = tokio::io::BufReader::new(&b"tail"[..]);
        assert_eq!(
            read_frame_with_limit(&mut eof, 4).await.unwrap().as_deref(),
            Some("tail")
        );
    }

    /// v6 (ADR-130): one control frame, no reason and no payload.
    #[test]
    fn agent_cancel_golden_v6() {
        let id = CommandId::nil();
        let frame = ServerFrame::AgentCancel { id };
        assert_eq!(
            serde_json::to_value(&frame).unwrap(),
            json!({"type": "agent_cancel", "id": id})
        );
        assert_eq!(
            serde_json::from_value::<ServerFrame>(serde_json::to_value(&frame).unwrap()).unwrap(),
            frame
        );
    }
    /// v7: a refusal is a settled result, not a command error. Every outcome
    /// member stays at its "never ran" value and the reason is typed.
    #[test]
    fn v7_golden_agent_refusal_is_a_settled_result() {
        let id = CommandId::nil();
        let frame = EndpointFrame::agent_ok(
            id,
            kian_core::agent::AgentResult {
                text: String::new(),
                exit_code: None,
                timed_out: false,
                stderr_tail: None,
                text_truncated: false,
                session_id: None,
                usage: None,
                partial: false,
                cancelled: false,
                refused: Some(kian_core::agent::AgentRefusal {
                    code: kian_core::agent::AgentRefusalCode::AgentNotAllowed,
                    message: "agent is not allowed by this worker policy".into(),
                }),
            },
        );
        assert_eq!(
            serde_json::to_value(&frame).unwrap(),
            json!({
                "type": "agent_result",
                "id": "00000000-0000-0000-0000-000000000000",
                "result": {
                    "text": "",
                    "exit_code": null,
                    "timed_out": false,
                    "stderr_tail": null,
                    "text_truncated": false,
                    "partial": false,
                    "cancelled": false,
                    "refused": {
                        "code": "agent_not_allowed",
                        "message": "agent is not allowed by this worker policy"
                    }
                }
            })
        );
    }
}
