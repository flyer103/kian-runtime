//! RemoteAgentTool -- worker-delegated local agents as model-visible tools
//! (KiandProto v5, ADR-125 + ADR-128).
//!
//! One provider per worker endpoint carries the tools the ADRs fix:
//!
//! - agent_run: the synchronous family, exactly like exec: it derives a
//!   durable command id from the tool-call id, enqueues an agent row and
//!   waits only for the deployment's queue wait bound. A timeout_ms above
//!   that bound is refused before a row exists.
//! - agent_start: the same command through the async job row, lease and
//!   observer (mounted only when the deployment enabled async tools; the
//!   stop tool is reused unchanged). It alone accepts a queue priority.
//! - agent_status: the progress tail of one async agent job, read from the
//!   job row -- no wire round trip (mounted with the async half).
//! - agent_list: a local read of the server's registry projection, no wire
//!   round trip.
//!
//! The schemas never name an agent and never depend on what a worker
//! declared (WORKER-MODEL section 5): a declaration change must not move a
//! single prompt-prefix byte. The guard lives at invocation time: an agent
//! the worker did not declare is a typed refusal that names agent_list, and
//! a static-pin endpoint declares nothing at all (ADR-032 D4).

use std::sync::Arc;

use futures::future::BoxFuture;
use serde_json::json;

use kian_core::agent::{
    AGENT_PRIORITY_MAX, AGENT_PRIORITY_MIN, AgentCommand, AgentDeclaration, AgentKind,
    validate_agent_command,
};
use kian_core::seams::{ToolCall, ToolError, ToolProvider, ToolResult, ToolSchema};

use crate::async_tool::AsyncJobs;
use crate::store::WorkerCommand;
use crate::tool::command_id_for_tool_call;
use crate::{ExecWaitError, ExpiredRow, RemoteExecBackend, WaitPolicy};

const MAX_AGENT_STATUS_WAIT_MS: u64 = 30_000;

/// How this endpoint's declaration is known (an assembly fact, never a
/// declaration itself).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgentSurface {
    /// A registered worker (workers membership): its declaration rides the
    /// register frame and the registry projection.
    Registered,
    /// A configured static pin (ADR-032 D4): it declares nothing.
    StaticPin,
}

/// The agent_run / agent_start / agent_list surface for one endpoint.
#[derive(Clone)]
pub struct RemoteAgentTool {
    backend: Arc<RemoteExecBackend>,
    endpoint_id: String,
    surface: AgentSurface,
    jobs: Option<Arc<AsyncJobs>>,
}

impl RemoteAgentTool {
    /// The registered-worker surface (no async half; add it with
    /// `with_jobs` when the deployment mounts async tools).
    pub fn new(backend: Arc<RemoteExecBackend>, endpoint_id: impl Into<String>) -> Self {
        Self {
            backend,
            endpoint_id: endpoint_id.into(),
            surface: AgentSurface::Registered,
            jobs: None,
        }
    }

    /// The static-pin surface: agent_run refuses before a row exists.
    pub fn static_pin(backend: Arc<RemoteExecBackend>, endpoint_id: impl Into<String>) -> Self {
        Self {
            backend,
            endpoint_id: endpoint_id.into(),
            surface: AgentSurface::StaticPin,
            jobs: None,
        }
    }

    /// Attaches the async jobs engine the agent_start half admits through.
    #[must_use]
    pub fn with_jobs(mut self, jobs: Arc<AsyncJobs>) -> Self {
        self.jobs = Some(jobs);
        self
    }

    /// The endpoint this surface routes through.
    pub fn endpoint_id(&self) -> &str {
        &self.endpoint_id
    }

    /// The three schemas, in stable order (agent_run, agent_start,
    /// agent_list); agent_start is present only when the deployment mounts
    /// async tools, mirroring the start/stop pair.
    pub fn agent_schemas(async_tools: bool) -> Vec<ToolSchema> {
        let mut schemas = vec![ToolSchema {
            name: "agent_run".into(),
            description: "Hand one prompt to an agent CLI installed on the execution \
                endpoint and return its final answer. The call waits only for the \
                deployment's queue wait bound; a longer run is refused before anything \
                is queued -- use agent_start for work that may outlive the bound, and \
                never poll with sleep. The worker must have declared the adapter: call \
                agent_list first (the declared set is worker state, not a schema)."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "agent": {
                        "type": "string",
                        "description": "the declared agent adapter (see agent_list)"
                    },
                    "prompt": {"type": "string"},
                    "cwd": {"type": "string"},
                    "timeout_ms": {"type": "integer"},
                    "session_id": {
                        "type": "string",
                        "description": "resume handle from a previous run; omit to start a new session"
                    }
                },
                "required": ["agent", "prompt"]
            }),
        }];
        if async_tools {
            schemas.push(ToolSchema {
                name: "agent_start".into(),
                description: "Start a long agent run on the execution endpoint and return \
                    immediately with a job_id; the answer still arrives later as an input \
                    message (kian async_result). Use this for anything that may outlive the \
                    sync agent_run wait bound, and set timeout_ms for long work. After \
                    agent_start, end your turn: the worker session parks as awaiting_input \
                    and resumes automatically when the async_result arrives. Do not poll \
                    agent_status in a loop: each call consumes a worker iteration, and a \
                    wait-only status turn parks. One agent_status call is fine for a progress \
                    snapshot, then end your turn. Do not report the task complete before you \
                    have received and verified the job result, and stop cancels the job row."
                    .into(),
                parameters: json!({
                    "type": "object",
                    "properties": {
                        "agent": {
                            "type": "string",
                            "description": "the declared agent adapter (see agent_list)"
                        },
                        "prompt": {"type": "string"},
                        "cwd": {"type": "string"},
                        "session_id": {
                            "type": "string",
                            "description": "resume handle from a previous run; omit to start a new session"
                        },
                        "timeout_ms": {
                            "type": "integer",
                            "description": "worker-side kill bound in milliseconds; set this for \
                                long implementations. Omit to use the worker's agents.timeout_ms \
                                default"
                        },
                        "priority": {
                            "type": "integer",
                            "description": "queue order within this worker, -100..100 (default 0)"
                        }
                    },
                    "required": ["agent", "prompt"]
                }),
            });
            schemas.push(ToolSchema {
                name: "agent_status".into(),
                description: "Read the latest progress tail of an async agent job (agent_start) \
                    from its durable job row. Returns the job status, the last phase/text, and \
                    the session handle and usage once the job settled. Optional wait_ms \
                    long-polls (bounded by 30000) until status or progress changes. Use it for \
                    a single progress snapshot, not as a polling loop: each call consumes a \
                    worker iteration. The worker parks and resumes when the async_result \
                    arrives, so prefer ending your turn after agent_start. No wire round trip."
                    .into(),
                parameters: json!({
                    "type": "object",
                    "properties": {
                        "job_id": {"type": "string", "description": "the id agent_start returned"},
                        "wait_ms": {
                            "type": "integer",
                            "description": "optional long-poll bound in milliseconds (0..30000); \
                                returns early when status or progress changes"
                        }
                    },
                    "required": ["job_id"]
                }),
            });
        }
        schemas.push(ToolSchema {
            name: "agent_list".into(),
            description: "List the agent adapters this worker declared at registration. \
                A local read of the server's registry projection -- no wire round trip. \
                source says how fresh the evidence is: live, cached_declaration, or \
                static_pin (a static endpoint pin declares nothing)."
                .into(),
            parameters: json!({
                "type": "object",
                "properties": {},
            }),
        });
        schemas
    }

    /// The declaration this endpoint is acting on, plus its freshness label.
    async fn declaration(&self) -> Result<(Vec<AgentDeclaration>, &'static str), ToolError> {
        if self.surface == AgentSurface::StaticPin {
            return Ok((Vec::new(), "static_pin"));
        }
        let rows = self
            .backend
            .store()
            .endpoints_lenient()
            .await
            .map_err(|e| ToolError::Execution(format!("worker registry: {e}")))?;
        match rows.into_iter().find(|r| r.endpoint_id == self.endpoint_id) {
            Some(row) => {
                let source = if row.state == "online" {
                    "live"
                } else {
                    "cached_declaration"
                };
                Ok((row.agents, source))
            }
            // Nothing durable is known yet (the worker never registered in
            // this database). An honest empty declaration, never a guess.
            None => Ok((Vec::new(), "cached_declaration")),
        }
    }

    /// The invocation-time gate shared by both running tools: static pins
    /// refuse, and an undeclared agent refuses with a hint at agent_list.
    fn gate(
        &self,
        agent: &str,
        declared: &[AgentDeclaration],
        source: &str,
        call_id: &str,
    ) -> Option<ToolResult> {
        if self.surface == AgentSurface::StaticPin {
            return Some(ToolResult {
                call_id: call_id.to_string(),
                output: json!({
                    "error": "agent runs require a registered worker; a static endpoint pin declares no agents",
                    "rejected": true,
                    "source": source,
                }),
                is_error: true,
                redactions: Vec::new(),
            });
        }
        if declared.iter().any(|d| d.name == agent) {
            return None;
        }
        Some(ToolResult {
            call_id: call_id.to_string(),
            output: json!({
                "error": format!(
                    "worker {:?} did not declare agent {agent:?}", self.endpoint_id
                ),
                "rejected": true,
                "declared": declared,
                "source": source,
                "hint": "call agent_list for this worker's declared adapters; a run needs \
                         evidence the adapter was probed at registration",
            }),
            is_error: true,
            redactions: Vec::new(),
        })
    }

    async fn run(&self, call: ToolCall) -> Result<ToolResult, ToolError> {
        let mut cmd = parse_agent_command(&call.arguments, false)?;
        // agent_run has no priority: the queue order knob belongs to the
        // async half only (ADR-128 D1).
        cmd.priority = 0;
        let (declared, source) = self.declaration().await?;
        if let Some(refusal) = self.gate(&cmd.agent, &declared, source, &call.id) {
            return Ok(refusal);
        }
        let wait_bound_ms =
            u64::try_from(self.backend.queue_timeout().as_millis()).unwrap_or(u64::MAX);
        if let Some(ms) = cmd.timeout_ms
            && ms > wait_bound_ms
        {
            return Ok(ToolResult {
                call_id: call.id,
                output: json!({
                    "error": format!(
                        "timeout_ms {ms} exceeds the sync agent-run wait bound {wait_bound_ms} ms"
                    ),
                    "timed_out": false,
                    "rejected": true,
                    "wait_bound_ms": wait_bound_ms,
                    "hint": "an agent run that may outlive the wait bound belongs in the async \
                             agent_start tool, which returns a job id immediately and delivers \
                             the answer as a later input; never poll with sleep",
                }),
                is_error: true,
                redactions: Vec::new(),
            });
        }
        let command_id = command_id_for_tool_call(&call.id);
        let tool_call_ref = call.id.clone();
        let (value, is_error) = match self
            .backend
            .tracked_command(
                command_id,
                &self.endpoint_id,
                WorkerCommand::Agent(cmd),
                Some(tool_call_ref),
                WaitPolicy::Caller,
            )
            .await
        {
            Ok(outcome) => match outcome.to_agent() {
                Ok(result) => {
                    let refused = result.refused.as_ref().map(|r| {
                        json!({
                            "code": r.code,
                            "message": r.message,
                        })
                    });
                    let mut value = json!({
                        "text": result.text,
                        "exit_code": result.exit_code,
                        "timed_out": result.timed_out,
                        "stderr_tail": result.stderr_tail,
                        "text_truncated": result.text_truncated,
                        "partial": result.partial,
                        "session_id": result.session_id,
                        "usage": result.usage,
                    });
                    // v7 (ADR-132): a refusal is a settlement, not an adapter
                    // failure. Surface the typed reason and say that a retry
                    // on this worker cannot succeed.
                    if let Some(refused) = refused.clone() {
                        value["refused"] = refused;
                        value["hint"] = json!(
                            "this worker's agents.policy declined the run; a retry on the same \
                             worker is refused identically -- change the request or the worker \
                             configuration, never retry with sleep"
                        );
                    }
                    (
                        value,
                        result.refused.is_some() || result.timed_out || result.exit_code != Some(0),
                    )
                }
                Err(e) => (json!({"error": e.to_string()}), true),
            },
            Err(ExecWaitError::Timeout { row, bound_ms }) => {
                // The call stopped waiting; a run that is still live keeps
                // its external CLI process burning, so ask the worker to
                // stop it (v6, ADR-130). The answer is discarded either
                // way; this only bounds the burn.
                let cancel_requested = row.still_running()
                    && self
                        .backend
                        .cancel_agent_command(&self.endpoint_id, command_id)
                        .await;
                (
                    json!({
                        "error": "agent run timed out",
                        "timed_out": true,
                        "row_state": row.as_str(),
                        "still_running": row.still_running(),
                        "row_abandoned": matches!(
                            row,
                            ExpiredRow::Pending | ExpiredRow::Abandoned
                        ),
                        "wait_bound_ms": bound_ms,
                        "cancel_requested": cancel_requested,
                        "hint": "this call stopped waiting and asked the worker to cancel the run; \
                                 the answer is discarded -- use agent_start for long work and never \
                                 poll with sleep",
                    }),
                    true,
                )
            }
            Err(ExecWaitError::Failure(e)) => (json!({"error": e.to_string()}), true),
        };
        Ok(ToolResult {
            call_id: call.id,
            output: value,
            is_error,
            redactions: Vec::new(),
        })
    }

    async fn start(&self, call: ToolCall) -> Result<ToolResult, ToolError> {
        let Some(jobs) = self.jobs.clone() else {
            return Ok(ToolResult {
                call_id: call.id,
                output: json!({
                    "error": "agent_start is not mounted: this deployment does not enable \
                              superagent.async_tools",
                    "rejected": true,
                    "hint": "use agent_run, or enable superagent.async_tools",
                }),
                is_error: true,
                redactions: Vec::new(),
            });
        };
        let cmd = parse_agent_command(&call.arguments, true)?;
        let (declared, source) = self.declaration().await?;
        if let Some(refusal) = self.gate(&cmd.agent, &declared, source, &call.id) {
            return Ok(refusal);
        }
        jobs.start_command(call, WorkerCommand::Agent(cmd)).await
    }

    async fn status(&self, call: ToolCall) -> Result<ToolResult, ToolError> {
        let job_id = call
            .arguments
            .get("job_id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty())
            .ok_or_else(|| ToolError::InvalidCall("'job_id' must be a non-empty string".into()))?;
        let id = uuid::Uuid::parse_str(job_id)
            .map_err(|_| ToolError::InvalidCall(format!("job_id {job_id:?} is not an id")))?;
        let wait_ms = call
            .arguments
            .get("wait_ms")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0)
            .min(MAX_AGENT_STATUS_WAIT_MS);
        let mut row = self
            .backend
            .store()
            .get_async_job(id)
            .await
            .map_err(|e| ToolError::Execution(format!("async job row: {e}")))?
            .ok_or_else(|| ToolError::Execution(format!("unknown async job {job_id}")))?;
        if !matches!(row.cmd, WorkerCommand::Agent(_)) {
            return Err(ToolError::InvalidCall(format!(
                "async job {job_id} is not an agent run"
            )));
        }
        if wait_ms > 0 && !row.status.is_terminal() {
            let initial_status = row.status;
            let initial_progress = row.progress.clone();
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(wait_ms);
            loop {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                tokio::time::sleep(remaining.min(std::time::Duration::from_millis(250))).await;
                let next = self
                    .backend
                    .store()
                    .get_async_job(id)
                    .await
                    .map_err(|e| ToolError::Execution(format!("async job row: {e}")))?
                    .ok_or_else(|| {
                        ToolError::Execution(format!("async job {job_id} disappeared"))
                    })?;
                let changed = next.status != initial_status || next.progress != initial_progress;
                row = next;
                if changed || row.status.is_terminal() {
                    break;
                }
            }
        }
        let mut output = json!({
            "job_id": job_id,
            "status": row.status.as_str(),
        });
        if let Some(progress) = row.progress {
            output["progress"] = progress;
        }
        if let Some(result) = row.result {
            if let Some(session_id) = result.get("session_id").cloned()
                && !session_id.is_null()
            {
                output["session_id"] = session_id;
            }
            if let Some(usage) = result.get("usage").cloned()
                && !usage.is_null()
            {
                output["usage"] = usage;
            }
        }
        Ok(ToolResult {
            call_id: call.id,
            output,
            is_error: false,
            redactions: Vec::new(),
        })
    }

    async fn list(&self, call: ToolCall) -> Result<ToolResult, ToolError> {
        let (agents, source) = self.declaration().await?;
        Ok(ToolResult {
            call_id: call.id,
            output: json!({
                "endpoint_id": self.endpoint_id,
                "agents": agents,
                "source": source,
            }),
            is_error: false,
            redactions: Vec::new(),
        })
    }
}

impl ToolProvider for RemoteAgentTool {
    fn schemas(&self) -> Vec<ToolSchema> {
        Self::agent_schemas(self.jobs.is_some())
    }

    fn invoke(&self, call: ToolCall) -> BoxFuture<'static, Result<ToolResult, ToolError>> {
        let this = self.clone();
        Box::pin(async move {
            match call.name.as_str() {
                "agent_run" => this.run(call).await,
                "agent_start" => this.start(call).await,
                "agent_status" => this.status(call).await,
                "agent_list" => this.list(call).await,
                other => Err(ToolError::InvalidCall(format!("unknown tool {other:?}"))),
            }
        })
    }
}

/// The argument contract both running tools share. The vocabulary is
/// validated here (the closed set), and the core validator owns the prompt
/// and cwd bounds.
fn parse_agent_command(
    args: &serde_json::Value,
    allow_priority: bool,
) -> Result<AgentCommand, ToolError> {
    let agent = args
        .get("agent")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ToolError::InvalidCall("'agent' must be a non-empty string".into()))?;
    if AgentKind::parse(agent).is_none() {
        return Err(ToolError::InvalidCall(format!(
            "unknown agent {agent:?} (use codex | claude | dsh | hermes | kimi | pi)"
        )));
    }
    let prompt = args
        .get("prompt")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| ToolError::InvalidCall("'prompt' must be a string".into()))?;
    let session_id = match args.get("session_id") {
        None | Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            value
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(|| {
                    ToolError::InvalidCall("'session_id' must be a non-empty string".into())
                })?
                .to_string(),
        ),
    };
    let priority = if allow_priority {
        args.get("priority")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0)
    } else {
        0
    };
    if !(i64::from(AGENT_PRIORITY_MIN)..=i64::from(AGENT_PRIORITY_MAX)).contains(&priority) {
        return Err(ToolError::InvalidCall(format!(
            "priority {priority} is outside {AGENT_PRIORITY_MIN}..={AGENT_PRIORITY_MAX}"
        )));
    }
    let cmd = AgentCommand {
        agent: agent.to_string(),
        prompt: prompt.to_string(),
        cwd: args
            .get("cwd")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        timeout_ms: args.get("timeout_ms").and_then(serde_json::Value::as_u64),
        session_id,
        priority: i32::try_from(priority).unwrap_or(0),
    };
    if let Err(e) = validate_agent_command(&cmd) {
        return Err(ToolError::InvalidCall(e));
    }
    Ok(cmd)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schemas_never_name_an_agent() {
        let schemas = RemoteAgentTool::agent_schemas(true);
        assert_eq!(
            schemas.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            vec!["agent_run", "agent_start", "agent_status", "agent_list"]
        );
        let text = serde_json::to_string(&schemas).expect("schemas serialize");
        for name in ["codex", "claude", "dsh", "hermes", "kimi"] {
            assert!(
                !text.contains(name),
                "a schema must not bake in the adapter name {name}"
            );
        }
        // `pi` is too short for a bare substring check ("api", "pinned" …);
        // look for the JSON string form a baked-in enum value would use.
        assert!(
            !text.contains("\"pi\""),
            "a schema must not bake in the adapter name pi"
        );
    }

    #[test]
    fn async_off_drops_the_async_half() {
        let schemas = RemoteAgentTool::agent_schemas(false);
        assert_eq!(
            schemas.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
            vec!["agent_run", "agent_list"]
        );
    }

    #[test]
    fn parse_rejects_unknown_agents() {
        let err = parse_agent_command(&json!({"agent": "gemini", "prompt": "hi"}), false)
            .expect_err("unknown adapter");
        assert!(err.to_string().contains("unknown agent"));
    }

    #[test]
    fn parse_keeps_the_optional_fields() {
        let cmd = parse_agent_command(
            &json!({
                "agent": "codex",
                "prompt": "hello",
                "cwd": "sub",
                "timeout_ms": 5000,
                "session_id": "s-1",
                "priority": 7
            }),
            true,
        )
        .expect("valid command");
        assert_eq!(cmd.agent, "codex");
        assert_eq!(cmd.cwd.as_deref(), Some("sub"));
        assert_eq!(cmd.timeout_ms, Some(5000));
        assert_eq!(cmd.session_id.as_deref(), Some("s-1"));
        assert_eq!(cmd.priority, 7);

        let sync = parse_agent_command(
            &json!({"agent": "codex", "prompt": "hello", "priority": 7}),
            false,
        )
        .expect("valid sync command");
        assert_eq!(sync.priority, 0, "agent_run cannot smuggle a priority");

        let out_of_band = parse_agent_command(
            &json!({"agent": "codex", "prompt": "hi", "priority": 101}),
            true,
        )
        .expect_err("priority is bounded");
        assert!(out_of_band.to_string().contains("priority"));
    }
}
