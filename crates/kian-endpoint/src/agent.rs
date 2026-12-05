//! Worker-side local agent adapters (KiandProto v4, ADR-125).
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
use std::time::Duration;

use kian_core::agent::{
    AGENT_STDERR_TAIL_MAX, AGENT_TEXT_MAX, AGENT_TIMEOUT_DEFAULT_MS, AgentCommand,
    AgentDeclaration, AgentKind, AgentResult, clamp_timeout_ms, sanitize_version, tail_utf8,
};
use kian_core::seams::ExecError;
use tokio::io::{AsyncRead, AsyncReadExt};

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
    let argv = launch_argv(kind, cmd, answer_file.as_deref(), settings.model(kind));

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
    let head = tokio::spawn(read_head(child.stdout.take(), AGENT_TEXT_MAX));
    let tail = tokio::spawn(read_tail(child.stderr.take(), AGENT_STDERR_TAIL_MAX));

    let waited = tokio::time::timeout(Duration::from_millis(timeout_ms), child.wait()).await;
    let (status, timed_out) = match waited {
        Ok(Ok(status)) => (Some(status), false),
        Ok(Err(error)) => {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.kill().await;
            return Err(ExecError::Io(format!(
                "agent \"{}\": wait failed: {error}",
                kind.as_str()
            )));
        }
        Err(_) => {
            if let Some(pid) = pid {
                kill_group(pid);
            }
            let _ = child.kill().await;
            let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;
            (None, true)
        }
    };

    let head = head.await.unwrap_or_default();
    let tail = tail.await.unwrap_or_default();
    let mut text = String::from_utf8_lossy(&head.bytes).into_owned();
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
    let (text, truncated_at_file) = truncate_text(text);

    let success = status.as_ref().is_some_and(|status| status.success()) && !timed_out;
    let stderr_text = String::from_utf8_lossy(&tail).into_owned();
    let stderr_tail = if success {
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
    })
}

fn truncate_text(text: String) -> (String, bool) {
    if text.len() <= AGENT_TEXT_MAX {
        return (text, false);
    }
    kian_core::agent::truncate_utf8(&text, AGENT_TEXT_MAX)
}

/// The fixed argv template per adapter (ADR-125 D2). The prompt is always
/// one element, never spliced into a shell string.
fn launch_argv(
    kind: AgentKind,
    cmd: &AgentCommand,
    answer_file: Option<&Path>,
    model: Option<&str>,
) -> Vec<String> {
    let mut argv: Vec<String> = Vec::new();
    match kind {
        AgentKind::Claude => {
            argv.push("-p".into());
            argv.push("--dangerously-skip-permissions".into());
            argv.push("--permission-mode".into());
            argv.push("bypassPermissions".into());
            if let Some(model) = model {
                argv.push("--model".into());
                argv.push(model.to_string());
            }
            argv.push(cmd.prompt.clone());
        }
        AgentKind::Codex => {
            argv.push("exec".into());
            argv.push("--dangerously-bypass-approvals-and-sandbox".into());
            argv.push("--skip-git-repo-check".into());
            if let Some(path) = answer_file {
                argv.push("-o".into());
                argv.push(path.to_string_lossy().into_owned());
            }
            if let Some(cwd) = &cmd.cwd {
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
            argv.push("--permission-mode".into());
            argv.push("danger-full-access".into());
            argv.push("--approval-policy".into());
            argv.push("never".into());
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
            argv.push("-p".into());
            argv.push(cmd.prompt.clone());
            argv.push("--output-format".into());
            argv.push("stream-json".into());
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

#[derive(Default)]
struct Head {
    bytes: Vec<u8>,
    truncated: bool,
}

/// Keep the first `cap` bytes of a pipe and keep draining the rest so the
/// child never blocks on a full pipe buffer.
async fn read_head<R: AsyncRead + Unpin>(pipe: Option<R>, cap: usize) -> Head {
    let Some(mut pipe) = pipe else {
        return Head::default();
    };
    let mut head = Head::default();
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
            }
        }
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
                .arg("-9")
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
        ] {
            let argv = launch_argv(kind, &command(kind, None), None, Some("model-x"));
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
        );
        assert_eq!(claude[0], "-p");
        assert!(claude.contains(&"--dangerously-skip-permissions".to_string()));
        assert_eq!(claude.last().unwrap(), "summarize the diff");

        let codex = launch_argv(
            AgentKind::Codex,
            &command(AgentKind::Codex, Some("w")),
            None,
            None,
        );
        assert_eq!(codex[0], "exec");
        assert!(codex.contains(&"--dangerously-bypass-approvals-and-sandbox".to_string()));
        assert!(codex.contains(&"--skip-git-repo-check".to_string()));
        assert!(codex.windows(2).any(|pair| pair == ["-C", "w"]));

        let dsh = launch_argv(AgentKind::Dsh, &command(AgentKind::Dsh, None), None, None);
        assert_eq!(dsh[0], "headless");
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
        );
        assert_eq!(hermes, vec!["--yolo", "-z", "summarize the diff"]);

        let kimi = launch_argv(AgentKind::Kimi, &command(AgentKind::Kimi, None), None, None);
        assert_eq!(
            kimi,
            vec!["-p", "summarize the diff", "--output-format", "stream-json"]
        );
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
