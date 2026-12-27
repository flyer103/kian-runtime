//! Project instructions (AGENTS.md and skills) injected natively at session
//! creation (ADR-137). The serve host has no "working directory" convention of
//! its own, so the project's instructions are *discovered* from the filesystem
//! root the built-in fs tools are confined to (`tools.root`, or
//! `instructions.root`): the root, its ancestors up to the repository boundary
//! (a directory holding a `.git` entry), then one user-level directory.
//!
//! Discovery and rendering are a pure function of the tree and the caps: the
//! same tree yields the same bytes. Every file is attributed by path, bounded
//! by three caps (`max_file_bytes`, `max_skill_bytes`, `max_total_bytes`),
//! redacted through the memory redactor and never cut silently — a cut is
//! marked inline, and every path the budgets or the filesystem withheld is
//! listed in the trailer.
//!
//! The result is admitted as ONE quiet row under the reserved exact-two-key
//! `{content, instructions}` envelope (the `{content, memory}` sibling): the
//! drain consumes it into one `input/admitted` system message whose additive
//! non-context `instructions` marker records what was injected. Admission is
//! fresh-only (the stream carries no `input/admitted` yet), idempotent
//! (`instructions-inject:<session>`) and always degrades to injecting nothing.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use kian_core::events::EventKind;
use kian_core::model::SessionId;
use kian_core::secrets::{Redaction, RedactionKind, SecretRedactor};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

/// Per `AGENTS.md` (the default of `instructions.max_file_bytes`).
pub const DEFAULT_MAX_FILE_BYTES: u64 = 16 * 1024;
/// Per `SKILL.md` (the default of `instructions.max_skill_bytes`).
pub const DEFAULT_MAX_SKILL_BYTES: u64 = 2 * 1024;
/// The sum of all injected content (the default of `instructions.max_total_bytes`).
pub const DEFAULT_MAX_TOTAL_BYTES: u64 = 32 * 1024;
/// The hard ceiling of every configured cap: a cap of `0` would mean
/// "unbounded" and a cap above this would quietly disable the budget, so both
/// refuse to start.
pub const MAX_CAP_BYTES: u64 = 1024 * 1024;
/// The whole-read bound: a file above it is never read and is skipped as
/// `too_large`. Equal to [`MAX_CAP_BYTES`] so a readable file can always fill
/// its cap.
pub const MAX_READ_BYTES: u64 = MAX_CAP_BYTES;
/// The most paths each trailer list names before saying how many more remain.
pub const MARKER_LIST_MAX: usize = 16;

const INSTRUCTION_FILE: &str = "AGENTS.md";
const SKILL_FILE: &str = "SKILL.md";

// ---------------------------------------------------------------------------
// Caps
// ---------------------------------------------------------------------------

/// The three byte caps in force (already validated at config load).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Caps {
    pub max_file_bytes: u64,
    pub max_skill_bytes: u64,
    pub max_total_bytes: u64,
}

impl Default for Caps {
    fn default() -> Self {
        Self {
            max_file_bytes: DEFAULT_MAX_FILE_BYTES,
            max_skill_bytes: DEFAULT_MAX_SKILL_BYTES,
            max_total_bytes: DEFAULT_MAX_TOTAL_BYTES,
        }
    }
}

/// Validates one configured cap whether or not the section is enabled: `0`
/// and anything above [`MAX_CAP_BYTES`] refuse, naming the key.
pub fn validate_cap(key: &str, value: Option<u64>) -> Result<(), String> {
    match value {
        None => Ok(()),
        Some(0) => Err(format!("{key} must be > 0: 0 never means unbounded")),
        Some(v) if v > MAX_CAP_BYTES => Err(format!(
            "{key} must be <= {MAX_CAP_BYTES}, the 1 MiB hard ceiling"
        )),
        Some(_) => Ok(()),
    }
}

// ---------------------------------------------------------------------------
// Plan
// ---------------------------------------------------------------------------

/// The assembled plan: the resolved discovery root (canonical; `None` is an
/// unresolvable root and discovers nothing), the optional user directory, the
/// caps and the assembly's memory redactor.
#[derive(Debug, Clone)]
pub struct InstructionsPlan {
    root: Option<PathBuf>,
    user_dir: Option<PathBuf>,
    caps: Caps,
    redactor: SecretRedactor,
}

impl InstructionsPlan {
    /// Builds a plan over already-resolved paths. `root: None` discovers
    /// nothing; `user_dir: None` disables user-level discovery.
    #[must_use]
    pub fn new(
        root: Option<PathBuf>,
        user_dir: Option<PathBuf>,
        caps: Caps,
        redactor: SecretRedactor,
    ) -> Self {
        Self {
            root,
            user_dir,
            caps,
            redactor,
        }
    }

    /// Resolves the section at assembly. `None` when the section is disabled
    /// (byte-identical to a server without it). `tools_root` is the default
    /// discovery root; an unresolvable root or user directory is logged and
    /// discovers nothing — never a failed assembly.
    #[must_use]
    pub fn assemble(
        section: &crate::config::InstructionsSection,
        tools_root: &str,
        redactor: SecretRedactor,
    ) -> Option<Self> {
        if !section.enabled {
            return None;
        }
        let root_input = section.root.as_deref().unwrap_or(tools_root);
        let root = resolve(root_input);
        if root.is_none() {
            tracing::warn!(
                root = %root_input,
                "instructions root is unresolvable; project instructions discover nothing"
            );
        }
        let user_dir = match section.user_dir.as_deref() {
            Some("") => None,
            Some(dir) => {
                let resolved = resolve(dir);
                if resolved.is_none() {
                    tracing::warn!(
                        user_dir = %dir,
                        "instructions.user_dir is unresolvable; user-level discovery is off"
                    );
                }
                resolved
            }
            None => std::env::var_os("HOME")
                .map(|home| PathBuf::from(home).join(".agents"))
                .and_then(|dir| std::fs::canonicalize(dir).ok()),
        };
        Some(Self {
            root,
            user_dir,
            caps: section.caps(),
            redactor,
        })
    }

    /// The canonical discovery root, when it resolved.
    #[must_use]
    pub fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    /// The caps in force.
    #[must_use]
    pub fn caps(&self) -> Caps {
        self.caps
    }
}

/// Expands a leading `~` to `$HOME`, then canonicalizes. `None` when the
/// path does not resolve.
fn resolve(input: &str) -> Option<PathBuf> {
    let expanded = match (input.strip_prefix('~'), std::env::var_os("HOME")) {
        (Some(rest), Some(home)) if rest.is_empty() || rest.starts_with('/') => {
            PathBuf::from(home).join(rest.strip_prefix('/').unwrap_or(""))
        }
        _ => PathBuf::from(input),
    };
    std::fs::canonicalize(expanded).ok()
}

// ---------------------------------------------------------------------------
// Discovery
// ---------------------------------------------------------------------------

/// What an injected entry is: an instruction file or a skill.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntryKind {
    Agents,
    Skill,
}

/// Why a path was not injected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SkipReason {
    PermissionDenied,
    NotUtf8,
    NotFound,
    TooLarge,
    Empty,
    Io,
    Duplicate,
}

impl SkipReason {
    fn of(error: &std::io::Error) -> Self {
        match error.kind() {
            std::io::ErrorKind::PermissionDenied => Self::PermissionDenied,
            std::io::ErrorKind::NotFound => Self::NotFound,
            _ => Self::Io,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::PermissionDenied => "permission_denied",
            Self::NotUtf8 => "not_utf8",
            Self::NotFound => "not_found",
            Self::TooLarge => "too_large",
            Self::Empty => "empty",
            Self::Io => "io",
            Self::Duplicate => "duplicate",
        }
    }
}

/// One injected file: its path, what it is, its redacted whole text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub path: PathBuf,
    pub kind: EntryKind,
    pub name: Option<String>,
    pub text: String,
    pub redactions: Vec<Redaction>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Skipped {
    pub path: PathBuf,
    pub reason: SkipReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shadowed {
    pub path: PathBuf,
    pub by: PathBuf,
}

/// Everything the walk found, in discovery order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Discovered {
    pub root: PathBuf,
    pub entries: Vec<Entry>,
    pub skipped: Vec<Skipped>,
    pub shadowed: Vec<Shadowed>,
}

/// The discovery directories, in order: the root, each ancestor nearest
/// first, stopping after a directory that holds a `.git` entry (the
/// repository boundary) or at the filesystem root; then the user directory.
#[must_use]
pub fn discovery_dirs(root: &Path, user_dir: Option<&Path>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    let mut next = Some(root);
    while let Some(dir) = next {
        dirs.push(dir.to_path_buf());
        if std::fs::symlink_metadata(dir.join(".git")).is_ok() {
            break;
        }
        next = dir.parent();
    }
    if let Some(user_dir) = user_dir {
        dirs.push(user_dir.to_path_buf());
    }
    dirs
}

/// The bounded, synchronous filesystem walk. `None` when the root is
/// unresolvable (nothing is discovered).
pub fn discover(plan: &InstructionsPlan) -> Option<Discovered> {
    let root = plan.root.as_ref()?;
    let user_dir = plan.user_dir.as_deref();
    let mut collector = Collector {
        redactor: &plan.redactor,
        entries: Vec::new(),
        skipped: Vec::new(),
        shadowed: Vec::new(),
        seen: HashSet::new(),
        skill_names: HashMap::new(),
    };
    for dir in discovery_dirs(root, user_dir) {
        let is_user = Some(dir.as_path()) == user_dir;
        collector.instruction_file(&dir);
        if is_user {
            collector.skills(&dir.join("skills"));
        } else {
            collector.skills(&dir.join(".agents").join("skills"));
            collector.skills(&dir.join(".pi").join("skills"));
        }
    }
    Some(Discovered {
        root: root.clone(),
        entries: collector.entries,
        skipped: collector.skipped,
        shadowed: collector.shadowed,
    })
}

struct Collector<'a> {
    redactor: &'a SecretRedactor,
    entries: Vec<Entry>,
    skipped: Vec<Skipped>,
    shadowed: Vec<Shadowed>,
    seen: HashSet<PathBuf>,
    skill_names: HashMap<String, PathBuf>,
}

impl Collector<'_> {
    fn skip(&mut self, path: &Path, reason: SkipReason) {
        self.skipped.push(Skipped {
            path: path.to_path_buf(),
            reason,
        });
    }

    fn instruction_file(&mut self, dir: &Path) {
        self.file(&dir.join(INSTRUCTION_FILE), EntryKind::Agents, None);
    }

    /// A skills directory: its children in byte order of their names, each a
    /// `<name>/SKILL.md` candidate. An absent directory is no skills; an
    /// unreadable one is a skip.
    fn skills(&mut self, dir: &Path) {
        let children = match std::fs::read_dir(dir) {
            Ok(children) => children,
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(dir, SkipReason::of(&e));
                return;
            }
        };
        let mut names: Vec<OsString> = children
            .filter_map(Result::ok)
            .map(|child| child.file_name())
            .collect();
        names.sort_by(|a, b| a.as_encoded_bytes().cmp(b.as_encoded_bytes()));
        for name in names {
            let Some(name) = name.to_str() else { continue };
            self.file(
                &dir.join(name).join(SKILL_FILE),
                EntryKind::Skill,
                Some(name),
            );
        }
    }

    /// One candidate file. Regular files only (a symlink to a file is
    /// followed); a path that does not exist or is not a regular file is not
    /// an entry at all. The first file reached under a canonical path is
    /// injected once (a repeat is `duplicate`); the first skill reached under
    /// a name wins and a later one is `shadowed`.
    fn file(&mut self, candidate: &Path, kind: EntryKind, name: Option<&str>) {
        match std::fs::metadata(candidate) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return,
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(candidate, SkipReason::of(&e));
                return;
            }
        }
        let canonical = match std::fs::canonicalize(candidate) {
            Ok(canonical) => canonical,
            Err(e) => {
                self.skip(candidate, SkipReason::of(&e));
                return;
            }
        };
        if !self.seen.insert(canonical.clone()) {
            self.skip(candidate, SkipReason::Duplicate);
            return;
        }
        if let Some(name) = name
            && let Some(winner) = self.skill_names.get(name)
        {
            self.shadowed.push(Shadowed {
                path: candidate.to_path_buf(),
                by: winner.clone(),
            });
            return;
        }
        if let Some(name) = name {
            self.skill_names.insert(name.to_string(), canonical);
        }
        match read_whole(candidate) {
            Ok(raw) => {
                let (text, redactions) = self.redactor.redact_with_report(&raw);
                self.entries.push(Entry {
                    path: candidate.to_path_buf(),
                    kind,
                    name: name.map(str::to_string),
                    text,
                    redactions,
                });
            }
            Err(reason) => self.skip(candidate, reason),
        }
    }
}

fn is_absent(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Reads a file whole, never more than [`MAX_READ_BYTES`] bytes.
fn read_whole(path: &Path) -> Result<String, SkipReason> {
    let file = std::fs::File::open(path).map_err(|e| SkipReason::of(&e))?;
    let mut bytes = Vec::new();
    file.take(MAX_READ_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| SkipReason::of(&e))?;
    if bytes.len() as u64 > MAX_READ_BYTES {
        return Err(SkipReason::TooLarge);
    }
    let text = String::from_utf8(bytes).map_err(|_| SkipReason::NotUtf8)?;
    if text.is_empty() {
        return Err(SkipReason::Empty);
    }
    Ok(text)
}

// ---------------------------------------------------------------------------
// Render
// ---------------------------------------------------------------------------

/// The frozen render of one discovery: the injected text, the provenance
/// marker and the content byte count.
#[derive(Debug, Clone, PartialEq)]
pub struct Rendered {
    pub text: String,
    pub marker: Value,
    pub bytes: u64,
    pub truncated: bool,
}

/// Cuts `text` to at most `budget` bytes on a UTF-8 character boundary.
fn cut_to(text: &str, budget: u64) -> &str {
    let mut end = (budget.min(text.len() as u64)) as usize;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

fn attr(path: &Path) -> String {
    serde_json::to_string(&path.to_string_lossy()).expect("a lossy string serializes")
}

fn cap_name(kind: EntryKind) -> &'static str {
    match kind {
        EntryKind::Agents => "max_file_bytes",
        EntryKind::Skill => "max_skill_bytes",
    }
}

fn merge_redactions(
    total: &mut BTreeMap<(String, String), (RedactionKind, u64)>,
    report: &[Redaction],
) {
    for redaction in report {
        let kind = serde_json::to_value(redaction.kind)
            .ok()
            .and_then(|kind| kind.as_str().map(str::to_string))
            .unwrap_or_default();
        total
            .entry((kind, redaction.name.clone()))
            .or_insert((redaction.kind, 0))
            .1 += redaction.count;
    }
}

/// Appends a bounded trailer list: at most [`MARKER_LIST_MAX`] named paths,
/// then how many more remain.
fn list(out: &mut String, label: &str, lines: &[String]) {
    for line in lines.iter().take(MARKER_LIST_MAX) {
        out.push_str(label);
        out.push_str(": ");
        out.push_str(line);
        out.push('\n');
    }
    if lines.len() > MARKER_LIST_MAX {
        out.push_str(&format!(
            "{label}: ... {} more not listed\n",
            lines.len() - MARKER_LIST_MAX
        ));
    }
}

/// The pure render: a header naming the discovery root, one block per entry
/// in discovery order, then the trailer. `None` when nothing was discovered
/// (no entry) — nothing is admitted.
pub fn render(discovered: &Discovered, caps: Caps) -> Option<Rendered> {
    if discovered.entries.is_empty() {
        return None;
    }
    let mut out = String::new();
    out.push_str(&format!(
        "[kian-instructions: root={}]\n",
        attr(&discovered.root)
    ));
    out.push_str(
        "Project instructions and skills discovered from the filesystem at session creation, \
         one attributed block per file. A block may be cut at its cap (marked inline at the \
         cut); paths omitted, skipped or shadowed are listed in the trailer.\n\n",
    );

    let mut remaining = caps.max_total_bytes;
    let mut bytes: u64 = 0;
    let mut truncated = false;
    let mut overflow = false;
    let mut injected: Vec<Value> = Vec::new();
    let mut omitted: Vec<String> = Vec::new();
    let mut redactions: BTreeMap<(String, String), (RedactionKind, u64)> = BTreeMap::new();

    for entry in &discovered.entries {
        let cap = match entry.kind {
            EntryKind::Agents => caps.max_file_bytes,
            EntryKind::Skill => caps.max_skill_bytes,
        };
        let mut content = entry.text.as_str();
        let mut cuts: Vec<(&str, u64, u64)> = Vec::new();
        if content.len() as u64 > cap {
            let cut = cut_to(content, cap);
            cuts.push((
                cap_name(entry.kind),
                cut.len() as u64,
                (content.len() - cut.len()) as u64,
            ));
            content = cut;
        }
        if overflow || remaining == 0 {
            overflow = true;
        } else if content.len() as u64 > remaining {
            let cut = cut_to(content, remaining);
            cuts.push((
                "max_total_bytes",
                cut.len() as u64,
                (content.len() - cut.len()) as u64,
            ));
            content = cut;
            overflow = content.is_empty();
        }
        if overflow {
            truncated = true;
            omitted.push(entry.path.to_string_lossy().into_owned());
            continue;
        }
        remaining -= content.len() as u64;
        bytes += content.len() as u64;
        merge_redactions(&mut redactions, &entry.redactions);

        let closing = match entry.name.as_deref() {
            Some(name) => {
                out.push_str(&format!(
                    "<skill name={} path={}>\n{content}\n",
                    serde_json::to_string(name).expect("a string serializes"),
                    attr(&entry.path)
                ));
                "</skill>"
            }
            None => {
                out.push_str(&format!(
                    "<instructions path={}>\n{content}\n",
                    attr(&entry.path)
                ));
                "</instructions>"
            }
        };
        for (cap, kept, more) in &cuts {
            truncated = true;
            out.push_str(&format!(
                "[kian-instructions: cut path={} cap={cap} kept={kept} more={more}]\n",
                attr(&entry.path)
            ));
        }
        out.push_str(closing);
        out.push_str("\n\n");

        let mut marker_entry = json!({"path": entry.path.to_string_lossy(), "kind": entry.kind});
        if let Some(name) = &entry.name {
            marker_entry["name"] = json!(name);
        }
        injected.push(marker_entry);
    }

    out.push_str(&format!(
        "[kian-instructions: end entries={} bytes={bytes} truncated={truncated}]\n",
        injected.len()
    ));
    if !omitted.is_empty() {
        list(&mut out, "omitted (max_total_bytes budget spent)", &omitted);
    }
    let skipped: Vec<String> = discovered
        .skipped
        .iter()
        .map(|s| format!("{} ({})", s.path.to_string_lossy(), s.reason.as_str()))
        .collect();
    if !skipped.is_empty() {
        list(&mut out, "skipped", &skipped);
    }
    let shadowed: Vec<String> = discovered
        .shadowed
        .iter()
        .map(|s| {
            format!(
                "{} (by {})",
                s.path.to_string_lossy(),
                s.by.to_string_lossy()
            )
        })
        .collect();
    if !shadowed.is_empty() {
        list(&mut out, "shadowed", &shadowed);
    }

    let digest = Sha256::digest(out.as_bytes());
    let mut marker = json!({
        "root": discovered.root.to_string_lossy(),
        "entries": injected,
        "bytes": bytes,
        "truncated": truncated,
        "digest": format!("sha256:{digest:x}"),
        "redactions": redactions
            .iter()
            .map(|((_, name), (kind, count))| Redaction { kind: *kind, name: name.clone(), count: *count })
            .collect::<Vec<_>>(),
    });
    if !omitted.is_empty() {
        marker["omitted"] = json!(omitted);
    }
    if !discovered.skipped.is_empty() {
        marker["skipped"] = discovered
            .skipped
            .iter()
            .map(|s| json!({"path": s.path.to_string_lossy(), "reason": s.reason}))
            .collect::<Vec<_>>()
            .into();
    }
    if !discovered.shadowed.is_empty() {
        marker["shadowed"] = discovered
            .shadowed
            .iter()
            .map(|s| json!({"path": s.path.to_string_lossy(), "by": s.by.to_string_lossy()}))
            .collect::<Vec<_>>()
            .into();
    }
    Some(Rendered {
        text: out,
        marker,
        bytes,
        truncated,
    })
}

// ---------------------------------------------------------------------------
// Injection
// ---------------------------------------------------------------------------

/// The idempotency key of one session's instructions injection: one
/// injection per session, ever. A repeat admit under the same key dedupes
/// onto the existing inbox row.
#[must_use]
pub fn instructions_inject_key(session: &SessionId) -> String {
    format!("instructions-inject:{}", session.0)
}

/// The creation-time injection, shared by the control plane's
/// `create_session` and the session bootstrap. `plan: None` is the section
/// off — nothing happens. Fresh sessions only (the stream carries no
/// `input/admitted` yet); `excluded` is the configured memory session, which
/// never receives instructions. Every failure injects nothing, is logged
/// with its reason, and creation proceeds. The filesystem walk and the render
/// run on the blocking pool, never on a runtime worker.
pub async fn inject_instructions(
    plan: Option<&InstructionsPlan>,
    store: &kian_store::EventStore,
    engine: &Arc<kian_orchestrator::Engine<crate::superagent::SharedLoopDriver>>,
    session: SessionId,
    excluded: Option<SessionId>,
) {
    let Some(plan) = plan else {
        return;
    };
    let skip = |reason: String| {
        tracing::warn!(
            session = %session.0,
            %reason,
            "instructions injection skipped (inject nothing, creation proceeds)"
        );
    };
    if excluded == Some(session) {
        skip(
            "excluded: the configured memory session is a note stream, not a working session"
                .into(),
        );
        return;
    }
    match store.scan_kind(session, EventKind::InputAdmitted).await {
        Ok(admitted) if admitted.is_empty() => {}
        Ok(_) => return,
        Err(error) => {
            skip(format!("freshness check failed: {error}"));
            return;
        }
    }

    let plan = Arc::new(plan.clone());
    let walked = plan.clone();
    let rendered = match tokio::task::spawn_blocking(move || {
        discover(&walked).and_then(|found| render(&found, walked.caps()))
    })
    .await
    {
        Ok(Some(rendered)) => rendered,
        Ok(None) => return,
        Err(error) => {
            skip(format!("discovery task failed: {error}"));
            return;
        }
    };

    let payload = json!({"content": rendered.text, "instructions": rendered.marker});
    let key = instructions_inject_key(&session);
    match engine.admit_quiet(session, payload, Some(key)).await {
        Ok(outcome) => tracing::info!(
            session = %session.0,
            root = %rendered.marker["root"].as_str().unwrap_or(""),
            entries = rendered.marker["entries"].as_array().map_or(0, Vec::len),
            bytes = rendered.bytes,
            truncated = rendered.truncated,
            deduplicated = outcome.deduplicated,
            "project instructions injected at session creation"
        ),
        Err(error) => skip(format!("quiet admit failed: {error}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kian_core::secrets::SecretRedactor;

    fn tree(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("kian-instructions-{tag}-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("mkdir tree");
        dir
    }

    fn write(path: &Path, bytes: &[u8]) {
        std::fs::create_dir_all(path.parent().expect("parent")).expect("mkdir");
        std::fs::write(path, bytes).expect("write");
    }

    fn canon(path: &Path) -> PathBuf {
        std::fs::canonicalize(path).expect("canonical")
    }

    fn plan(root: Option<&Path>, user_dir: Option<&Path>, caps: Caps) -> InstructionsPlan {
        InstructionsPlan::new(
            root.map(canon),
            user_dir.map(canon),
            caps,
            SecretRedactor::patterns_only(),
        )
    }

    fn labels(found: &Discovered) -> Vec<String> {
        found
            .entries
            .iter()
            .map(|e| {
                format!(
                    "{}:{}",
                    e.name.as_deref().unwrap_or("AGENTS.md"),
                    e.text.trim()
                )
            })
            .collect()
    }

    fn skills(root: &Path, dir: &str, name: &str, text: &str) -> PathBuf {
        let path = root.join(dir).join("skills").join(name).join(SKILL_FILE);
        write(&path, text.as_bytes());
        path
    }

    /// Given a root inside a repository (a `.git` directory at its
    /// ancestor) and a sibling outside it, the walk reads the root, then the
    /// ancestors nearest first, and stops after the `.git` directory: the
    /// sibling outside the repository is never reached.
    #[test]
    fn discovery_walks_root_then_ancestors_and_stops_after_git() {
        let base = tree("walk");
        std::fs::create_dir_all(base.join("repo/.git")).unwrap();
        std::fs::create_dir_all(base.join("repo/app")).unwrap();
        write(&base.join("repo/app/AGENTS.md"), b"app");
        write(&base.join("repo/AGENTS.md"), b"repo");
        write(&base.join("outside/AGENTS.md"), b"outside");
        let root = canon(&base.join("repo/app"));
        let dirs = discovery_dirs(&root, None);
        assert_eq!(dirs, vec![root.clone(), canon(&base.join("repo"))]);
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:app", "AGENTS.md:repo"]);
        assert!(found.skipped.is_empty() && found.shadowed.is_empty());
    }

    /// A root that itself holds `.git` is the repository boundary: the walk
    /// never goes above it.
    #[test]
    fn root_holding_git_stops_the_walk_at_the_root() {
        let base = tree("git-root");
        std::fs::create_dir_all(base.join(".git")).unwrap();
        write(&base.join("AGENTS.md"), b"root");
        write(
            &base
                .with_file_name(format!(
                    "{}-parent",
                    base.file_name().unwrap().to_str().unwrap()
                ))
                .join("AGENTS.md"),
            b"parent",
        );
        let root = canon(&base);
        assert_eq!(discovery_dirs(&root, None), vec![root.clone()]);
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:root"]);
    }

    /// A `.git` *file* (a worktree) is a boundary too.
    #[test]
    fn git_file_is_a_boundary() {
        let base = tree("git-file");
        write(&base.join("repo/.git"), b"gitdir: /elsewhere");
        std::fs::create_dir_all(base.join("repo/app")).unwrap();
        let root = canon(&base.join("repo/app"));
        assert_eq!(
            discovery_dirs(&root, None),
            vec![root.clone(), canon(&base.join("repo"))]
        );
    }

    /// With no repository enclosing the root the walk reaches the filesystem
    /// root, nearest ancestor first.
    #[test]
    fn walk_without_git_reaches_the_filesystem_root() {
        let base = tree("no-git");
        std::fs::create_dir_all(base.join("a/b")).unwrap();
        let root = canon(&base.join("a/b"));
        let dirs = discovery_dirs(&root, None);
        assert_eq!(dirs[0], root);
        assert_eq!(dirs[1], canon(&base.join("a")));
        assert_eq!(dirs.last().unwrap(), Path::new("/"));
        assert_eq!(dirs.len(), root.ancestors().count());
    }

    /// Priority: the root's `.agents/skills` shadows its `.pi/skills`, every
    /// ancestor's and the user directory's skill of the same name; the first
    /// skill discovered under a name wins and each later one is recorded as
    /// shadowed by its winner. Distinct names are all injected, and the
    /// user directory's own layout (`u/skills`) is read.
    #[test]
    fn skill_priority_first_discovered_wins_and_later_is_shadowed() {
        let base = tree("priority");
        std::fs::create_dir_all(base.join("repo/.git")).unwrap();
        let repo = base.join("repo");
        let app = repo.join("app");
        let home = base.join("home/.agents");
        std::fs::create_dir_all(&app).unwrap();
        write(&app.join("AGENTS.md"), b"app");
        skills(&app, ".agents", "shared", "app-agents");
        skills(&app, ".pi", "shared", "app-pi");
        skills(&app, ".pi", "app-only", "pi");
        skills(&repo, ".agents", "shared", "repo");
        skills(&repo, ".pi", "repo-pi", "repo-pi");
        write(&home.join("AGENTS.md"), b"home");
        skills(&home, "", "shared", "home");
        skills(&home, "", "home-only", "home-only");

        let found = discover(&plan(Some(&app), Some(&home), Caps::default())).unwrap();
        assert_eq!(
            labels(&found),
            [
                "AGENTS.md:app",
                "shared:app-agents",
                "app-only:pi",
                "repo-pi:repo-pi",
                "AGENTS.md:home",
                "home-only:home-only",
            ]
        );
        let shadowed: Vec<(PathBuf, PathBuf)> = found
            .shadowed
            .iter()
            .map(|s| (s.path.clone(), s.by.clone()))
            .collect();
        let app_winner = canon(&app.join(".agents/skills/shared/SKILL.md"));
        assert_eq!(
            shadowed,
            [
                (app.join(".pi/skills/shared/SKILL.md"), app_winner.clone()),
                (
                    repo.join(".agents/skills/shared/SKILL.md"),
                    app_winner.clone()
                ),
                (home.join("skills/shared/SKILL.md"), app_winner),
            ]
        );
        assert!(found.skipped.is_empty());
    }

    /// A skills directory's children are visited in byte order of their
    /// names, whatever the filesystem's readdir order.
    #[test]
    fn skills_children_are_visited_in_byte_order() {
        let root = tree("order");
        for name in ["zeta", "alpha", "Mid", "beta"] {
            skills(&root, ".agents", name, name);
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            labels(&found),
            ["Mid:Mid", "alpha:alpha", "beta:beta", "zeta:zeta"]
        );
    }

    /// Nothing on disk: discovery finds no entry and the render is `None`
    /// (nothing is admitted). An unresolvable root discovers nothing at all.
    #[test]
    fn missing_files_discover_nothing_and_render_is_none() {
        let root = tree("empty");
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert!(found.entries.is_empty());
        assert!(render(&found, Caps::default()).is_none());

        assert!(
            discover(&InstructionsPlan::new(
                None,
                None,
                Caps::default(),
                SecretRedactor::patterns_only()
            ))
            .is_none()
        );
        assert!(
            InstructionsPlan::new(None, None, Caps::default(), SecretRedactor::patterns_only())
                .root()
                .is_none()
        );
    }

    /// `CLAUDE.md`, `AGENTS.override.md` and `.claude/skills` are never read,
    /// and `SKILL.md` is not searched recursively.
    #[test]
    fn unsupported_names_are_not_read() {
        let root = tree("unsupported");
        write(&root.join("CLAUDE.md"), b"claude");
        write(&root.join("AGENTS.override.md"), b"override");
        write(&root.join(".claude/skills/x/SKILL.md"), b"claude-skill");
        write(&root.join(".agents/skills/x/README.md"), b"readme");
        write(&root.join("docs/deep/SKILL.md"), b"deep");
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert!(found.entries.is_empty(), "{:?}", labels(&found));
        assert!(
            found.skipped.is_empty(),
            "a skill directory without SKILL.md is no entry, not a skip"
        );
    }

    /// The disable switch: `enabled: false` assembles to no plan (nothing is
    /// ever admitted). Enabled, an explicit root resolves canonically, an
    /// unresolvable root discovers nothing, `""` disables user-level
    /// discovery and an explicit user directory resolves.
    #[test]
    fn assemble_honours_the_disable_switch_and_resolves_paths() {
        let base = tree("assemble");
        let root = base.join("root");
        std::fs::create_dir_all(&root).unwrap();
        let home = base.join("home");
        std::fs::create_dir_all(&home).unwrap();

        let off = crate::config::InstructionsSection {
            enabled: false,
            root: Some(root.to_string_lossy().into_owned()),
            ..Default::default()
        };
        assert!(
            InstructionsPlan::assemble(&off, "/nowhere", SecretRedactor::patterns_only()).is_none()
        );

        let on = crate::config::InstructionsSection {
            root: Some(root.to_string_lossy().into_owned()),
            user_dir: Some(String::new()),
            ..Default::default()
        };
        let plan =
            InstructionsPlan::assemble(&on, "/nowhere", SecretRedactor::patterns_only()).unwrap();
        assert_eq!(plan.root(), Some(canon(&root).as_path()));
        assert!(plan.user_dir.is_none());

        let unresolvable = crate::config::InstructionsSection {
            root: Some(base.join("gone").to_string_lossy().into_owned()),
            user_dir: Some(home.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let plan =
            InstructionsPlan::assemble(&unresolvable, "/nowhere", SecretRedactor::patterns_only())
                .unwrap();
        assert!(plan.root().is_none());
        assert_eq!(plan.user_dir, Some(canon(&home)));

        let defaults = crate::config::InstructionsSection::default();
        assert!(defaults.enabled);
        let plan = InstructionsPlan::assemble(
            &defaults,
            root.to_str().unwrap(),
            SecretRedactor::patterns_only(),
        )
        .unwrap();
        assert_eq!(plan.root(), Some(canon(&root).as_path()));
        assert_eq!(plan.caps(), Caps::default());
    }

    /// Per-file cap: a file over its cap is cut on a character boundary with
    /// an inline marker at the cut naming the file, the cap, the bytes kept
    /// and the bytes left. The marker's `truncated` is set and `bytes`
    /// counts content only.
    #[test]
    fn per_file_cap_cuts_inline_on_a_char_boundary() {
        let root = tree("file-cap");
        write(&root.join("AGENTS.md"), vec![b'x'; 100].as_slice());
        skills(&root, ".agents", "s", "éééééé");
        let caps = Caps {
            max_file_bytes: 40,
            max_skill_bytes: 7,
            max_total_bytes: 1000,
        };
        let found = discover(&plan(Some(&root), None, caps)).unwrap();
        let rendered = render(&found, caps).unwrap();
        let file_marker = format!(
            "[kian-instructions: cut path=\"{}\" cap=max_file_bytes kept=40 more=60]\n",
            canon(&root.join("AGENTS.md")).display()
        );
        let skill_marker = format!(
            "[kian-instructions: cut path=\"{}\" cap=max_skill_bytes kept=6 more=6]\n",
            canon(&root.join(".agents/skills/s/SKILL.md")).display()
        );
        assert!(rendered.text.contains(&file_marker), "{}", rendered.text);
        assert!(rendered.text.contains(&skill_marker), "{}", rendered.text);
        assert!(
            rendered
                .text
                .contains(&format!("{}\n{file_marker}</instructions>", "x".repeat(40)))
        );
        assert!(rendered.text.contains("ééé\n"));
        assert!(rendered.truncated);
        assert_eq!(rendered.bytes, 46);
        assert_eq!(rendered.marker["truncated"], json!(true));
        assert_eq!(rendered.marker["bytes"], json!(46));
        assert_eq!(rendered.marker["entries"][0]["kind"], json!("agents"));
        assert_eq!(rendered.marker["entries"][1]["kind"], json!("skill"));
        assert_eq!(rendered.marker["entries"][1]["name"], json!("s"));
        assert!(rendered.marker.get("omitted").is_none());
        assert!(rendered.marker.get("skipped").is_none());
        assert!(rendered.marker.get("shadowed").is_none());
    }

    /// Total cap: the entry at the boundary is cut to the remaining budget,
    /// every later entry is omitted by path in the trailer and the marker,
    /// and an entry reached with nothing left is omitted whole.
    #[test]
    fn total_cap_cuts_the_boundary_entry_and_omits_the_rest() {
        let root = tree("total-cap");
        for (name, text) in [
            ("a", "aaaaaaaaaa"),
            ("b", "bbbbbbbbbb"),
            ("c", "cccccccccc"),
            ("d", "dddddddddd"),
        ] {
            skills(&root, ".agents", name, text);
        }
        let caps = Caps {
            max_file_bytes: 100,
            max_skill_bytes: 100,
            max_total_bytes: 25,
        };
        let found = discover(&plan(Some(&root), None, caps)).unwrap();
        let rendered = render(&found, caps).unwrap();
        let c_path = canon(&root.join(".agents/skills/c/SKILL.md"));
        let d_path = canon(&root.join(".agents/skills/d/SKILL.md"));
        assert!(
            rendered.text.contains("[kian-instructions: cut path=\""),
            "{}",
            rendered.text
        );
        assert!(
            rendered.text.contains(&format!(
                "ccccc\n[kian-instructions: cut path=\"{}\" cap=max_total_bytes kept=5 more=5]\n</skill>",
                c_path.display()
            )),
            "{}",
            rendered.text
        );
        assert!(
            !rendered.text.contains("dddddddddd"),
            "an omitted entry injects no content"
        );
        assert!(
            rendered.text.contains(&format!(
                "omitted (max_total_bytes budget spent): {}\n",
                d_path.display()
            )),
            "{}",
            rendered.text
        );
        assert!(
            rendered
                .text
                .contains("[kian-instructions: end entries=3 bytes=25 truncated=true]\n")
        );
        assert_eq!(rendered.bytes, 25);
        assert_eq!(
            rendered.marker["omitted"],
            json!([d_path.to_string_lossy()])
        );
        assert_eq!(rendered.marker["entries"].as_array().unwrap().len(), 3);
    }

    /// The trailer lists at most `MARKER_LIST_MAX` paths and then says how
    /// many more; the marker's list stays complete.
    #[test]
    fn trailer_lists_are_bounded() {
        let root = tree("bounded");
        for i in 0..(MARKER_LIST_MAX + 5) {
            skills(&root, ".agents", &format!("s{i:02}"), "0123456789");
        }
        let caps = Caps {
            max_file_bytes: 100,
            max_skill_bytes: 100,
            max_total_bytes: 25,
        };
        let found = discover(&plan(Some(&root), None, caps)).unwrap();
        let rendered = render(&found, caps).unwrap();
        let named = rendered
            .text
            .lines()
            .filter(|line| {
                line.starts_with("omitted (max_total_bytes budget spent): ")
                    && !line.contains("more not listed")
            })
            .count();
        assert_eq!(named, MARKER_LIST_MAX);
        assert!(
            rendered
                .text
                .contains("omitted (max_total_bytes budget spent): ... 2 more not listed\n")
        );
        assert_eq!(
            rendered.marker["omitted"].as_array().unwrap().len(),
            MARKER_LIST_MAX + 2
        );
    }

    /// Every file passes the memory redactor; the report rides the marker
    /// as value-free `{kind,name,count}` entries and the secret never
    /// reaches the text.
    #[test]
    fn redaction_runs_over_every_file_and_the_report_is_value_free() {
        let root = tree("redact");
        let token = format!("ghp_{}", "a".repeat(30));
        write(
            &root.join("AGENTS.md"),
            format!("use {token} please").as_bytes(),
        );
        skills(
            &root,
            ".agents",
            "s",
            &format!("token {token} and {}", token),
        );
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(!rendered.text.contains(&token));
        assert!(rendered.text.contains("use [REDACTED:token] please"));
        let redactions = rendered.marker["redactions"].as_array().unwrap();
        assert_eq!(
            redactions.len(),
            1,
            "one (kind, name) entry aggregated across files"
        );
        assert_eq!(redactions[0]["kind"], json!("token_pattern"));
        assert_eq!(redactions[0]["name"], json!("ghp_"));
        assert_eq!(redactions[0]["count"], json!(3));
        assert!(!rendered.marker.to_string().contains(&token));
    }

    /// A file reachable twice (a user directory that is also an ancestor)
    /// is injected once; the repeat is a `duplicate` skip in the trailer.
    #[test]
    fn a_file_reached_twice_is_injected_once_as_a_duplicate() {
        let base = tree("dup");
        let repo = base.join("repo");
        let app = repo.join("app");
        std::fs::create_dir_all(&app).unwrap();
        write(&app.join("AGENTS.md"), b"app");
        write(&repo.join("AGENTS.md"), b"repo");
        let found = discover(&plan(Some(&app), Some(&repo), Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:app", "AGENTS.md:repo"]);
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: repo.join("AGENTS.md"),
                reason: SkipReason::Duplicate,
            }]
        );
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(rendered.text.contains(&format!(
            "skipped: {} (duplicate)\n",
            repo.join("AGENTS.md").display()
        )));
    }

    /// A symlink to a file is followed (and attributed by the link's path);
    /// a directory named `AGENTS.md` is not an entry.
    #[test]
    fn symlinks_to_files_are_followed_and_directories_are_not_entries() {
        let root = tree("symlink");
        write(&root.join("real/TEXT.md"), b"real");
        std::fs::create_dir_all(root.join(".agents/skills/s")).unwrap();
        std::os::unix::fs::symlink(
            root.join("real/TEXT.md"),
            root.join(".agents/skills/s/SKILL.md"),
        )
        .unwrap();
        std::fs::create_dir_all(root.join("AGENTS.md")).unwrap();
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["s:real"]);
        assert_eq!(
            found.entries[0].path,
            canon(&root).join(".agents/skills/s/SKILL.md")
        );
    }

    /// Unreadable and empty files are skipped with a reason, in discovery
    /// order; a file over `MAX_READ_BYTES` is never read (`too_large`).
    #[test]
    fn unreadable_and_empty_files_are_skipped_with_a_reason() {
        let root = tree("skips");
        write(
            &root.join(".agents/skills/a-not-utf8/SKILL.md"),
            &[0xff, 0xfe, 0xfd],
        );
        write(&root.join(".agents/skills/b-empty/SKILL.md"), b"");
        write(
            &root.join(".agents/skills/c-large/SKILL.md"),
            vec![b'l'; (MAX_READ_BYTES + 1) as usize].as_slice(),
        );
        write(&root.join(".agents/skills/d-fine/SKILL.md"), b"fine");
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["d-fine:fine"]);
        let reasons: Vec<SkipReason> = found.skipped.iter().map(|s| s.reason).collect();
        assert_eq!(
            reasons,
            [SkipReason::NotUtf8, SkipReason::Empty, SkipReason::TooLarge]
        );
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(
            rendered.text.contains("skipped: ")
                && rendered.text.contains("(not_utf8)")
                && rendered.text.contains("(empty)")
                && rendered.text.contains("(too_large)")
        );
        assert_eq!(rendered.marker["skipped"][0]["reason"], json!("not_utf8"));
    }

    /// A file the process may not read is `permission_denied` (checked only
    /// when the test does not run as root, whom the kernel never refuses).
    #[test]
    fn an_unreadable_file_is_permission_denied() {
        let root = tree("perm");
        write(&root.join("AGENTS.md"), b"secret");
        let path = root.join("AGENTS.md");
        std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o000))
            .unwrap();
        let readable = std::fs::read(&path).is_ok();
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        if readable {
            assert_eq!(labels(&found), ["AGENTS.md:secret"], "running privileged");
            return;
        }
        assert!(found.entries.is_empty());
        assert_eq!(found.skipped[0].reason, SkipReason::PermissionDenied);
    }

    /// The marker carries `digest = sha256:<hex>` of the exact injected
    /// text and the three lists only when non-empty; the same tree renders
    /// the same bytes.
    #[test]
    fn marker_digest_covers_the_render_and_rendering_is_deterministic() {
        let root = tree("digest");
        write(&root.join("AGENTS.md"), b"deterministic");
        let plan = plan(Some(&root), None, Caps::default());
        let first = render(&discover(&plan).unwrap(), Caps::default()).unwrap();
        let second = render(&discover(&plan).unwrap(), Caps::default()).unwrap();
        assert_eq!(first.text, second.text);
        assert_eq!(first.marker, second.marker);
        let digest = Sha256::digest(first.text.as_bytes());
        assert_eq!(first.marker["digest"], json!(format!("sha256:{digest:x}")));
        assert_eq!(first.marker["root"], json!(canon(&root).to_string_lossy()));
        assert_eq!(
            first.marker["entries"],
            json!([{"path": canon(&root).join("AGENTS.md").to_string_lossy(), "kind": "agents"}])
        );
        assert_eq!(first.marker["redactions"], json!([]));
        assert!(first.text.starts_with(&format!(
            "[kian-instructions: root=\"{}\"]\n",
            canon(&root).display()
        )));
        assert!(
            first.text.contains("<instructions path=\"")
                && first.text.contains("\ndeterministic\n</instructions>")
        );
        assert!(!first.truncated);
    }

    /// A cap is validated whenever it is present: `0` and anything above
    /// the 1 MiB hard ceiling refuse naming the key.
    #[test]
    fn validate_cap_refuses_zero_and_the_ceiling() {
        assert!(validate_cap("instructions.max_file_bytes", None).is_ok());
        assert!(validate_cap("instructions.max_file_bytes", Some(1)).is_ok());
        assert!(validate_cap("instructions.max_file_bytes", Some(MAX_CAP_BYTES)).is_ok());
        let zero = validate_cap("instructions.max_file_bytes", Some(0)).unwrap_err();
        assert!(
            zero.contains("instructions.max_file_bytes") && zero.contains("unbounded"),
            "{zero}"
        );
        let big =
            validate_cap("instructions.max_total_bytes", Some(MAX_CAP_BYTES + 1)).unwrap_err();
        assert!(
            big.contains("instructions.max_total_bytes") && big.contains("1048576"),
            "{big}"
        );
    }

    struct IdleDriver;

    impl kian_core::seams::LoopDriver for IdleDriver {
        type Ctx = kian_orchestrator::DrainCtx;

        fn drive(
            &self,
            _ctx: kian_orchestrator::DrainCtx,
        ) -> futures::stream::BoxStream<'static, kian_core::seams::LoopOutcome> {
            Box::pin(futures::stream::empty())
        }
    }

    /// A claimed drain context over a freshly created session, so the test
    /// can consume inbox rows the way the drain does.
    async fn claimed_ctx(
        store: &kian_store::EventStore,
        sid: SessionId,
    ) -> kian_orchestrator::DrainCtx {
        store
            .append(
                sid,
                kian_core::events::Event {
                    seq: 1,
                    session: sid,
                    epoch: kian_core::model::Epoch::GENESIS,
                    ts: 1,
                    kind: EventKind::SessionCreated,
                    bytes: json!({}),
                    version: kian_core::events::SCHEMA_VERSION,
                },
                kian_store::AppendGuard {
                    epoch: kian_core::model::Epoch::GENESIS,
                    expected_seq: 1,
                },
            )
            .await
            .expect("created");
        let ctx = kian_orchestrator::DrainCtx::new(
            store.clone(),
            sid,
            kian_core::model::Epoch(1),
            Arc::new(kian_orchestrator::SystemClock),
            Arc::new(kian_orchestrator::Metrics::default()),
        )
        .await
        .expect("ctx");
        ctx.append(EventKind::DrainClaimed, json!({}))
            .await
            .expect("claimed");
        ctx
    }

    /// Row-level contract of the injection: a fresh session gets exactly one
    /// `{content, instructions}` row (a repeat dedupes on the idempotency
    /// key), a session that already carries an `input/admitted` gets none,
    /// the excluded memory session gets none, and a missing plan admits
    /// nothing.
    #[tokio::test]
    async fn injection_is_fresh_only_idempotent_and_excluded_by_identity() {
        let root = tree("inject");
        write(&root.join("AGENTS.md"), b"injected");
        let sqlite = root.join("store.sqlite");
        let store = kian_store::EventStore::open(&sqlite)
            .await
            .expect("open store");
        let engine = kian_orchestrator::Engine::new(
            store.clone(),
            Arc::new(kian_orchestrator::SharedDriver::new(Arc::new(IdleDriver))),
            kian_orchestrator::EngineConfig::default(),
        );
        let plan = plan(Some(&root), None, Caps::default());

        let fresh = SessionId::new();
        let ctx = claimed_ctx(&store, fresh).await;
        inject_instructions(Some(&plan), &store, &engine, fresh, None).await;
        inject_instructions(Some(&plan), &store, &engine, fresh, None).await;
        let rows = ctx.take_eligible_inputs().await.expect("take");
        assert_eq!(
            rows.len(),
            1,
            "the retry dedupes on instructions-inject:<session>"
        );
        let keys: Vec<&str> = rows[0]
            .payload
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            ["content", "instructions"],
            "the exact two-key envelope"
        );
        let events = store.rebuild(fresh).await.expect("rebuild");
        let admitted: Vec<&kian_core::events::Event> = events
            .iter()
            .filter(|e| e.kind == EventKind::InputAdmitted)
            .collect();
        assert_eq!(admitted.len(), 1);
        assert_eq!(admitted[0].bytes["role"], json!("system"));
        assert_eq!(admitted[0].bytes["synthetic"], json!(true));
        assert_eq!(
            admitted[0].bytes["instructions"]["root"],
            json!(canon(&root).to_string_lossy())
        );

        inject_instructions(Some(&plan), &store, &engine, fresh, None).await;
        assert!(
            ctx.take_eligible_inputs().await.expect("take").is_empty(),
            "an already-non-fresh session receives nothing"
        );

        let excluded = SessionId::new();
        let ctx = claimed_ctx(&store, excluded).await;
        inject_instructions(Some(&plan), &store, &engine, excluded, Some(excluded)).await;
        assert!(
            ctx.take_eligible_inputs().await.expect("take").is_empty(),
            "the memory session is excluded"
        );

        let off = SessionId::new();
        let ctx = claimed_ctx(&store, off).await;
        inject_instructions(None, &store, &engine, off, None).await;
        assert!(
            ctx.take_eligible_inputs().await.expect("take").is_empty(),
            "no plan, no row"
        );
        store.close().await;
    }
}
