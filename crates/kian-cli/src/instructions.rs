//! Project instructions (AGENTS.md and skills) injected natively at session
//! creation (ADR-137). The serve host has no "working directory" convention of
//! its own, so the project's instructions are *discovered* from the filesystem
//! root the built-in fs tools are confined to (`tools.root`, or
//! `instructions.root`): the root, its ancestors up to the repository boundary
//! (a directory holding a `.git` entry), then one user-level directory.
//!
//! Discovery and rendering are a pure function of the tree and the caps: the
//! same tree yields the same bytes. Discovery never reads outside its
//! directories (a symlink whose target lies elsewhere is `escapes_root`,
//! never read). Every file is attributed by path, bounded by three caps
//! (`max_file_bytes`, `max_skill_bytes`, `max_total_bytes`) and by hard
//! ceilings on the entry count, the framing and the path length, redacted
//! through the memory redactor and never cut silently — a cut is marked
//! inline, and every path the budgets or the filesystem withheld is counted
//! and named in the trailer up to `MARKER_LIST_MAX` per list.
//!
//! The result is admitted as ONE quiet row under the reserved exact-two-key
//! `{content, instructions}` envelope (the `{content, memory}` sibling): the
//! drain consumes it into one `input/admitted` system message whose additive
//! non-context `instructions` marker records what was injected. Admission is
//! fresh-only (no `input/admitted` yet and no unconsumed inbox row),
//! idempotent (`instructions-inject:<session>`) and always degrades to
//! injecting nothing.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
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
/// The most paths each trailer list and each named-path array of the marker
/// carries before saying how many more remain; the exact totals ride in the
/// marker's `counts`.
pub const MARKER_LIST_MAX: usize = 16;
/// The most entries one render injects. A candidate reached past the
/// ceiling is still stat-ed but never canonicalized or read: a real regular
/// file is skipped as `entry_ceiling`, and an absent or non-file candidate
/// is not recorded — the trailer never names a path that is not there.
pub const MAX_ENTRIES: usize = 64;
/// The most children one skills directory contributes as candidates: the
/// smallest names in byte order, whatever the directory's listing order. A
/// larger directory is cut — one `entry_ceiling` skip naming the directory,
/// with every dropped name counted in `skipped_total`.
pub const MAX_SKILL_CANDIDATES: usize = 1024;
/// The most bytes one attributed path carries in the render and in the
/// marker; a longer path is cut on a character boundary and suffixed `…`.
pub const MAX_PATH_BYTES: usize = 512;
/// The most bytes the framing (header, tag pairs, inline cut markers, trailer
/// and end line) adds to one render. Content stays governed by the caps.
pub const MAX_FRAMING_BYTES: u64 = 64 * 1024;
/// The most bytes of named lines one trailer list emits before saying how
/// many more remain.
const TRAILER_LIST_BYTES: usize = 2048;
/// The framing held back for the header and the trailer: three lists of at
/// most [`TRAILER_LIST_BYTES`] plus their "N more" lines and the end line.
const TRAILER_RESERVE: u64 = 8 * 1024;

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
    EscapesRoot,
    EntryCeiling,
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
            Self::EscapesRoot => "escapes_root",
            Self::EntryCeiling => "entry_ceiling",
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

/// Everything the walk found, in discovery order. `skipped` and `shadowed`
/// keep at most [`MARKER_LIST_MAX`] items; the `_total` fields are exact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Discovered {
    pub root: PathBuf,
    pub entries: Vec<Entry>,
    pub skipped: Vec<Skipped>,
    pub shadowed: Vec<Shadowed>,
    pub skipped_total: usize,
    pub shadowed_total: usize,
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
/// unresolvable (nothing is discovered). A candidate or a skills directory
/// whose canonical target lies outside every discovery directory is
/// `escapes_root` and is never read; past [`MAX_ENTRIES`] every further
/// candidate is still stat-ed but never canonicalized or read, and only a
/// real regular file is recorded as `entry_ceiling`.
pub fn discover(plan: &InstructionsPlan) -> Option<Discovered> {
    let root = plan.root.as_ref()?;
    let user_dir = plan.user_dir.as_deref();
    let allowed = discovery_dirs(root, user_dir);
    let mut collector = Collector {
        redactor: &plan.redactor,
        allowed: &allowed,
        entries: Vec::new(),
        skipped: Vec::new(),
        skipped_total: 0,
        shadowed: Vec::new(),
        shadowed_total: 0,
        seen: HashSet::new(),
        skill_names: HashMap::new(),
    };
    for dir in &allowed {
        let is_user = Some(dir.as_path()) == user_dir;
        collector.instruction_file(dir);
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
        skipped_total: collector.skipped_total,
        shadowed_total: collector.shadowed_total,
    })
}

struct Collector<'a> {
    redactor: &'a SecretRedactor,
    allowed: &'a [PathBuf],
    entries: Vec<Entry>,
    skipped: Vec<Skipped>,
    skipped_total: usize,
    shadowed: Vec<Shadowed>,
    shadowed_total: usize,
    seen: HashSet<PathBuf>,
    skill_names: HashMap<String, PathBuf>,
}

impl Collector<'_> {
    fn skip(&mut self, path: &Path, reason: SkipReason) {
        self.skipped_total += 1;
        if self.skipped.len() < MARKER_LIST_MAX {
            self.skipped.push(Skipped {
                path: path.to_path_buf(),
                reason,
            });
        }
    }

    fn contained(&self, canonical: &Path) -> bool {
        self.allowed.iter().any(|dir| canonical.starts_with(dir))
    }

    fn instruction_file(&mut self, dir: &Path) {
        self.file(&dir.join(INSTRUCTION_FILE), EntryKind::Agents, None);
    }

    /// A skills directory: at most [`MAX_SKILL_CANDIDATES`] of its children —
    /// the smallest names in byte order — each a `<name>/SKILL.md` candidate.
    /// An absent directory is no skills; an unreadable one is a skip. A
    /// directory whose canonical target escapes the discovery directories is
    /// never enumerated. A listing cut over the ceiling is one `entry_ceiling`
    /// skip naming the directory, with every dropped name in the exact count.
    fn skills(&mut self, dir: &Path) {
        match std::fs::canonicalize(dir) {
            Ok(canonical) if !self.contained(&canonical) => {
                self.skip(dir, SkipReason::EscapesRoot);
                return;
            }
            Ok(_) => {}
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(dir, SkipReason::of(&e));
                return;
            }
        }
        let children = match std::fs::read_dir(dir) {
            Ok(children) => children,
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(dir, SkipReason::of(&e));
                return;
            }
        };
        let mut names: BTreeSet<OsString> = BTreeSet::new();
        let mut dropped = 0usize;
        for name in children
            .filter_map(Result::ok)
            .map(|child| child.file_name())
        {
            if names.insert(name) && names.len() > MAX_SKILL_CANDIDATES {
                names.pop_last();
                dropped += 1;
            }
        }
        for name in names {
            let Some(name) = name.to_str() else { continue };
            self.file(
                &dir.join(name).join(SKILL_FILE),
                EntryKind::Skill,
                Some(name),
            );
        }
        if dropped > 0 {
            self.skipped_total += dropped - 1;
            self.skip(dir, SkipReason::EntryCeiling);
        }
    }

    /// One candidate file. Regular files only (a symlink to a file is
    /// followed when its canonical target lies inside a discovery directory);
    /// a path that does not exist or is not a regular file is not an entry at
    /// all. Past the entry ceiling a candidate is still stat-ed but never
    /// canonicalized or read: a real regular file is `entry_ceiling`, an
    /// absent one is not recorded. The first file reached under a canonical
    /// path is injected once (a repeat is `duplicate`); the first skill
    /// reached under a name wins and a later one is `shadowed`.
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
        if self.entries.len() >= MAX_ENTRIES {
            self.skip(candidate, SkipReason::EntryCeiling);
            return;
        }
        let canonical = match std::fs::canonicalize(candidate) {
            Ok(canonical) => canonical,
            Err(e) => {
                self.skip(candidate, SkipReason::of(&e));
                return;
            }
        };
        if !self.contained(&canonical) {
            self.skip(candidate, SkipReason::EscapesRoot);
            return;
        }
        if !self.seen.insert(canonical.clone()) {
            self.skip(candidate, SkipReason::Duplicate);
            return;
        }
        if let Some(name) = name
            && let Some(winner) = self.skill_names.get(name)
        {
            self.shadowed_total += 1;
            if self.shadowed.len() < MARKER_LIST_MAX {
                self.shadowed.push(Shadowed {
                    path: candidate.to_path_buf(),
                    by: winner.clone(),
                });
            }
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

/// The display form of a path: lossy, and when longer than
/// [`MAX_PATH_BYTES`] cut on a character boundary and suffixed `…`. Every
/// path the render and the marker show goes through here, so the two agree.
fn shown(path: &Path) -> String {
    let text = path.to_string_lossy();
    if text.len() > MAX_PATH_BYTES {
        format!("{}…", cut_to(&text, MAX_PATH_BYTES as u64))
    } else {
        text.into_owned()
    }
}

fn attr(path: &Path) -> String {
    serde_json::to_string(&shown(path)).expect("a lossy string serializes")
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

/// Appends a bounded trailer list: at most [`MARKER_LIST_MAX`] named lines
/// within at most [`TRAILER_LIST_BYTES`] bytes, then how many of `total`
/// remain (nothing when every one was named).
fn list(out: &mut String, label: &str, lines: &[String], total: usize) {
    let mut used = 0usize;
    let mut named = 0usize;
    for line in lines.iter().take(MARKER_LIST_MAX) {
        let cost = label.len() + 2 + line.len() + 1;
        if used + cost > TRAILER_LIST_BYTES {
            break;
        }
        out.push_str(label);
        out.push_str(": ");
        out.push_str(line);
        out.push('\n');
        used += cost;
        named += 1;
    }
    if total > named {
        out.push_str(&format!("{label}: ... {} more not listed\n", total - named));
    }
}

/// The pure render with the real framing budget: a header naming the
/// discovery root, one block per entry in discovery order, then the trailer.
/// `None` when nothing was discovered (no entry) or the assembled text is
/// over its ceiling — nothing is admitted.
#[must_use]
pub fn render(discovered: &Discovered, caps: Caps) -> Option<Rendered> {
    render_inner(discovered, caps, MAX_FRAMING_BYTES - TRAILER_RESERVE)
}

/// The render body over an explicit framing budget: every entry's block is
/// built first and its framing (tag pair, cut markers) charged against the
/// budget; an entry whose block does not fit is omitted and injection stops,
/// the same sticky shape the total budget uses. The caps are clamped to
/// [`MAX_CAP_BYTES`], at most [`MAX_ENTRIES`] entries are injected, and a
/// text over `max_total_bytes + MAX_FRAMING_BYTES` fails closed to `None`.
fn render_inner(discovered: &Discovered, caps: Caps, framing_budget: u64) -> Option<Rendered> {
    if discovered.entries.is_empty() {
        return None;
    }
    let caps = Caps {
        max_file_bytes: caps.max_file_bytes.min(MAX_CAP_BYTES),
        max_skill_bytes: caps.max_skill_bytes.min(MAX_CAP_BYTES),
        max_total_bytes: caps.max_total_bytes.min(MAX_CAP_BYTES),
    };
    let total_cap = caps.max_total_bytes;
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

    let mut remaining = total_cap;
    let mut framing_used: u64 = 0;
    let mut bytes: u64 = 0;
    let mut truncated = false;
    let mut overflow = false;
    let mut omitted_label = "omitted (max_total_bytes budget spent)";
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
        let ceiling = !overflow && injected.len() >= MAX_ENTRIES;
        if overflow || ceiling {
            truncated = true;
            if omitted.is_empty() && ceiling {
                omitted_label = "omitted (entry ceiling reached)";
            }
            omitted.push(shown(&entry.path));
            continue;
        }

        let mut block = String::new();
        let closing = match entry.name.as_deref() {
            Some(name) => {
                block.push_str(&format!(
                    "<skill name={} path={}>\n{content}\n",
                    serde_json::to_string(name).expect("a string serializes"),
                    attr(&entry.path)
                ));
                "</skill>"
            }
            None => {
                block.push_str(&format!(
                    "<instructions path={}>\n{content}\n",
                    attr(&entry.path)
                ));
                "</instructions>"
            }
        };
        for (cap, kept, more) in &cuts {
            truncated = true;
            block.push_str(&format!(
                "[kian-instructions: cut path={} cap={cap} kept={kept} more={more}]\n",
                attr(&entry.path)
            ));
        }
        block.push_str(closing);
        block.push_str("\n\n");

        let framing = (block.len() - content.len()) as u64;
        if framing_used.saturating_add(framing) > framing_budget {
            truncated = true;
            if omitted.is_empty() {
                omitted_label = "omitted (framing budget spent)";
            }
            omitted.push(shown(&entry.path));
            overflow = true;
            continue;
        }
        framing_used += framing;
        remaining -= content.len() as u64;
        bytes += content.len() as u64;
        merge_redactions(&mut redactions, &entry.redactions);
        out.push_str(&block);

        let mut marker_entry = json!({"path": shown(&entry.path), "kind": entry.kind});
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
        list(&mut out, omitted_label, &omitted, omitted.len());
    }
    let skipped: Vec<String> = discovered
        .skipped
        .iter()
        .map(|s| format!("{} ({})", shown(&s.path), s.reason.as_str()))
        .collect();
    if discovered.skipped_total > 0 {
        list(&mut out, "skipped", &skipped, discovered.skipped_total);
    }
    let shadowed: Vec<String> = discovered
        .shadowed
        .iter()
        .map(|s| format!("{} (by {})", shown(&s.path), shown(&s.by)))
        .collect();
    if discovered.shadowed_total > 0 {
        list(&mut out, "shadowed", &shadowed, discovered.shadowed_total);
    }

    let digest = Sha256::digest(out.as_bytes());
    let mut marker = json!({
        "root": shown(&discovered.root),
        "entries": injected.iter().take(MARKER_LIST_MAX).cloned().collect::<Vec<_>>(),
        "bytes": bytes,
        "truncated": truncated,
        "digest": format!("sha256:{digest:x}"),
        "counts": {
            "entries": injected.len(),
            "omitted": omitted.len(),
            "skipped": discovered.skipped_total,
            "shadowed": discovered.shadowed_total,
        },
        "redactions": redactions
            .iter()
            .map(|((_, name), (kind, count))| Redaction { kind: *kind, name: name.clone(), count: *count })
            .collect::<Vec<_>>(),
    });
    if !omitted.is_empty() {
        marker["omitted"] = json!(
            omitted
                .iter()
                .take(MARKER_LIST_MAX)
                .cloned()
                .collect::<Vec<_>>()
        );
    }
    if discovered.skipped_total > 0 {
        marker["skipped"] = discovered
            .skipped
            .iter()
            .take(MARKER_LIST_MAX)
            .map(|s| json!({"path": shown(&s.path), "reason": s.reason}))
            .collect::<Vec<_>>()
            .into();
    }
    if discovered.shadowed_total > 0 {
        marker["shadowed"] = discovered
            .shadowed
            .iter()
            .take(MARKER_LIST_MAX)
            .map(|s| json!({"path": shown(&s.path), "by": shown(&s.by)}))
            .collect::<Vec<_>>()
            .into();
    }
    if out.len() as u64 > total_cap + MAX_FRAMING_BYTES {
        return None;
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
/// off — nothing happens. Fresh sessions only: no `input/admitted` on the
/// stream and no unconsumed inbox row (a pending row would otherwise be
/// consumed before the instructions); `excluded` is the configured memory
/// session, which never receives instructions. Every failure injects nothing,
/// is logged with its reason, and creation proceeds. The filesystem walk and
/// the render run on the blocking pool, never on a runtime worker.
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
    match store.has_unconsumed_inputs(session).await {
        Ok(false) => {}
        Ok(true) => {
            skip(
                "not fresh: the session already has unconsumed inputs, which a row admitted now \
                 would follow into the drain"
                    .into(),
            );
            return;
        }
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

    /// The trailer names at most `MARKER_LIST_MAX` paths within at most
    /// `TRAILER_LIST_BYTES` of lines and then says how many more; the
    /// marker's `omitted` array is capped at `MARKER_LIST_MAX` too and
    /// `counts` carries the exact total.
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
        let label = "omitted (max_total_bytes budget spent): ";
        let lines: Vec<&str> = rendered
            .text
            .lines()
            .filter(|line| line.starts_with(label))
            .collect();
        let named: Vec<&str> = lines
            .iter()
            .copied()
            .filter(|line| !line.contains("more not listed"))
            .collect();
        let named_bytes: usize = named.iter().map(|line| line.len() + 1).sum();
        assert!(!named.is_empty() && named.len() <= MARKER_LIST_MAX);
        assert!(named_bytes <= TRAILER_LIST_BYTES, "{named_bytes}");
        let omitted_total = MARKER_LIST_MAX + 2;
        let more = lines
            .iter()
            .find(|line| line.contains("more not listed"))
            .expect("the remainder is named");
        let remainder: usize = more
            .trim_start_matches(label)
            .trim_start_matches("... ")
            .split(' ')
            .next()
            .unwrap()
            .parse()
            .expect("a count");
        assert_eq!(named.len() + remainder, omitted_total);
        assert_eq!(rendered.marker["counts"]["omitted"], json!(omitted_total));
        assert_eq!(rendered.marker["counts"]["entries"], json!(3));
        assert_eq!(
            rendered.marker["omitted"].as_array().unwrap().len(),
            MARKER_LIST_MAX
        );
    }

    /// Past `MAX_ENTRIES` a candidate is still stat-ed but never canonicalized
    /// or read: a real regular file is `entry_ceiling`, while a candidate that
    /// is not there — every ancestor's on a tree with no repository boundary —
    /// is not recorded, so the trailer never names a path that does not exist.
    /// The render injects exactly the ceiling, the marker's `counts` is exact,
    /// its arrays name at most `MARKER_LIST_MAX` paths and the text stays
    /// inside its ceiling.
    #[test]
    fn entry_ceiling_bounds_entries_and_names_the_rest() {
        let root = canon(&tree("ceiling"));
        for i in 0..(MAX_ENTRIES + 5) {
            skills(&root, ".agents", &format!("s{i:03}"), "x");
        }
        let dirs = discovery_dirs(&root, None);
        assert!(dirs.len() > 1, "no repository boundary above the root");
        let caps = Caps::default();
        let found = discover(&plan(Some(&root), None, caps)).unwrap();
        assert_eq!(found.entries.len(), MAX_ENTRIES);
        assert_eq!(found.skipped_total, 5);
        assert_eq!(found.skipped.len(), 5);
        assert!(
            found
                .skipped
                .iter()
                .all(|s| s.reason == SkipReason::EntryCeiling)
        );
        assert!(
            found.skipped.iter().all(|s| s.path.starts_with(&root)),
            "only the root's own skills are named: {:?}",
            found.skipped
        );
        for dir in &dirs[1..] {
            assert!(
                std::fs::metadata(dir.join(INSTRUCTION_FILE)).is_err(),
                "the ancestor {} holds no AGENTS.md",
                dir.display()
            );
            assert!(
                !found
                    .skipped
                    .iter()
                    .any(|s| s.path == dir.join(INSTRUCTION_FILE)),
                "an absent {} is never named",
                dir.join(INSTRUCTION_FILE).display()
            );
        }
        let last = found.entries.last().unwrap().name.as_deref().unwrap();
        assert_eq!(last, format!("s{:03}", MAX_ENTRIES - 1), "byte order");
        let rendered = render(&found, caps).unwrap();
        assert_eq!(rendered.marker["counts"]["entries"], json!(MAX_ENTRIES));
        assert_eq!(rendered.marker["counts"]["skipped"], json!(5));
        assert_eq!(
            rendered.marker["entries"].as_array().unwrap().len(),
            MARKER_LIST_MAX
        );
        assert_eq!(
            rendered.marker["skipped"][0]["reason"],
            json!("entry_ceiling")
        );
        assert!(rendered.text.contains("(entry_ceiling)"));
        assert!(
            rendered.text.len() as u64 <= caps.max_total_bytes + MAX_FRAMING_BYTES,
            "{} bytes",
            rendered.text.len()
        );
    }

    /// A skills directory with more children than `MAX_SKILL_CANDIDATES` is
    /// cut to the smallest names in byte order and the rest are never
    /// enumerated: here the largest 50 names are real skills and none is
    /// injected, the cut is one `entry_ceiling` skip naming the directory, and
    /// the exact number of dropped names is the `skipped` total.
    #[test]
    fn a_skills_directory_is_cut_to_the_smallest_candidates() {
        let root = canon(&tree("candidates"));
        let skills_dir = root.join(".agents/skills");
        for i in 0..(MAX_SKILL_CANDIDATES + 50) {
            let name = format!("s{i:04}");
            if i < MAX_SKILL_CANDIDATES {
                std::fs::create_dir_all(skills_dir.join(&name)).unwrap();
            } else {
                skills(&root, ".agents", &name, "leaked");
            }
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert!(found.entries.is_empty(), "{:?}", labels(&found));
        assert_eq!(found.skipped_total, 50);
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: skills_dir,
                reason: SkipReason::EntryCeiling,
            }]
        );
    }

    /// The retained candidates are the smallest names: they are the ones that
    /// reach `file()` first, so with every child a real skill the entries are
    /// the first-ordered names up to `MAX_ENTRIES` and the file-level ceiling
    /// that follows names the next ones.
    #[test]
    fn the_smallest_skill_names_are_the_candidates() {
        let root = canon(&tree("candidates-order"));
        for i in 0..(MAX_SKILL_CANDIDATES + 50) {
            let name = format!("s{i:04}");
            skills(&root, ".agents", &name, &name);
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        let names: Vec<&str> = found
            .entries
            .iter()
            .map(|e| e.name.as_deref().unwrap())
            .collect();
        let first: Vec<String> = (0..MAX_ENTRIES).map(|i| format!("s{i:04}")).collect();
        assert_eq!(names, first);
        let next: Vec<String> = (MAX_ENTRIES..MAX_ENTRIES + MARKER_LIST_MAX)
            .map(|i| format!("s{i:04}"))
            .collect();
        let ceiling: Vec<String> = found
            .skipped
            .iter()
            .map(|s| {
                s.path
                    .parent()
                    .and_then(|p| p.file_name())
                    .and_then(|n| n.to_str())
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(ceiling, next);
        assert_eq!(found.skipped_total, MAX_SKILL_CANDIDATES - MAX_ENTRIES + 50);
    }

    /// The framing budget stops injection: with a budget that fits two
    /// blocks only those are injected, the rest are omitted, `truncated` is
    /// set and the output stays inside its ceiling; with nothing fitting,
    /// every entry is omitted and the trailer alone names them.
    #[test]
    fn framing_budget_stops_injection_and_the_render_stays_under_its_ceiling() {
        let root = tree("framing");
        for name in ["a", "b", "c", "d"] {
            skills(&root, ".agents", name, name.repeat(4).as_str());
        }
        let caps = Caps::default();
        let found = discover(&plan(Some(&root), None, caps)).unwrap();
        let full = render(&found, caps).unwrap();
        let starts: Vec<usize> = full.text.match_indices("<skill ").map(|(i, _)| i).collect();
        assert_eq!(starts.len(), 4);
        let framing = (starts[1] - starts[0] - 4) as u64;

        let rendered = render_inner(&found, caps, 2 * framing).unwrap();
        assert!(rendered.truncated);
        assert_eq!(rendered.bytes, 8);
        assert_eq!(rendered.marker["counts"]["entries"], json!(2));
        assert_eq!(rendered.marker["counts"]["omitted"], json!(2));
        assert_eq!(rendered.marker["entries"].as_array().unwrap().len(), 2);
        let c_path = shown(&canon(&root.join(".agents/skills/c/SKILL.md")));
        let d_path = shown(&canon(&root.join(".agents/skills/d/SKILL.md")));
        assert_eq!(rendered.marker["omitted"], json!([c_path, d_path]));
        assert!(
            rendered.text.contains("aaaa")
                && rendered.text.contains("bbbb")
                && !rendered.text.contains("cccc")
                && !rendered.text.contains("dddd")
        );
        assert!(
            rendered
                .text
                .contains("[kian-instructions: end entries=2 bytes=8 truncated=true]\n")
        );
        assert!(rendered.text.contains("omitted (framing budget spent): "));
        assert!(
            rendered.text.len() as u64 <= caps.max_total_bytes + MAX_FRAMING_BYTES,
            "{} bytes",
            rendered.text.len()
        );

        let none = render_inner(&found, caps, 0).unwrap();
        assert!(none.truncated);
        assert_eq!(none.bytes, 0);
        assert_eq!(none.marker["counts"]["entries"], json!(0));
        assert_eq!(none.marker["counts"]["omitted"], json!(4));
        assert!(none.marker["entries"].as_array().unwrap().is_empty());
    }

    /// A path over `MAX_PATH_BYTES` is cut on a character boundary and
    /// suffixed `…`, staying within `MAX_PATH_BYTES + 3` bytes whether the
    /// cut lands exactly on a boundary or has to back off; a short path is
    /// shown as is, and the attribute and the marker use the same form.
    #[test]
    fn shown_cuts_a_long_path_and_marks_it() {
        let short = Path::new("/srv/app/AGENTS.md");
        assert_eq!(shown(short), short.to_string_lossy());
        assert_eq!(shown(Path::new("")), "");

        let exact = PathBuf::from(format!("{}/AGENTS.md", "é".repeat(MAX_PATH_BYTES / 2)));
        let text = shown(&exact);
        assert_eq!(text.len(), MAX_PATH_BYTES + 3);
        assert!(text.ends_with('…'));
        assert!(text.is_char_boundary(MAX_PATH_BYTES));
        assert_eq!(attr(&exact), serde_json::to_string(&text).unwrap());

        let backed_off = PathBuf::from(format!("/{}", "é".repeat(MAX_PATH_BYTES / 2)));
        let text = shown(&backed_off);
        assert_eq!(text.len(), MAX_PATH_BYTES + 3 - 1);
        assert!(text.ends_with('…') && text.is_char_boundary(text.len() - 3));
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

    /// A symlink whose target is inside an allowed root is followed (and
    /// attributed by the link's path); a directory named `AGENTS.md` is not an
    /// entry.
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

    /// A symlink `AGENTS.md` whose target lies outside every discovery
    /// directory (`/etc/passwd`, `~/.ssh/id_rsa`) is never read: it is
    /// skipped as `escapes_root` and its bytes reach neither the render nor
    /// the marker.
    #[test]
    fn a_symlink_escaping_the_discovery_dirs_is_never_read() {
        let base = tree("escape");
        std::fs::create_dir_all(base.join("repo/.git")).unwrap();
        let root = canon(&base.join("repo"));
        write(&base.join("outside/SECRET"), b"BEGIN PRIVATE KEY");
        std::os::unix::fs::symlink(canon(&base.join("outside/SECRET")), root.join("AGENTS.md"))
            .unwrap();
        skills(&root, ".agents", "ok", "ok");
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["ok:ok"]);
        assert_eq!(found.skipped_total, 1);
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: root.join("AGENTS.md"),
                reason: SkipReason::EscapesRoot,
            }]
        );
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(!rendered.text.contains("PRIVATE KEY"));
        assert!(!rendered.marker.to_string().contains("PRIVATE KEY"));
        assert!(rendered.text.contains(&format!(
            "skipped: {} (escapes_root)\n",
            root.join("AGENTS.md").display()
        )));
        assert_eq!(
            rendered.marker["skipped"][0]["reason"],
            json!("escapes_root")
        );
        assert_eq!(rendered.marker["counts"]["skipped"], json!(1));
    }

    /// A skills directory that is a symlink to a directory outside the tree
    /// is never enumerated: it is skipped as `escapes_root` and nothing under
    /// it is injected.
    #[test]
    fn a_skills_directory_escaping_the_root_is_never_enumerated() {
        let base = tree("escape-dir");
        std::fs::create_dir_all(base.join("repo/.git")).unwrap();
        std::fs::create_dir_all(base.join("repo/.agents")).unwrap();
        let root = canon(&base.join("repo"));
        write(&base.join("outside/x/SKILL.md"), b"leaked");
        std::os::unix::fs::symlink(canon(&base.join("outside")), root.join(".agents/skills"))
            .unwrap();
        write(&root.join("AGENTS.md"), b"root");
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:root"]);
        assert_eq!(found.skipped_total, 1);
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: root.join(".agents/skills"),
                reason: SkipReason::EscapesRoot,
            }]
        );
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(!rendered.text.contains("leaked"));
        assert!(rendered.text.contains(&format!(
            "skipped: {} (escapes_root)\n",
            root.join(".agents/skills").display()
        )));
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
    /// `{content, instructions}` row — a repeat while that row is still
    /// unconsumed skips on freshness, and a racing admit under the same key
    /// dedupes at the store — a session that already carries an
    /// `input/admitted` gets none, the excluded memory session gets none, and
    /// a missing plan admits nothing.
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
        let raced = engine
            .admit_quiet(
                fresh,
                json!({"content": "raced", "instructions": {}}),
                Some(instructions_inject_key(&fresh)),
            )
            .await
            .expect("racing admit");
        assert!(
            raced.deduplicated,
            "the store-level dedup is what covers a concurrent race: both creators passed \
             the freshness check before either row landed"
        );
        inject_instructions(Some(&plan), &store, &engine, fresh, None).await;
        let rows = ctx.take_eligible_inputs().await.expect("take");
        assert_eq!(
            rows.len(),
            1,
            "still exactly one row: the second call skips on freshness (the first row is \
             still unconsumed) and the racing admit dedupes on instructions-inject:<session>"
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
        assert!(
            rows[0].payload["content"]
                .as_str()
                .is_some_and(|text| text.contains("injected") && !text.contains("raced")),
            "first write wins over the racing admit"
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

    /// A session with a pending (unconsumed) inbox row but no `input/admitted`
    /// yet — the restart, retry or concurrent-creator window — receives
    /// nothing: an instructions row admitted behind it would be consumed after
    /// the user prompt. The pending row drains alone.
    #[tokio::test]
    async fn a_pending_inbox_row_blocks_injection_without_an_admitted_event() {
        let root = tree("inject-pending");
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
        let session = SessionId::new();
        let ctx = claimed_ctx(&store, session).await;
        let pending = json!({"content": "hi"});
        store
            .admit(kian_core::model::InputRow {
                id: uuid::Uuid::new_v4(),
                session,
                payload: pending.clone(),
                admitted_at: 1,
                eligible_at: 1,
                idempotency_key: None,
            })
            .await
            .expect("admit the pending row");
        inject_instructions(Some(&plan), &store, &engine, session, None).await;
        let rows = ctx.take_eligible_inputs().await.expect("take");
        assert_eq!(
            rows.len(),
            1,
            "only the pending row; no {{content,instructions}} row lands behind it"
        );
        assert_eq!(rows[0].payload, pending);
        let events = store.rebuild(session).await.expect("rebuild");
        assert!(
            events
                .iter()
                .filter(|e| e.kind == EventKind::InputAdmitted)
                .all(|e| e.bytes.get("instructions").is_none()),
            "no instructions marker on the stream"
        );
        store.close().await;
    }
}
