//! Project instructions (AGENTS.md and skills) injected natively at session
//! creation (ADR-137). The serve host has no "working directory" convention of
//! its own, so the project's instructions are *discovered* from the filesystem
//! root the built-in fs tools are confined to (`tools.root`, or
//! `instructions.root`): the root, its ancestors up to the repository boundary
//! (a directory holding a `.git` entry) and stopping before the filesystem
//! root, then one user-level directory.
//!
//! Discovery and rendering are a pure function of the tree and the caps: the
//! same tree yields the same bytes. The filesystem root is never a discovery
//! directory — containment in `/` would be vacuous — so the ancestor walk
//! stops before it, and a root (or a user directory) that resolves to `/`
//! discovers nothing. Containment is strict: a candidate's canonical target
//! must lie inside the canonicalized discovery directory it was found under (a
//! symlink whose target lies elsewhere is `escapes_root`, never opened), and
//! the bytes come from a handle, never from a path reopened after validation:
//! the validated canonical target is opened once, non-blocking, and the open
//! handle itself is proved to lie inside that directory before a byte is read
//! from it or a child is listed from it (its real path as the kernel holds it:
//! through `/proc/self/fd` on Linux, `F_GETPATH` on Apple platforms; where no
//! such proof exists nothing is read); the directory is the one resolved at
//! assembly and is never re-resolved, so a swap of the candidate, its parent
//! or the directory itself after the validation is refused. A skills
//! directory is listed from the handle that passed that proof, never from a
//! path resolved again, and the listing of one discovery shares two budgets: a
//! scan budget ([`MAX_SKILL_SCAN`]) over the children read from every skills
//! directory, and a candidate budget ([`MAX_SKILL_CANDIDATES`]) over the
//! smallest names retained. A directory the scan budget cuts before its end
//! contributes nothing at all, so the outcome depends on the tree alone, never
//! on `read_dir` order. Every file is attributed
//! by path, bounded by three caps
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
//! injecting nothing. The freshness reads and the insert share one store
//! admission critical section, so no row can land between them.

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
/// The most entries one render injects, and the most candidates one
/// discovery reaches: a candidate past the ceiling is still stat-ed but
/// never canonicalized, opened or read — a real regular file is skipped as
/// `entry_ceiling`, and an absent or non-file candidate is not recorded
/// (the trailer never names a path that is not there). The ceiling counts
/// the candidates reached, not the entries injected: a candidate confirmed
/// a regular file is one of them whatever becomes of it — injected, or
/// skipped as unreadable, non-UTF-8, too large, empty, a duplicate,
/// shadowed or refused at the open — so no tree has more than this many
/// files opened or read, however many of its candidates fail.
pub const MAX_ENTRIES: usize = 64;
/// The most skill candidates one discovery retains across every skills
/// directory, and so the most any one directory contributes: the byte-order
/// smallest names among the children read, whatever the directory's listing
/// order. A fully scanned directory with more children than the remaining
/// budget is cut — one `entry_ceiling` skip naming the directory, with every
/// dropped name counted in `skipped_total` and under the reason.
pub const MAX_SKILL_CANDIDATES: usize = 1024;
/// The most children one discovery reads, summed over every skills directory:
/// the shared scan budget. Once it is spent no further skills directory is
/// listed at all — one that exists is one `entry_ceiling` skip naming it. A
/// directory the budget cuts before its end contributes no candidate (every
/// child read from it is a dropped name) and is one `entry_ceiling` skip
/// naming it; the children never read are in no count. Once the budget's
/// last allowed child is read the directory's end is probed once more — a
/// probe in no count — so a directory of exactly the remaining budget is
/// complete, not cut.
pub const MAX_SKILL_SCAN: usize = 4 * MAX_SKILL_CANDIDATES;
/// The most bytes one attributed path carries in the render and in the
/// marker, the [`ELLIPSIS`] included: a longer path is cut on a character
/// boundary and suffixed, and never exceeds the constant.
pub const MAX_PATH_BYTES: usize = 512;
/// The suffix of a cut path: three bytes in UTF-8, charged to the path.
const ELLIPSIS: &str = "…";
/// The most bytes the framing (header, tag pairs, inline cut markers, trailer
/// and end line) adds to one render, enforced on the rendered bytes. Content
/// stays governed by the caps.
pub const MAX_FRAMING_BYTES: u64 = 64 * 1024;
/// The most bytes of named lines one trailer list emits before saying how
/// many more remain.
const TRAILER_LIST_BYTES: usize = 2048;
/// The framing held back from the entries for the header and the trailer:
/// three lists of at most [`TRAILER_LIST_BYTES`] plus their "N more" lines
/// and the end line. The header and the trailer are measured, not assumed:
/// when their real bytes overrun the reserve, the trailer lists shrink to
/// fit and a render that still overruns is refused.
const TRAILER_RESERVE: u64 = 8 * 1024;
/// The least the header, the end line and the three "N more" lines can
/// take: the entries never spend framing the floor needs.
const TRAILER_FLOOR: u64 = 1024;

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
        if root.as_deref().is_some_and(is_filesystem_root) {
            tracing::warn!(
                root = %root_input,
                "instructions root is the filesystem root; containment there is vacuous, so \
                 project instructions discover nothing"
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
        let user_dir = user_dir.filter(|dir| {
            let kept = !is_filesystem_root(dir);
            if !kept {
                tracing::warn!(
                    "instructions.user_dir is the filesystem root; containment there is \
                     vacuous, so user-level discovery is off"
                );
            }
            kept
        });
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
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
/// keep at most [`MARKER_LIST_MAX`] items; the `_total` fields and
/// `skipped_by_reason` are exact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Discovered {
    pub root: PathBuf,
    pub entries: Vec<Entry>,
    pub skipped: Vec<Skipped>,
    pub shadowed: Vec<Shadowed>,
    pub skipped_total: usize,
    pub shadowed_total: usize,
    /// The exact number of skips per reason, whatever the capped `skipped`
    /// list could keep.
    pub skipped_by_reason: BTreeMap<SkipReason, usize>,
}

impl Discovered {
    /// Whether an entry or candidate ceiling withheld anything: a render of
    /// this discovery is `truncated` even when no cap cut a byte.
    #[must_use]
    pub fn ceiling_hit(&self) -> bool {
        self.skipped_by_reason
            .get(&SkipReason::EntryCeiling)
            .is_some_and(|n| *n > 0)
    }
}

/// Whether a path is the filesystem root: never a discovery directory, since
/// containment in `/` would be vacuous.
fn is_filesystem_root(path: &Path) -> bool {
    path == Path::new("/")
}

/// The discovery directories, in order: the root, each ancestor nearest
/// first, stopping after a directory that holds a `.git` entry (the
/// repository boundary) and before the filesystem root; then the user
/// directory. A root that is the filesystem root discovers nothing at all —
/// not even the user directory — and a user directory that is the filesystem
/// root is no discovery directory.
#[must_use]
pub fn discovery_dirs(root: &Path, user_dir: Option<&Path>) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if is_filesystem_root(root) {
        return dirs;
    }
    let mut next = Some(root);
    while let Some(dir) = next {
        dirs.push(dir.to_path_buf());
        if std::fs::symlink_metadata(dir.join(".git")).is_ok() {
            break;
        }
        next = dir.parent().filter(|parent| !is_filesystem_root(parent));
    }
    if let Some(user_dir) = user_dir
        && !is_filesystem_root(user_dir)
    {
        dirs.push(user_dir.to_path_buf());
    }
    dirs
}

/// The bounded, synchronous filesystem walk. `None` when the root is
/// unresolvable (nothing is discovered). A candidate or a skills directory
/// is contained in the canonicalized project directory it was found under: a
/// canonical target outside it is `escapes_root` and is never opened, and the
/// bytes read come from the handle opened on that canonical target once its
/// own real path was proved to lie inside the directory. Every skills
/// directory shares one scan budget ([`MAX_SKILL_SCAN`] children read in
/// total) and one candidate budget ([`MAX_SKILL_CANDIDATES`]). The entry
/// ceiling ([`MAX_ENTRIES`]) counts the candidates reached, not the entries
/// injected: past it every further candidate is still stat-ed but never
/// canonicalized, opened or read, and only a real regular file is recorded
/// as `entry_ceiling`.
pub fn discover(plan: &InstructionsPlan) -> Option<Discovered> {
    let root = plan.root.as_ref()?;
    let user_dir = plan.user_dir.as_deref();
    let dirs = discovery_dirs(root, user_dir);
    let mut collector = Collector {
        redactor: &plan.redactor,
        entries: Vec::new(),
        skipped: Vec::new(),
        skipped_total: 0,
        skipped_by_reason: BTreeMap::new(),
        shadowed: Vec::new(),
        shadowed_total: 0,
        seen: HashSet::new(),
        skill_names: HashMap::new(),
        skill_scan: MAX_SKILL_SCAN,
        skill_budget: MAX_SKILL_CANDIDATES,
        reached: 0,
    };
    for dir in &dirs {
        let is_user = Some(dir.as_path()) == user_dir;
        collector.instruction_file(dir);
        if is_user {
            collector.skills(dir, &dir.join("skills"));
        } else {
            collector.skills(dir, &dir.join(".agents").join("skills"));
            collector.skills(dir, &dir.join(".pi").join("skills"));
        }
    }
    Some(Discovered {
        root: root.clone(),
        entries: collector.entries,
        skipped: collector.skipped,
        shadowed: collector.shadowed,
        skipped_total: collector.skipped_total,
        shadowed_total: collector.shadowed_total,
        skipped_by_reason: collector.skipped_by_reason,
    })
}

struct Collector<'a> {
    redactor: &'a SecretRedactor,
    entries: Vec<Entry>,
    skipped: Vec<Skipped>,
    skipped_total: usize,
    skipped_by_reason: BTreeMap<SkipReason, usize>,
    shadowed: Vec<Shadowed>,
    shadowed_total: usize,
    seen: HashSet<PathBuf>,
    skill_names: HashMap<String, PathBuf>,
    /// The children every skills directory of this discovery may still read.
    skill_scan: usize,
    /// The candidates every skills directory of this discovery may still
    /// retain.
    skill_budget: usize,
    /// The candidates reached so far: every one confirmed a regular file on
    /// its canonical target, whatever became of it. At [`MAX_ENTRIES`] the
    /// next candidate is only stat-ed.
    reached: usize,
}

/// Strict containment: a canonical target lies inside the canonicalized
/// discovery directory it was found under (`d`) — the root and the user
/// directory are each their own `d`, and so is every ancestor the walk
/// reaches. A target anywhere else is out, even one the root of the tree
/// could claim.
fn contained(dir: &Path, canonical: &Path) -> bool {
    canonical.starts_with(dir)
}

impl Collector<'_> {
    fn skip(&mut self, path: &Path, reason: SkipReason) {
        self.skip_many(path, reason, 1);
    }

    /// `n` skips of one reason at one path: both exact counts grow by `n`,
    /// the capped marker list gains at most one entry.
    fn skip_many(&mut self, path: &Path, reason: SkipReason, n: usize) {
        if n == 0 {
            return;
        }
        self.skipped_total += n;
        *self.skipped_by_reason.entry(reason).or_default() += n;
        if self.skipped.len() < MARKER_LIST_MAX {
            self.skipped.push(Skipped {
                path: path.to_path_buf(),
                reason,
            });
        }
    }

    fn instruction_file(&mut self, dir: &Path) {
        self.file(dir, &dir.join(INSTRUCTION_FILE), EntryKind::Agents, None);
    }

    /// A skills directory under `dir`. An absent directory is no skills; an
    /// unreadable one is a skip; one whose canonical target lies outside
    /// `dir` is `escapes_root` and is never listed. Once the discovery's scan
    /// budget is spent no further directory is listed — one that exists is one
    /// `entry_ceiling` skip naming it. The directory is opened once on its
    /// canonical target and listed from that handle alone, once the handle
    /// itself has passed [`prove_contained`] as a directory inside `dir`; a
    /// swap that lands the handle elsewhere is `escapes_root` and no child is
    /// used, whatever the path says now. The listing runs to the directory's
    /// end or until the shared scan budget ([`MAX_SKILL_SCAN`]) is spent —
    /// and once the budget's last allowed child is read, the end is probed
    /// once more, so a directory of exactly the remaining budget is complete,
    /// not cut. A directory the budget cuts before its end contributes no
    /// candidate — every child read from it is a dropped name — and so does
    /// one whose listing fails to read: a `readdir` error is one skip naming
    /// the directory under the error's reason, the directory and every child
    /// read from it counted, never a clean end. A fully scanned directory
    /// contributes its byte-order-smallest names within the remaining
    /// candidate budget ([`MAX_SKILL_CANDIDATES`]); a cut is one
    /// `entry_ceiling` skip naming the directory, every dropped name counted.
    /// A retained name that is not UTF-8 is no candidate — a skill's name is
    /// its directory name — and is one `not_utf8` skip naming the directory,
    /// spending no candidate budget.
    fn skills(&mut self, dir: &Path, skills_dir: &Path) {
        let canonical = match std::fs::canonicalize(skills_dir) {
            Ok(canonical) => canonical,
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(skills_dir, SkipReason::of(&e));
                return;
            }
        };
        if !contained(dir, &canonical) {
            self.skip(skills_dir, SkipReason::EscapesRoot);
            return;
        }
        if self.skill_scan == 0 {
            self.skip(skills_dir, SkipReason::EntryCeiling);
            return;
        }
        after_canonicalize(&canonical);
        let proved = match open_contained(&canonical, dir, Handle::Dir) {
            Ok(proved) => proved,
            Err(SkipReason::NotFound) => return,
            Err(reason) => {
                self.skip(skills_dir, reason);
                return;
            }
        };
        let mut children = match Listing::open(proved) {
            Ok(children) => children,
            Err(e) => {
                self.skip(skills_dir, SkipReason::of(&e));
                return;
            }
        };
        let scan = self.skill_scan;
        let budget = self.skill_budget;
        let mut names: BTreeSet<OsString> = BTreeSet::new();
        let mut dropped = 0usize;
        let mut read = 0usize;
        let mut complete = false;
        let mut read_error: Option<std::io::Error> = None;
        while read < scan {
            let name = match children.next() {
                Ok(Some(name)) => name,
                Ok(None) => {
                    complete = true;
                    break;
                }
                Err(e) => {
                    read_error = Some(e);
                    break;
                }
            };
            read += 1;
            if budget == 0 {
                dropped += 1;
                continue;
            }
            if !names.insert(name) {
                continue;
            }
            if names.len() > budget {
                names.pop_last();
                dropped += 1;
            }
        }
        if !complete && read_error.is_none() {
            match children.next() {
                Ok(None) => complete = true,
                Ok(Some(_)) => {}
                Err(e) => read_error = Some(e),
            }
        }
        self.skill_scan -= read;
        if let Some(e) = read_error {
            self.skip_many(skills_dir, SkipReason::of(&e), 1 + dropped + names.len());
            return;
        }
        if !complete {
            self.skip_many(skills_dir, SkipReason::EntryCeiling, dropped + names.len());
            return;
        }
        let mut kept = 0usize;
        for name in &names {
            let path = canonical.join(name);
            let Some(name) = name.to_str() else {
                self.skip(&path, SkipReason::NotUtf8);
                continue;
            };
            self.file(dir, &path.join(SKILL_FILE), EntryKind::Skill, Some(name));
            kept += 1;
        }
        self.skill_budget -= kept;
        if dropped > 0 {
            self.skip_many(skills_dir, SkipReason::EntryCeiling, dropped);
        }
    }

    /// One candidate file under `dir`. Regular files only (a symlink to a
    /// file is followed when its canonical target lies inside `dir`), and
    /// the bytes come from the handle opened on that canonical target — never
    /// from the candidate path, never from a path reopened after validation;
    /// a path that does not exist or is not a regular file is not an entry at
    /// all and reaches nothing. A candidate confirmed a regular file counts
    /// as reached whatever becomes of it, and past the entry ceiling
    /// ([`MAX_ENTRIES`] reached) a candidate is still stat-ed but never
    /// canonicalized, opened or read: a real regular file is `entry_ceiling`,
    /// an absent one is not recorded. The first file reached under a canonical
    /// path is injected once (a repeat is `duplicate`); the first skill
    /// reached under a name wins and a later one is `shadowed`.
    fn file(&mut self, dir: &Path, candidate: &Path, kind: EntryKind, name: Option<&str>) {
        if self.reached >= MAX_ENTRIES {
            match std::fs::metadata(candidate) {
                Ok(meta) if meta.is_file() => self.skip(candidate, SkipReason::EntryCeiling),
                Ok(_) => {}
                Err(e) if is_absent(&e) => {}
                Err(e) => self.skip(candidate, SkipReason::of(&e)),
            }
            return;
        }
        let canonical = match std::fs::canonicalize(candidate) {
            Ok(canonical) => canonical,
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(candidate, SkipReason::of(&e));
                return;
            }
        };
        if !contained(dir, &canonical) {
            self.skip(candidate, SkipReason::EscapesRoot);
            return;
        }
        match std::fs::metadata(&canonical) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => return,
            Err(e) if is_absent(&e) => return,
            Err(e) => {
                self.skip(candidate, SkipReason::of(&e));
                return;
            }
        }
        self.reached += 1;
        after_canonicalize(&canonical);
        let mut file = match open_contained(&canonical, dir, Handle::File) {
            Ok(file) => file,
            Err(reason) => {
                self.skip(candidate, reason);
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
            self.skill_names.insert(name.to_string(), canonical.clone());
        }
        match read_from(&mut file) {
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

/// What a contained open sets out to produce: a regular file to read from,
/// or a directory to list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Handle {
    File,
    Dir,
}

/// Opens the validated canonical target once and returns the handle the
/// entry is read from or listed — the one open both go through. It is
/// non-blocking (and a directory is opened as one), so a FIFO or a device
/// swapped into the target's place cannot hold the session's creation
/// hostage: it opens at once, and anything but the kind of node the open set
/// out to produce is `io` and is refused — the stat a moment ago said
/// regular. The handle must then pass [`prove_contained`] before a byte is
/// read from it or a child is listed; only then is the non-blocking flag
/// cleared again, so a regular file reads as it always did. A target gone
/// at the open is `not_found`. An unverifiable handle is never read.
#[cfg(unix)]
fn open_contained(canonical: &Path, dir: &Path, kind: Handle) -> Result<std::fs::File, SkipReason> {
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::io::AsRawFd;

    let directory = if kind == Handle::Dir {
        libc::O_DIRECTORY
    } else {
        0
    };
    let file = match std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | directory)
        .open(canonical)
    {
        Ok(file) => file,
        Err(e) if is_absent(&e) => return Err(SkipReason::NotFound),
        Err(e) => return Err(SkipReason::of(&e)),
    };
    prove_contained(file.as_raw_fd(), kind, dir)?;
    clear_nonblocking(file.as_raw_fd())?;
    Ok(file)
}

/// The proof every contained open passes on the handle itself: an `fstat`
/// on the open descriptor must report the kind of node the open set out to
/// produce, and the kernel's own path for that descriptor ([`handle_path`])
/// must lie inside the discovery directory `dir` as the walk received it —
/// the canonical directory resolved at assembly, never re-resolved, since a
/// path re-resolved after the validation follows whatever symlink the swap
/// put in its place. A swap of the candidate, of its parent or of the
/// discovery directory itself between the validation and the open lands the
/// handle elsewhere, and that is `escapes_root`: never read, never listed,
/// whatever the path says now. A descriptor whose kind or path cannot be
/// established is `io` and is never read either.
#[cfg(unix)]
fn prove_contained(
    handle: std::os::unix::io::RawFd,
    kind: Handle,
    dir: &Path,
) -> Result<(), SkipReason> {
    if !handle_is(handle, kind) {
        return Err(SkipReason::Io);
    }
    match handle_path(handle) {
        Ok(opened) if contained(dir, &opened) => Ok(()),
        Ok(_) => Err(SkipReason::EscapesRoot),
        Err(_) => Err(SkipReason::Io),
    }
}

/// Whether the open descriptor is the kind of node asked for, by `fstat` on
/// the descriptor itself — never a path.
#[cfg(unix)]
fn handle_is(handle: std::os::unix::io::RawFd, kind: Handle) -> bool {
    let mut meta: libc::stat = unsafe { std::mem::zeroed() };
    if unsafe { libc::fstat(handle, &mut meta) } != 0 {
        return false;
    }
    let wanted = match kind {
        Handle::File => libc::S_IFREG,
        Handle::Dir => libc::S_IFDIR,
    };
    // `st_mode` is `c_uint` on 32-bit Android and `mode_t` elsewhere, so the mask is
    // compared in `mode_t`, the type of `S_IFMT` and of `wanted`, on every unix target.
    (meta.st_mode as libc::mode_t) & libc::S_IFMT == wanted
}

/// The kernel's own path of an open handle: where the inode it would read
/// or list really lies, whatever the tree's paths say now.
///
/// On Linux it is the kernel's link for the descriptor under
/// `/proc/self/fd`.
#[cfg(target_os = "linux")]
fn handle_path(handle: std::os::unix::io::RawFd) -> std::io::Result<PathBuf> {
    std::fs::read_link(format!("/proc/self/fd/{handle}"))
}

/// On Apple platforms `F_GETPATH` is the kernel's path of the open vnode:
/// the target itself, never a link followed on the way to it.
#[cfg(target_vendor = "apple")]
fn handle_path(handle: std::os::unix::io::RawFd) -> std::io::Result<PathBuf> {
    use std::os::unix::ffi::OsStrExt;

    let mut path = [0u8; libc::MAXPATHLEN as usize];
    if unsafe { libc::fcntl(handle, libc::F_GETPATH, path.as_mut_ptr()) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    let len = path.iter().position(|&b| b == 0).unwrap_or(path.len());
    Ok(PathBuf::from(std::ffi::OsStr::from_bytes(&path[..len])))
}

/// Platform limitation: no portable way exists here to resolve the path of
/// an open handle (no `/proc/self/fd`, no `F_GETPATH`), so a handle cannot
/// be proved to lie inside the discovery directory. The proof fails closed
/// — every candidate is `io` and nothing is read or listed — rather than
/// trust a path re-resolved after the validation, which follows whatever
/// symlink a swap put in its place.
#[cfg(all(unix, not(any(target_os = "linux", target_vendor = "apple"))))]
fn handle_path(_: std::os::unix::io::RawFd) -> std::io::Result<PathBuf> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "the path of an open handle cannot be resolved on this platform",
    ))
}

/// Clears the non-blocking flag the open set: the bytes of a regular file
/// are read exactly as before the open was hardened.
#[cfg(unix)]
fn clear_nonblocking(handle: std::os::unix::io::RawFd) -> Result<(), SkipReason> {
    let flags = unsafe { libc::fcntl(handle, libc::F_GETFL) };
    if flags == -1 {
        return Err(SkipReason::Io);
    }
    if flags & libc::O_NONBLOCK != 0
        && unsafe { libc::fcntl(handle, libc::F_SETFL, flags & !libc::O_NONBLOCK) } == -1
    {
        return Err(SkipReason::Io);
    }
    Ok(())
}

/// Platform limitation: off Unix no handle proof is made, so nothing is
/// opened — every candidate is `io` and nothing is injected.
#[cfg(not(unix))]
fn open_contained(_: &Path, _: &Path, _: Handle) -> Result<std::fs::File, SkipReason> {
    Err(SkipReason::Io)
}

/// The listing of a directory handle that passed [`prove_contained`]:
/// `fdopendir` takes the handle over and every child is read from it —
/// never from a path reopened after the proof. `.` and `..` are not
/// children; the end of the directory is the end of the listing, and a read
/// error is an error, never the end.
#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
struct Listing(*mut libc::DIR);

#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
impl Listing {
    /// Takes ownership of the proved handle. `fdopendir` takes the
    /// descriptor over only when it succeeds: a NULL return leaves it open
    /// and owned by the `File`, which closes it — nothing leaks on error.
    fn open(dir: std::fs::File) -> std::io::Result<Self> {
        use std::os::unix::io::AsRawFd;

        let ptr = unsafe { libc::fdopendir(dir.as_raw_fd()) };
        if ptr.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        std::mem::forget(dir);
        Ok(Self(ptr))
    }

    /// The next child name, in the directory's own order: `Ok(None)` is the
    /// directory's end; a `readdir` failure is `Err`, never a clean end.
    fn next(&mut self) -> std::io::Result<Option<OsString>> {
        loop {
            // `readdir` reports the end and an error alike as NULL; `errno`,
            // cleared first, is the only thing that tells them apart.
            unsafe { *errno_slot() = 0 }
            let entry = unsafe { libc::readdir(self.0) };
            if entry.is_null() {
                return match unsafe { *errno_slot() } {
                    0 => Ok(None),
                    code => Err(std::io::Error::from_raw_os_error(code)),
                };
            }
            let name = unsafe { std::ffi::CStr::from_ptr((*entry).d_name.as_ptr()) }.to_bytes();
            if name == b"." || name == b".." {
                continue;
            }
            return Ok(Some(std::os::unix::ffi::OsStringExt::from_vec(
                name.to_vec(),
            )));
        }
    }
}

/// The thread's `errno` slot, on the platforms whose symbol is verified
/// against the pinned `libc`: Linux, Android and Apple.
#[cfg(target_os = "linux")]
fn errno_slot() -> *mut libc::c_int {
    unsafe { libc::__errno_location() }
}

#[cfg(target_os = "android")]
fn errno_slot() -> *mut libc::c_int {
    unsafe { libc::__errno() }
}

#[cfg(target_vendor = "apple")]
fn errno_slot() -> *mut libc::c_int {
    unsafe { libc::__error() }
}

#[cfg(any(target_os = "linux", target_os = "android", target_vendor = "apple"))]
impl Drop for Listing {
    fn drop(&mut self) {
        let _ = unsafe { libc::closedir(self.0) };
    }
}

/// Platform limitation: off Linux, Android and Apple the thread's `errno`
/// slot has no accessor verified against the pinned `libc`, and `readdir`
/// reports its end and an error alike as NULL — only `errno` tells them
/// apart. The listing fails closed — every candidate is `io` and nothing is
/// listed — rather than guess a symbol per platform and risk reading an
/// error as a clean end.
#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
struct Listing;

#[cfg(not(any(target_os = "linux", target_os = "android", target_vendor = "apple")))]
impl Listing {
    fn open(_: std::fs::File) -> std::io::Result<Self> {
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "no handle listing on this platform",
        ))
    }

    fn next(&mut self) -> std::io::Result<Option<OsString>> {
        Ok(None)
    }
}

/// Runs the test hooks between the validation of a canonical target and its
/// open — the worst point for a swap of the path discovery resolved. A
/// no-op outside tests.
#[cfg(test)]
fn after_canonicalize(canonical: &Path) {
    AFTER_CANONICALIZE.with(|hooks| {
        for hook in hooks.borrow().iter() {
            hook(canonical);
        }
    });
}

#[cfg(not(test))]
fn after_canonicalize(_: &Path) {}

#[cfg(test)]
type AfterCanonicalizeFn = Box<dyn Fn(&Path)>;

#[cfg(test)]
thread_local! {
    static AFTER_CANONICALIZE: std::cell::RefCell<Vec<AfterCanonicalizeFn>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn is_absent(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Reads the entry from the open handle, never more than [`MAX_READ_BYTES`]
/// bytes.
fn read_from(reader: impl Read) -> Result<String, SkipReason> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_READ_BYTES + 1)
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
/// [`MAX_PATH_BYTES`] cut on a character boundary and suffixed `…` within the
/// constant. Every path the render and the marker show goes through here, so
/// the two agree.
fn shown(path: &Path) -> String {
    let text = path.to_string_lossy();
    if text.len() > MAX_PATH_BYTES {
        format!(
            "{}{ELLIPSIS}",
            cut_to(&text, (MAX_PATH_BYTES - ELLIPSIS.len()) as u64)
        )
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
/// within at most `budget` bytes, then how many of `total` remain (nothing
/// when every one was named). Returns how many lines were named.
fn list(out: &mut String, label: &str, lines: &[String], total: usize, budget: usize) -> usize {
    let mut used = 0usize;
    let mut named = 0usize;
    for line in lines.iter().take(MARKER_LIST_MAX) {
        let cost = label.len() + 2 + line.len() + 1;
        if used + cost > budget {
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
    named
}

/// What the trailer names: settled once the entries are laid out (what was
/// injected, what was omitted and why) and measured against the framing the
/// entries left.
struct Trailer<'a> {
    injected: usize,
    bytes: u64,
    truncated: bool,
    omitted_label: &'a str,
    omitted: &'a [String],
    skipped: &'a [Skipped],
    skipped_total: usize,
    skipped_by_reason: &'a BTreeMap<SkipReason, usize>,
    shadowed: &'a [Shadowed],
    shadowed_total: usize,
}

/// The trailer at one list budget: the end line, then the omitted, skipped
/// and shadowed lists. When the capped `skipped` list cannot name every
/// skip, the line that says how many more there are is followed by their
/// exact reasons — a ceiling that withheld entries is named even when
/// earlier skips filled the list.
fn trailer(trailer: &Trailer<'_>, list_budget: usize) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "[kian-instructions: end entries={} bytes={} truncated={}]\n",
        trailer.injected, trailer.bytes, trailer.truncated
    ));
    if !trailer.omitted.is_empty() {
        list(
            &mut out,
            trailer.omitted_label,
            trailer.omitted,
            trailer.omitted.len(),
            list_budget,
        );
    }
    if trailer.skipped_total > 0 {
        let lines: Vec<String> = trailer
            .skipped
            .iter()
            .map(|s| format!("{} ({})", shown(&s.path), s.reason.as_str()))
            .collect();
        let named = list(
            &mut out,
            "skipped",
            &lines,
            trailer.skipped_total,
            list_budget,
        );
        if named < trailer.skipped_total {
            let mut hidden: BTreeMap<&str, i64> = trailer
                .skipped_by_reason
                .iter()
                .map(|(reason, n)| (reason.as_str(), i64::try_from(*n).unwrap_or(i64::MAX)))
                .collect();
            for skip in &trailer.skipped[..named] {
                if let Some(n) = hidden.get_mut(skip.reason.as_str()) {
                    *n -= 1;
                }
            }
            let reasons: Vec<String> = hidden
                .iter()
                .filter(|&(_, n)| *n > 0)
                .map(|(reason, n)| format!("{reason}={n}"))
                .collect();
            if !reasons.is_empty() {
                out.push_str(&format!(
                    "skipped not listed by reason: {}\n",
                    reasons.join(", ")
                ));
            }
        }
    }
    if trailer.shadowed_total > 0 {
        let lines: Vec<String> = trailer
            .shadowed
            .iter()
            .map(|s| format!("{} (by {})", shown(&s.path), shown(&s.by)))
            .collect();
        list(
            &mut out,
            "shadowed",
            &lines,
            trailer.shadowed_total,
            list_budget,
        );
    }
    out
}

/// The pure render with the real framing budget: a header naming the
/// discovery root, one block per entry in discovery order, then the trailer.
/// `None` when nothing was discovered (no entry) or the assembled text is
/// over its ceiling — nothing is admitted.
#[must_use]
pub fn render(discovered: &Discovered, caps: Caps) -> Option<Rendered> {
    render_inner(discovered, caps, MAX_FRAMING_BYTES - TRAILER_RESERVE)
}

/// The render body over an explicit entry framing budget: every entry's
/// block is built first and its framing (tag pair, cut markers) charged
/// against the budget, each with the bytes it really renders (an escaped
/// path is charged escaped); an entry whose block does not fit is omitted
/// and injection stops, the same sticky shape the total budget uses. The
/// header is measured and charged first, the trailer is measured after the
/// entries and its lists shrink until it fits what the entries left of
/// [`MAX_FRAMING_BYTES`]; a trailer that does not fit even with no named
/// line fails closed to `None`, as does any render whose framing still
/// exceeds the constant. The caps are clamped to [`MAX_CAP_BYTES`], at most
/// [`MAX_ENTRIES`] entries are injected, and a discovery a ceiling cut is
/// rendered `truncated` whatever the caps did.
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
    let header = format!("[kian-instructions: root={}]\n", attr(&discovered.root))
        + "Project instructions and skills discovered from the filesystem at session creation, \
          one attributed block per file. A block may be cut at its cap (marked inline at the \
          cut); paths omitted, skipped or shadowed are listed in the trailer.\n\n";
    let header_bytes = header.len() as u64;
    let framing_budget =
        framing_budget.min(MAX_FRAMING_BYTES.saturating_sub(header_bytes + TRAILER_FLOOR));
    let mut out = String::new();
    out.push_str(&header);

    let mut remaining = total_cap;
    let mut framing_used: u64 = 0;
    let mut bytes: u64 = 0;
    let mut truncated = discovered.ceiling_hit();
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

    let trailer_input = Trailer {
        injected: injected.len(),
        bytes,
        truncated,
        omitted_label,
        omitted: &omitted,
        skipped: &discovered.skipped,
        skipped_total: discovered.skipped_total,
        skipped_by_reason: &discovered.skipped_by_reason,
        shadowed: &discovered.shadowed,
        shadowed_total: discovered.shadowed_total,
    };
    // The real trailer, measured: the lists shrink (halving is deterministic
    // and ends at no named line) until the framing fits the constant.
    let allowed = MAX_FRAMING_BYTES.saturating_sub(header_bytes + framing_used);
    let mut list_budget = TRAILER_LIST_BYTES;
    let mut tail = trailer(&trailer_input, list_budget);
    while tail.len() as u64 > allowed && list_budget > 0 {
        list_budget /= 2;
        tail = trailer(&trailer_input, list_budget);
    }
    if tail.len() as u64 > allowed {
        return None;
    }
    out.push_str(&tail);
    debug_assert_eq!(
        (out.len() as u64).saturating_sub(bytes),
        header_bytes + framing_used + tail.len() as u64
    );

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
    // The framing bound is enforced on the rendered bytes: header, tag
    // pairs, cut markers and trailer together never exceed the constant.
    if (out.len() as u64).saturating_sub(bytes) > MAX_FRAMING_BYTES {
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

/// What the admission critical section decided for one session.
#[derive(Debug)]
pub enum FreshAdmit {
    /// The row landed (or deduplicated onto the session's existing row).
    Admitted(kian_store::AdmitOutcome),
    /// The session was not fresh and nothing landed; the reason is for the log.
    NotFresh(&'static str),
}

/// The fresh-only admit in one store admission critical section — the same
/// section `Engine::admit_quiet` writes through, held across the reads:
/// no unconsumed inbox row, then no `input/admitted` on the stream, then
/// the insert, then the commit. Read in that order the two reads are
/// consistent under a concurrent drain: a row consumed between them has its
/// committed `input/admitted` behind it, which the stream read then sees
/// (sqlite holds the writer reservation for the section; postgres the
/// session's advisory lock — every competing admit waits on the same one).
/// A row that lands behind a prompt is thus impossible; a session that
/// stops being fresh receives nothing. `Err` carries the store's reason.
pub async fn admit_if_fresh(
    store: &kian_store::EventStore,
    engine: &kian_orchestrator::Engine<crate::superagent::SharedLoopDriver>,
    session: SessionId,
    payload: Value,
    idempotency_key: String,
) -> Result<FreshAdmit, String> {
    let mut write = store
        .begin_session_write(session)
        .await
        .map_err(|e| e.to_string())?;
    if write
        .has_unconsumed_inputs()
        .await
        .map_err(|e| e.to_string())?
    {
        return Ok(FreshAdmit::NotFresh(
            "not fresh: the session already has unconsumed inputs, which a row admitted now \
             would follow into the drain",
        ));
    }
    let admitted = write
        .scan_all()
        .await
        .map_err(|e| e.to_string())?
        .iter()
        .any(|event| event.kind == EventKind::InputAdmitted);
    if admitted {
        return Ok(FreshAdmit::NotFresh(
            "not fresh: the stream already carries an input/admitted (a pending row was \
             consumed while the tree was walked), which an instructions row would follow",
        ));
    }
    let now = engine.now_ms();
    let outcome = write
        .admit(kian_core::model::InputRow {
            id: uuid::Uuid::new_v4(),
            session,
            payload,
            admitted_at: now,
            eligible_at: now,
            idempotency_key: Some(idempotency_key),
        })
        .await
        .map_err(|e| e.to_string())?;
    write.commit().await.map_err(|e| e.to_string())?;
    Ok(FreshAdmit::Admitted(outcome))
}

/// The creation-time injection, shared by the control plane's
/// `create_session` and the session bootstrap. `plan: None` is the section
/// off — nothing happens. Fresh sessions only: no `input/admitted` on the
/// stream and no unconsumed inbox row (a pending row would otherwise be
/// consumed before the instructions), decided inside the admission
/// critical section that also writes the row ([`admit_if_fresh`]); `excluded`
/// is the configured memory session, which never receives instructions.
/// The filesystem walk and the render run first, on the blocking pool, so
/// the section holds no filesystem time and a tree with nothing to inject
/// opens no section at all; one indexed kind read before the walk spares a
/// session that already carries an `input/admitted` the walk (the section
/// re-decides). Every failure injects nothing, is logged with its reason,
/// and creation proceeds.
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
    match admit_if_fresh(
        store,
        engine,
        session,
        payload,
        instructions_inject_key(&session),
    )
    .await
    {
        Ok(FreshAdmit::Admitted(outcome)) => tracing::info!(
            session = %session.0,
            root = %rendered.marker["root"].as_str().unwrap_or(""),
            entries = rendered.marker["entries"].as_array().map_or(0, Vec::len),
            bytes = rendered.bytes,
            truncated = rendered.truncated,
            deduplicated = outcome.deduplicated,
            "project instructions injected at session creation"
        ),
        Ok(FreshAdmit::NotFresh(reason)) => skip(reason.to_string()),
        Err(error) => skip(format!("fresh admit failed: {error}")),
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

    /// With no repository enclosing the root the walk climbs the ancestors,
    /// nearest first, and stops before the filesystem root: `/` is never a
    /// discovery directory, since containment in it would be vacuous.
    #[test]
    fn walk_without_git_stops_before_the_filesystem_root() {
        let base = tree("no-git");
        std::fs::create_dir_all(base.join("a/b")).unwrap();
        let root = canon(&base.join("a/b"));
        let dirs = discovery_dirs(&root, None);
        assert_eq!(dirs[0], root);
        assert_eq!(dirs[1], canon(&base.join("a")));
        let last = dirs.last().unwrap();
        assert_ne!(last, Path::new("/"), "the filesystem root is out");
        assert_eq!(last.parent(), Some(Path::new("/")));
        assert!(!dirs.contains(&PathBuf::from("/")));
        assert_eq!(dirs.len(), root.ancestors().count() - 1);
    }

    /// A root that resolves to the filesystem root discovers nothing at
    /// all — not even the user directory: containment in `/` is vacuous, so
    /// `/AGENTS.md` linked to `/etc/passwd` could never be refused. A user
    /// directory that is the filesystem root is dropped on its own.
    #[test]
    fn a_root_at_the_filesystem_root_discovers_nothing() {
        let base = tree("root-is-slash");
        let home = base.join("home");
        write(&home.join("AGENTS.md"), b"home");
        skills(&home, "", "u", "u");
        assert!(discovery_dirs(Path::new("/"), Some(&home)).is_empty());
        let found = discover(&plan(Some(Path::new("/")), Some(&home), Caps::default())).unwrap();
        assert!(found.entries.is_empty() && found.skipped.is_empty());
        assert!(render(&found, Caps::default()).is_none());

        let dirs = discovery_dirs(&base, Some(Path::new("/")));
        assert!(
            !dirs.contains(&PathBuf::from("/")),
            "a user dir of `/` is out"
        );
        assert!(dirs[0].starts_with(&base));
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
    /// cut to the smallest names in byte order and the rest are listed but
    /// never opened — not stat-ed, canonicalized or read: here the largest
    /// 50 names are real skills and none is injected, the cut is one
    /// `entry_ceiling` skip naming the directory, and the exact number of
    /// dropped names is the `skipped` total.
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
    /// suffixed `…`, staying within `MAX_PATH_BYTES` bytes — the suffix
    /// included — whether the cut lands exactly on a boundary or has to back
    /// off; a short path is shown as is, and the attribute and the marker use
    /// the same form.
    #[test]
    fn shown_cuts_a_long_path_and_marks_it() {
        let short = Path::new("/srv/app/AGENTS.md");
        assert_eq!(shown(short), short.to_string_lossy());
        assert_eq!(shown(Path::new("")), "");

        let exact = PathBuf::from(format!("{}/AGENTS.md", "é".repeat(MAX_PATH_BYTES / 2)));
        let text = shown(&exact);
        assert_eq!(text.len(), MAX_PATH_BYTES - 1);
        assert!(text.ends_with(ELLIPSIS));
        assert!(text.is_char_boundary(text.len() - ELLIPSIS.len()));
        assert_eq!(attr(&exact), serde_json::to_string(&text).unwrap());

        let backed_off = PathBuf::from(format!("/{}", "é".repeat(MAX_PATH_BYTES / 2)));
        let text = shown(&backed_off);
        assert_eq!(text.len(), MAX_PATH_BYTES);
        assert!(text.ends_with(ELLIPSIS) && text.is_char_boundary(MAX_PATH_BYTES - ELLIPSIS.len()));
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

    /// Installs a hook that runs between the validation of a canonical target
    /// and its open, for the rest of the test: the worst point for a swap of
    /// the path discovery started from.
    struct CanonicalHook;

    impl CanonicalHook {
        fn install(f: impl Fn(&Path) + 'static) -> Self {
            AFTER_CANONICALIZE.with(|hooks| hooks.borrow_mut().push(Box::new(f)));
            Self
        }
    }

    impl Drop for CanonicalHook {
        fn drop(&mut self) {
            AFTER_CANONICALIZE.with(|hooks| hooks.borrow_mut().clear());
        }
    }

    /// With no repository boundary the discovery directories climb to just
    /// below the filesystem root, so containment is decided per directory: a
    /// candidate found under `d` must resolve inside `d` itself. A root
    /// `AGENTS.md` symlinked to a file above the root, an ancestor's
    /// `AGENTS.md` symlinked to the same file and a root skills directory
    /// symlinked above the root are all `escapes_root` and never read, while a
    /// symlink whose target is inside the root is still followed.
    #[test]
    fn a_symlink_escaping_its_own_directory_is_never_read_without_a_git_boundary() {
        let base = tree("escape-per-dir");
        let above = base.join("above");
        let root = above.join("b");
        std::fs::create_dir_all(root.join(".agents")).unwrap();
        std::fs::create_dir_all(root.join("real")).unwrap();
        assert!(
            discovery_dirs(&canon(&root), None).len() > 2,
            "no repository boundary: the walk climbs the ancestors"
        );
        assert!(
            !discovery_dirs(&canon(&root), None).contains(&PathBuf::from("/")),
            "and never reaches the filesystem root"
        );
        write(&base.join("outside/SECRET"), b"TOP SECRET");
        write(&base.join("outside/skills/x/SKILL.md"), b"LEAKED");
        write(&root.join("real/TEXT.md"), b"legit");
        std::fs::create_dir_all(root.join(".agents/skills/ok")).unwrap();
        std::fs::create_dir_all(root.join(".pi")).unwrap();
        std::os::unix::fs::symlink(
            root.join("real/TEXT.md"),
            root.join(".agents/skills/ok/SKILL.md"),
        )
        .unwrap();
        std::os::unix::fs::symlink(canon(&base.join("outside/SECRET")), root.join("AGENTS.md"))
            .unwrap();
        std::os::unix::fs::symlink(canon(&base.join("outside/SECRET")), above.join("AGENTS.md"))
            .unwrap();
        std::os::unix::fs::symlink(canon(&base.join("outside/skills")), root.join(".pi/skills"))
            .unwrap();

        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["ok:legit"], "only the in-root symlink");
        let escapes: Vec<PathBuf> = found
            .skipped
            .iter()
            .filter(|s| s.reason == SkipReason::EscapesRoot)
            .map(|s| s.path.clone())
            .collect();
        assert_eq!(
            escapes,
            [
                root.join("AGENTS.md"),
                root.join(".pi/skills"),
                above.join("AGENTS.md"),
            ],
            "in discovery order: the root's entries, then the ancestor's"
        );
        assert_eq!(found.skipped_by_reason[&SkipReason::EscapesRoot], 3);
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(
            !rendered.text.contains("TOP SECRET") && !rendered.text.contains("LEAKED"),
            "{}",
            rendered.text
        );
        assert!(rendered.text.contains(&format!(
            "skipped: {} (escapes_root)\n",
            root.join("AGENTS.md").display()
        )));
    }

    /// A relative link is judged by where its canonical target lies, never
    /// by its text: `app/AGENTS.md -> ../app/docs/AGENTS.md` climbs with `..`
    /// but lands back inside `app`, the discovery directory it was found
    /// under, so it is followed (and so is a skill link written the same
    /// way); `app/AGENTS.md -> ../AGENTS.md` lands in the parent, a different
    /// discovery directory, so it is `escapes_root` — and the parent's own
    /// file is still injected when the walk reaches that directory.
    #[test]
    fn a_relative_symlink_is_judged_by_its_canonical_target_not_by_its_text() {
        let base = tree("relative-link");
        let repo = base.join("repo");
        let app = repo.join("app");
        std::fs::create_dir_all(repo.join(".git")).unwrap();
        write(&app.join("docs/AGENTS.md"), b"in-dir");
        write(&app.join("real/TEXT.md"), b"in-dir skill");
        std::fs::create_dir_all(app.join(".agents/skills/s")).unwrap();
        std::os::unix::fs::symlink(
            "../../../real/TEXT.md",
            app.join(".agents/skills/s/SKILL.md"),
        )
        .unwrap();
        std::os::unix::fs::symlink("../app/docs/AGENTS.md", app.join("AGENTS.md")).unwrap();
        let root = canon(&app);
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:in-dir", "s:in-dir skill"]);
        assert!(found.skipped.is_empty(), "{:?}", found.skipped);
        assert_eq!(
            found.entries[0].path,
            root.join("AGENTS.md"),
            "attributed by its own path"
        );

        write(&repo.join("AGENTS.md"), b"parent");
        std::fs::remove_file(app.join("AGENTS.md")).unwrap();
        std::os::unix::fs::symlink("../AGENTS.md", app.join("AGENTS.md")).unwrap();
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            labels(&found),
            ["s:in-dir skill", "AGENTS.md:parent"],
            "the parent's file comes from the parent, in discovery order"
        );
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: root.join("AGENTS.md"),
                reason: SkipReason::EscapesRoot,
            }]
        );
    }

    /// The check-then-use race on a file: the candidate symlink is swapped to
    /// point out of the tree after its target was validated and before the
    /// read — the bytes injected are still the validated target's, never the
    /// swapped link's.
    #[test]
    fn a_candidate_swapped_after_validation_is_read_from_its_canonical_target() {
        let base = tree("swap-file");
        let root = base.join("root");
        std::fs::create_dir_all(root.join(".agents/skills/s")).unwrap();
        write(&root.join("real/TEXT.md"), b"validated target");
        write(&base.join("outside/SECRET"), b"SWAPPED SECRET");
        let link = root.join(".agents/skills/s/SKILL.md");
        std::os::unix::fs::symlink(root.join("real/TEXT.md"), &link).unwrap();
        let expected = canon(&root.join("real/TEXT.md"));
        let secret = canon(&base.join("outside/SECRET"));
        let _hook = {
            let (link, secret, expected) = (link.clone(), secret.clone(), expected.clone());
            CanonicalHook::install(move |canonical| {
                if canonical == expected {
                    std::fs::remove_file(&link).unwrap();
                    std::os::unix::fs::symlink(&secret, &link).unwrap();
                }
            })
        };
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            std::fs::canonicalize(&link).unwrap(),
            secret,
            "the swap really happened before the read"
        );
        assert_eq!(labels(&found), ["s:validated target"]);
        assert!(found.skipped.is_empty(), "{:?}", found.skipped);
        assert_eq!(
            found.entries[0].path,
            canon(&root).join(".agents/skills/s/SKILL.md")
        );
    }

    /// The check-then-use race on a validated path: the candidate — here a
    /// regular file whose canonical path is itself — is replaced by a symlink
    /// out of the tree after validation and before the open. The open follows
    /// the swapped link, the handle's own path (resolved through
    /// `/proc/self/fd`) betrays it, and the file is `escapes_root`: its bytes
    /// reach neither the entries, the render nor the marker.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_candidate_swapped_to_an_out_of_tree_symlink_after_validation_is_never_read() {
        let base = tree("swap-out");
        let root = base.join("root");
        std::fs::create_dir_all(root.join(".agents")).unwrap();
        write(&root.join("AGENTS.md"), b"validated target");
        write(&base.join("outside/SECRET"), b"SWAPPED SECRET");
        skills(&root, ".agents", "ok", "ok");
        let candidate = root.join("AGENTS.md");
        let expected = canon(&candidate);
        let secret = canon(&base.join("outside/SECRET"));
        let _hook = CanonicalHook::install({
            let (candidate, secret, expected) = (candidate.clone(), secret.clone(), expected);
            move |canonical| {
                if canonical == expected {
                    std::fs::remove_file(&candidate).unwrap();
                    std::os::unix::fs::symlink(&secret, &candidate).unwrap();
                }
            }
        });
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            std::fs::canonicalize(&candidate).unwrap(),
            secret,
            "the swap really happened before the open"
        );
        assert_eq!(labels(&found), ["ok:ok"], "the swapped file is no entry");
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: candidate.clone(),
                reason: SkipReason::EscapesRoot,
            }]
        );
        assert_eq!(found.skipped_total, 1);
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(
            !rendered.text.contains("SWAPPED SECRET")
                && !rendered.text.contains("validated target"),
            "{}",
            rendered.text
        );
        assert!(!rendered.marker.to_string().contains("SWAPPED SECRET"));
        assert_eq!(
            rendered.marker["skipped"][0]["reason"],
            json!("escapes_root")
        );
    }

    /// The same race on a validated path whose parent directory is swapped:
    /// `real/` is replaced by a symlink out of the tree after validation, so
    /// the open of `real/TEXT.md` lands outside — the handle's own path says
    /// so and nothing is read.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_candidate_whose_parent_is_swapped_out_of_the_tree_is_never_read() {
        let base = tree("swap-parent");
        let root = base.join("root");
        write(&root.join("real/TEXT.md"), b"validated target");
        write(&base.join("outside/TEXT.md"), b"SWAPPED SECRET");
        std::os::unix::fs::symlink(root.join("real/TEXT.md"), root.join("AGENTS.md")).unwrap();
        let expected = canon(&root.join("real/TEXT.md"));
        let secret_dir = canon(&base.join("outside"));
        let _hook = CanonicalHook::install({
            let (real, secret_dir, expected) = (root.join("real"), secret_dir, expected);
            move |canonical| {
                if canonical == expected {
                    std::fs::rename(&real, real.with_file_name("gone")).unwrap();
                    std::os::unix::fs::symlink(&secret_dir, &real).unwrap();
                }
            }
        });
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert!(found.entries.is_empty(), "{:?}", labels(&found));
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: root.join("AGENTS.md"),
                reason: SkipReason::EscapesRoot,
            }]
        );
    }

    /// The same race on the discovery directory itself: after the root's
    /// `AGENTS.md` was validated, the root directory is renamed away and a
    /// symlink to a directory outside the tree is put in its place, so the
    /// open lands on that directory's `AGENTS.md`. The containment of the
    /// handle is decided against the discovery directory the walk started
    /// from — the one already canonicalized, never re-resolved from a path
    /// the swap now controls — so the file is `escapes_root` and nothing is
    /// read. Re-resolving the directory would accept whatever the swapped
    /// path points at.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_discovery_directory_swapped_out_of_the_tree_is_never_read_through() {
        let base = tree("swap-dir-root");
        let root = base.join("root");
        write(&root.join("AGENTS.md"), b"validated target");
        write(&base.join("outside/AGENTS.md"), b"SWAPPED SECRET");
        let root = canon(&root);
        let candidate = root.join("AGENTS.md");
        let expected = candidate.clone();
        let outside = canon(&base.join("outside"));
        let _hook = CanonicalHook::install({
            let (root, outside, expected) = (root.clone(), outside.clone(), expected);
            move |canonical| {
                if canonical == expected {
                    std::fs::rename(&root, root.with_file_name("root-moved")).unwrap();
                    std::os::unix::fs::symlink(&outside, &root).unwrap();
                }
            }
        });
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            std::fs::canonicalize(&root).unwrap(),
            outside,
            "the swap really happened before the open"
        );
        assert!(found.entries.is_empty(), "{:?}", labels(&found));
        let escapes: Vec<Skipped> = found
            .skipped
            .iter()
            .filter(|s| s.reason == SkipReason::EscapesRoot)
            .cloned()
            .collect();
        assert_eq!(
            escapes,
            vec![Skipped {
                path: candidate,
                reason: SkipReason::EscapesRoot,
            }]
        );
        assert!(
            found.skipped.iter().all(|s| !s.path.starts_with(&outside)),
            "no path of the swapped target is named: {:?}",
            found.skipped
        );
        let rendered = render(&found, Caps::default());
        assert!(
            rendered.is_none_or(
                |r| !r.text.contains("SWAPPED") && !r.marker.to_string().contains("SWAPPED")
            ),
            "no byte of the swapped target reaches the render or the marker"
        );
    }

    /// The check-then-use race on a skills directory: the validated target
    /// directory itself is renamed out of the tree and a symlink to a
    /// directory outside is left in its place after the validation and
    /// before the listing. The open follows the swapped path, and the
    /// handle's own path lies outside `dir`: the directory is `escapes_root`
    /// and no child is used — neither the swapped target's nor the validated
    /// one's.
    #[test]
    fn a_skills_directory_swapped_after_validation_is_never_listed() {
        let base = tree("swap-dir");
        let root = base.join("root");
        std::fs::create_dir_all(root.join(".agents")).unwrap();
        write(&root.join("real-skills/x/SKILL.md"), b"validated target");
        write(&base.join("outside/skills/x/SKILL.md"), b"SWAPPED SECRET");
        write(&root.join("AGENTS.md"), b"root");
        let link = root.join(".agents/skills");
        std::os::unix::fs::symlink(root.join("real-skills"), &link).unwrap();
        let expected = canon(&root.join("real-skills"));
        let secret = canon(&base.join("outside/skills"));
        let moved = base.join("moved");
        let _hook = {
            let (expected, secret, moved) = (expected.clone(), secret.clone(), moved.clone());
            CanonicalHook::install(move |canonical| {
                if canonical == expected {
                    std::fs::rename(canonical, &moved).unwrap();
                    std::os::unix::fs::symlink(&secret, canonical).unwrap();
                }
            })
        };
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            std::fs::canonicalize(&link).unwrap(),
            secret,
            "the swap really happened before the listing"
        );
        assert!(
            moved.join("x/SKILL.md").is_file(),
            "the validated target was moved away, not deleted"
        );
        assert_eq!(labels(&found), ["AGENTS.md:root"], "no child of either");
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: link,
                reason: SkipReason::EscapesRoot,
            }]
        );
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(
            !rendered.text.contains("SWAPPED SECRET")
                && !rendered.text.contains("validated target"),
            "{}",
            rendered.text
        );
        assert!(
            !rendered.marker.to_string().contains("x"),
            "no skill name either: {}",
            rendered.marker
        );
        assert!(rendered.text.contains("(escapes_root)"));
    }

    /// The other side of the same race: only the link is swapped to point out
    /// of the tree after the target was validated, and the target itself is
    /// untouched — so the handle opened on the canonical target is the
    /// validated directory inside `dir` and is listed. The bytes injected are
    /// the validated target's, never the swapped link's, and nothing is an
    /// escape: a directory is judged by its handle, exactly as a file is.
    #[test]
    fn a_skills_directory_whose_link_is_swapped_is_listed_from_its_validated_target() {
        let base = tree("swap-dir-link");
        let root = base.join("root");
        std::fs::create_dir_all(root.join(".agents")).unwrap();
        write(&root.join("real-skills/x/SKILL.md"), b"validated target");
        write(&base.join("outside/skills/y/SKILL.md"), b"SWAPPED SECRET");
        write(&root.join("AGENTS.md"), b"root");
        let link = root.join(".agents/skills");
        std::os::unix::fs::symlink(root.join("real-skills"), &link).unwrap();
        let expected = canon(&root.join("real-skills"));
        let secret = canon(&base.join("outside/skills"));
        let _hook = {
            let (link, secret, expected) = (link.clone(), secret.clone(), expected.clone());
            CanonicalHook::install(move |canonical| {
                if canonical == expected {
                    std::fs::remove_file(&link).unwrap();
                    std::os::unix::fs::symlink(&secret, &link).unwrap();
                }
            })
        };
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(
            std::fs::canonicalize(&link).unwrap(),
            secret,
            "the swap really happened before the listing"
        );
        assert_eq!(labels(&found), ["AGENTS.md:root", "x:validated target"]);
        assert!(found.skipped.is_empty(), "{:?}", found.skipped);
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(
            !rendered.text.contains("SWAPPED SECRET"),
            "{}",
            rendered.text
        );
        let names: Vec<&str> = rendered.marker["entries"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| e["name"].as_str())
            .collect();
        assert_eq!(names, ["x"], "the validated skill only");
    }

    /// A FIFO swapped into a validated candidate's place after the
    /// validation is opened non-blocking and refused as `io`: it never holds
    /// the discovery hostage (a blocking open would hang the walk forever).
    /// The hook is thread-local, so the walk runs on the thread it is
    /// installed on, bounded by a timeout.
    #[test]
    fn a_candidate_swapped_to_a_fifo_after_validation_is_refused_not_blocked() {
        use std::os::unix::ffi::OsStrExt;

        let base = tree("swap-fifo");
        let root = base.join("root");
        write(&root.join("AGENTS.md"), b"root");
        let candidate = skills(&root, ".agents", "x", "validated");
        let expected = canon(&candidate);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _hook = CanonicalHook::install(move |canonical| {
                if canonical == expected {
                    std::fs::remove_file(canonical).unwrap();
                    let path = std::ffi::CString::new(canonical.as_os_str().as_bytes()).unwrap();
                    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o644) }, 0);
                }
            });
            let found = discover(&plan(Some(&root), None, Caps::default()));
            tx.send(found).unwrap();
        });
        let found = rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("a FIFO must not block the discovery")
            .unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:root"]);
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: candidate,
                reason: SkipReason::Io,
            }]
        );
    }

    /// A skills directory whose link disappears after its target was
    /// validated is listed from the handle opened on that target: the
    /// listing never depends on the path resolving again, so a failure to
    /// re-resolve it is neither an escape nor a skip — before, the vanished
    /// link was swallowed as `escapes_root` and the validated skills were
    /// silently withheld.
    #[test]
    fn a_skills_directory_whose_link_vanishes_after_validation_is_listed_from_its_handle() {
        let base = tree("vanish-link");
        let root = base.join("root");
        std::fs::create_dir_all(root.join(".agents")).unwrap();
        write(&root.join("real-skills/x/SKILL.md"), b"validated");
        write(&root.join("AGENTS.md"), b"root");
        let link = root.join(".agents/skills");
        std::os::unix::fs::symlink(root.join("real-skills"), &link).unwrap();
        let expected = canon(&root.join("real-skills"));
        let _hook = {
            let link = link.clone();
            CanonicalHook::install(move |canonical| {
                if canonical == expected {
                    std::fs::remove_file(&link).unwrap();
                }
            })
        };
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert!(link.symlink_metadata().is_err(), "the link is really gone");
        assert_eq!(labels(&found), ["AGENTS.md:root", "x:validated"]);
        assert!(found.skipped.is_empty() && found.shadowed.is_empty());
    }

    /// A ceiling cut renders `truncated` whatever the caps did, and the
    /// trailer names its reason from the exact per-reason counts. The sixteen
    /// unreadable skills are reached — opened and read — so they spend that
    /// much of the entry ceiling: the entries stop `MARKER_LIST_MAX` short of
    /// `MAX_ENTRIES` and the ceiling names the rest. The unreadable skips
    /// fill the capped list, so the entry-ceiling skips behind them are not
    /// named as lines — the remainder line still says `entry_ceiling`.
    /// Without a ceiling cut other skips leave `truncated` false.
    #[test]
    fn an_entry_ceiling_cut_renders_truncated_and_names_its_reason() {
        let root = tree("ceiling-truncated");
        for i in 0..MARKER_LIST_MAX {
            write(
                &root.join(format!(".agents/skills/a{i:02}/SKILL.md")),
                &[0xff],
            );
        }
        for i in 0..(MAX_ENTRIES + 7) {
            skills(&root, ".agents", &format!("s{i:03}"), "x");
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(found.entries.len(), MAX_ENTRIES - MARKER_LIST_MAX);
        assert_eq!(found.skipped.len(), MARKER_LIST_MAX);
        assert!(
            found
                .skipped
                .iter()
                .all(|s| s.reason == SkipReason::NotUtf8),
            "the capped list holds only the earlier skips: {:?}",
            found.skipped
        );
        assert_eq!(
            found.skipped_by_reason,
            [
                (SkipReason::NotUtf8, MARKER_LIST_MAX),
                (SkipReason::EntryCeiling, MARKER_LIST_MAX + 7),
            ]
            .into_iter()
            .collect()
        );
        assert!(found.ceiling_hit());
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(
            rendered.truncated,
            "a ceiling cut is a truncation even though no cap cut a byte"
        );
        assert_eq!(rendered.marker["truncated"], json!(true));
        assert!(
            rendered.text.contains("(not_utf8)") && !rendered.text.contains("(entry_ceiling)\n"),
            "{}",
            rendered.text
        );
        assert!(
            rendered.text.contains(&format!(
                "skipped: ... {} more not listed\nskipped not listed by reason: entry_ceiling={}\n",
                MARKER_LIST_MAX + 7,
                MARKER_LIST_MAX + 7
            )),
            "{}",
            rendered.text
        );

        let quiet = tree("ceiling-truncated-quiet");
        write(&quiet.join(".agents/skills/a/SKILL.md"), &[0xff]);
        skills(&quiet, ".agents", "b", "fine");
        let found = discover(&plan(Some(&quiet), None, Caps::default())).unwrap();
        assert!(!found.ceiling_hit());
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(!rendered.truncated, "a read failure is a skip, not a cut");
        assert!(
            !rendered.text.contains("not listed by reason"),
            "{}",
            rendered.text
        );
    }

    /// A deliberately non-sorted creation order: the even names from the top
    /// down, then the odd ones from the bottom up — nothing like byte order,
    /// so a listing order that followed creation would keep the wrong names.
    fn unsorted(count: usize) -> impl Iterator<Item = usize> {
        (0..count)
            .rev()
            .filter(|i| i % 2 == 0)
            .chain((0..count).filter(|i| i % 2 == 1))
    }

    /// A skills directory with more children than the shared scan budget
    /// contributes nothing at all: the scan stops at `MAX_SKILL_SCAN` children
    /// without reaching the directory's end, so its partially retained names
    /// are discarded — the ten real skills, the byte-order smallest, are not
    /// injected whatever the creation order — and it is one `entry_ceiling`
    /// skip naming the directory, counting exactly the children read. The
    /// render is truncated.
    #[test]
    fn a_skills_directory_over_the_scan_budget_contributes_nothing() {
        let root = canon(&tree("scan-bound"));
        write(&root.join("AGENTS.md"), b"root");
        let skills_dir = root.join(".agents/skills");
        let total = MAX_SKILL_SCAN + 100;
        for i in unsorted(total) {
            if i < 10 {
                skills(&root, ".agents", &format!("s{i:05}"), "LEAKED");
            } else {
                std::fs::create_dir_all(skills_dir.join(format!("s{i:05}"))).unwrap();
            }
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:root"], "no skill of it");
        assert_eq!(
            found.skipped,
            vec![Skipped {
                path: skills_dir,
                reason: SkipReason::EntryCeiling,
            }],
            "exactly one record, naming the directory"
        );
        assert_eq!(
            found.skipped_by_reason,
            [(SkipReason::EntryCeiling, MAX_SKILL_SCAN)]
                .into_iter()
                .collect(),
            "exactly the children read, never the 100 past the budget"
        );
        assert_eq!(found.skipped_total, MAX_SKILL_SCAN);
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(rendered.truncated);
        assert!(!rendered.text.contains("LEAKED"), "{}", rendered.text);
        assert_eq!(rendered.marker["counts"]["skipped"], json!(MAX_SKILL_SCAN));
    }

    /// A skills directory with more children than the candidate budget but
    /// fewer than the scan budget is scanned to its end and retains exactly
    /// the byte-order-smallest names, whatever the creation order: with every
    /// child a real skill the entries are the first `MAX_ENTRIES` names and
    /// the file-level ceiling names the next ones; with only the largest 50
    /// real, nothing is injected and exactly those 50 are the dropped count.
    #[test]
    fn the_smallest_names_are_retained_whatever_the_listing_order() {
        let root = canon(&tree("scan-order-full"));
        let total = MAX_SKILL_CANDIDATES + 50;
        for i in unsorted(total) {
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
        assert_eq!(names, first, "byte order, not creation or listing order");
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
        let next: Vec<String> = (MAX_ENTRIES..MAX_ENTRIES + MARKER_LIST_MAX)
            .map(|i| format!("s{i:04}"))
            .collect();
        assert_eq!(ceiling, next);
        let dropped = total - MAX_SKILL_CANDIDATES;
        assert_eq!(
            found.skipped_by_reason[&SkipReason::EntryCeiling],
            MAX_SKILL_CANDIDATES - MAX_ENTRIES + dropped
        );

        let root = canon(&tree("scan-order-tail"));
        for i in unsorted(total) {
            let name = format!("s{i:04}");
            if i >= MAX_SKILL_CANDIDATES {
                skills(&root, ".agents", &name, "leaked");
            } else {
                std::fs::create_dir_all(root.join(".agents/skills").join(name)).unwrap();
            }
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert!(found.entries.is_empty(), "{:?}", labels(&found));
        assert_eq!(found.skipped_by_reason[&SkipReason::EntryCeiling], dropped);
        assert_eq!(
            found.skipped.len(),
            1,
            "one record naming the directory: {:?}",
            found.skipped
        );
    }

    /// The scan budget is shared by every skills directory of one discovery:
    /// along an ancestor chain with no repository boundary the root's skills
    /// directory keeps 1024 empty names and drops 476, the parent's is cut by
    /// the remaining scan before its end (discarded: 2596 names dropped) and
    /// the grandparent's — ten real skills — is never listed at all once the
    /// budget is spent (one skip naming it). The children read sum to exactly
    /// `MAX_SKILL_SCAN` and not one of the later skills is injected.
    #[test]
    fn the_scan_budget_is_shared_along_the_ancestor_chain() {
        let base = tree("scan-chain");
        let grandparent = base.join("a");
        let parent = grandparent.join("b");
        let root = parent.join("c");
        std::fs::create_dir_all(root.join(".agents/skills")).unwrap();
        write(&root.join("AGENTS.md"), b"root");
        let first = 1500;
        for i in 0..first {
            std::fs::create_dir_all(root.join(format!(".agents/skills/f{i:05}"))).unwrap();
        }
        for i in 0..3000 {
            std::fs::create_dir_all(parent.join(format!(".agents/skills/g{i:05}"))).unwrap();
        }
        for i in 0..10 {
            skills(&grandparent, ".agents", &format!("h{i:02}"), "LEAKED");
        }
        assert!(
            discovery_dirs(&root, None)[..3] == [root.clone(), parent.clone(), grandparent.clone()],
            "the chain is the first three discovery directories"
        );

        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:root"], "no skill of the chain");
        assert_eq!(
            found.skipped,
            [
                Skipped {
                    path: root.join(".agents/skills"),
                    reason: SkipReason::EntryCeiling,
                },
                Skipped {
                    path: parent.join(".agents/skills"),
                    reason: SkipReason::EntryCeiling,
                },
                Skipped {
                    path: grandparent.join(".agents/skills"),
                    reason: SkipReason::EntryCeiling,
                },
            ],
            "one record per cut directory, in discovery order"
        );
        let read_first = first;
        let read_second = MAX_SKILL_SCAN - read_first;
        assert_eq!(
            found.skipped_by_reason,
            [(
                SkipReason::EntryCeiling,
                (read_first - MAX_SKILL_CANDIDATES) + read_second + 1
            )]
            .into_iter()
            .collect(),
            "476 dropped by the candidate budget, {} discarded by the scan budget, \
             and ONE for the directory never listed (not its 10 children)",
            read_second
        );
        assert_eq!(
            found.skipped_total,
            (read_first - MAX_SKILL_CANDIDATES) + read_second + 1
        );
        assert_eq!(read_first + read_second, MAX_SKILL_SCAN);
        let rendered = render(&found, Caps::default()).unwrap();
        assert!(rendered.truncated);
        assert!(!rendered.text.contains("LEAKED"), "{}", rendered.text);
    }

    /// A cut directory counts every dropped name in both exact totals: the
    /// candidate budget drops the six largest of 1030 children and
    /// `skipped_total`, the per-reason count and the single marker record all
    /// agree — the three unreadable retained skills make the sum non-trivial.
    #[test]
    fn a_cut_directory_counts_every_dropped_name_in_both_totals() {
        let root = canon(&tree("count-dropped"));
        write(&root.join("AGENTS.md"), b"root");
        let skills_dir = root.join(".agents/skills");
        for i in 0..(MAX_SKILL_CANDIDATES + 6) {
            let name = format!("s{i:04}");
            match i {
                0..=2 => write(&skills_dir.join(&name).join(SKILL_FILE), &[0xff]),
                3..MAX_SKILL_CANDIDATES => {
                    std::fs::create_dir_all(skills_dir.join(&name)).unwrap();
                }
                _ => {
                    skills(&root, ".agents", &name, "leaked");
                }
            }
        }
        let found = discover(&plan(Some(&root), None, Caps::default())).unwrap();
        assert_eq!(labels(&found), ["AGENTS.md:root"]);
        let dropped = 6;
        assert_eq!(
            found.skipped_by_reason,
            [
                (SkipReason::NotUtf8, 3),
                (SkipReason::EntryCeiling, dropped),
            ]
            .into_iter()
            .collect()
        );
        assert_eq!(
            found.skipped_total,
            found.skipped_by_reason.values().sum::<usize>(),
            "the total is the sum of the reasons"
        );
        assert_eq!(found.skipped_total, 3 + dropped);
        let records = found
            .skipped
            .iter()
            .filter(|s| s.reason == SkipReason::EntryCeiling)
            .collect::<Vec<_>>();
        assert_eq!(
            records,
            [&Skipped {
                path: skills_dir,
                reason: SkipReason::EntryCeiling,
            }],
            "one marker record for the six dropped names"
        );
        let rendered = render(&found, Caps::default()).unwrap();
        assert_eq!(rendered.marker["counts"]["skipped"], json!(3 + dropped));
        assert!(rendered.truncated);
    }

    /// The candidate budget is shared by every skills directory of one
    /// discovery: once the root's `.agents/skills` retains
    /// `MAX_SKILL_CANDIDATES` candidates, a later directory — the root's
    /// `.pi/skills` and the user directory's `skills` — is cut at listing
    /// whatever it holds; each is one `entry_ceiling` skip naming it and no
    /// skill under either is ever opened.
    #[test]
    fn the_candidate_budget_is_shared_by_every_skills_directory() {
        let base = tree("budget-shared");
        let root = base.join("root");
        let home = base.join("home/.agents");
        for i in 0..MAX_SKILL_CANDIDATES {
            std::fs::create_dir_all(root.join(format!(".agents/skills/a{i:04}"))).unwrap();
        }
        for name in ["p0", "p1", "p2"] {
            skills(&root, ".pi", name, name);
        }
        for name in ["u0", "u1"] {
            skills(&home, "", name, name);
        }
        let found = discover(&plan(Some(&root), Some(&home), Caps::default())).unwrap();
        assert!(
            found.entries.is_empty(),
            "nothing from the two later directories: {:?}",
            labels(&found)
        );
        assert_eq!(
            found.skipped,
            vec![
                Skipped {
                    path: root.join(".pi/skills"),
                    reason: SkipReason::EntryCeiling,
                },
                Skipped {
                    path: home.join("skills"),
                    reason: SkipReason::EntryCeiling,
                },
            ]
        );
        assert_eq!(
            found.skipped_total, 5,
            "3 + 2 dropped, the records included"
        );
        assert_eq!(
            found.skipped_by_reason,
            [(SkipReason::EntryCeiling, 5)].into_iter().collect(),
            "every dropped name is under the reason too"
        );
        assert_eq!(
            found.skipped_total,
            found.skipped_by_reason.values().sum::<usize>()
        );

        let small = tree("budget-shared-small");
        let home = small.join("home/.agents");
        skills(&small, ".agents", "a", "a");
        skills(&small, ".pi", "p", "p");
        skills(&home, "", "u", "u");
        let found = discover(&plan(Some(&small), Some(&home), Caps::default())).unwrap();
        assert_eq!(
            labels(&found),
            ["a:a", "p:p", "u:u"],
            "a budget that is not spent cuts nothing"
        );
        assert!(found.skipped.is_empty());
    }

    /// A hostile root — long enough to be cut, made of bytes JSON escapes
    /// sixfold — with every entry and every trailer list carrying it: the
    /// framing (header, tag pairs, markers and trailer) is measured and kept
    /// within `MAX_FRAMING_BYTES` on the rendered bytes, the trailer lists
    /// shrink to fit rather than the render being refused, and the entries
    /// still stop where the framing budget runs out. The shape is chosen so
    /// that header plus a packed trailer overrun the reserve the old
    /// accounting assumed; several skill-name lengths are swept because the
    /// overrun depends on how whole blocks tile the entry budget.
    #[test]
    fn framing_stays_within_its_constant_under_a_hostile_root() {
        // The root: a 254-byte component and a second one, all bytes JSON
        // escapes sixfold; the entries' and trailer's paths are cut at
        // `MAX_PATH_BYTES` only where they exceed it.
        for (second, name_len) in [(95usize, 28usize), (95, 29), (96, 25), (96, 26), (96, 27)] {
            let base = tree("framing-hostile");
            let above = base.join("\u{1}".repeat(254));
            let root = above.join("\u{1}".repeat(second));
            std::fs::create_dir_all(&root).unwrap();
            let root = canon(&root);
            assert!(
                attr(&root).len() >= 4 * root.to_string_lossy().len(),
                "the root escapes several-fold: {} -> {}",
                root.to_string_lossy().len(),
                attr(&root).len()
            );
            let name =
                |prefix: &str, i: usize| format!("{prefix}{i:03}-{}", "n".repeat(name_len - 5));
            // The root's `.agents/skills` and `.pi/skills`: the latter
            // shadows the former, and its sixteen are reached — opened — so
            // they spend the rest of the entry ceiling. The ancestor
            // directory (its own discovery directory, reached next) overruns
            // the ceiling: every one of its skills is `entry_ceiling`.
            for i in 0..(MAX_ENTRIES - MARKER_LIST_MAX) {
                skills(&root, ".agents", &name("s", i), "x");
            }
            for i in 0..MARKER_LIST_MAX {
                skills(&root, ".pi", &name("s", i), "x");
            }
            for i in 0..(2 * MARKER_LIST_MAX) {
                skills(&above, ".agents", &name("t", i), "x");
            }
            let caps = Caps::default();
            let found = discover(&plan(Some(&root), None, caps)).unwrap();
            assert_eq!(
                found.entries.len(),
                MAX_ENTRIES - MARKER_LIST_MAX,
                "shape {second}/{name_len}"
            );
            assert_eq!(found.shadowed_total, MARKER_LIST_MAX);
            assert_eq!(
                found.skipped_by_reason,
                [(SkipReason::EntryCeiling, 2 * MARKER_LIST_MAX)]
                    .into_iter()
                    .collect(),
                "shape {second}/{name_len}"
            );
            let rendered = render(&found, caps).unwrap_or_else(|| {
                panic!("the trailer shrinks; nothing is refused ({second}/{name_len})")
            });
            let framing = rendered.text.len() as u64 - rendered.bytes;
            assert!(
                framing <= MAX_FRAMING_BYTES,
                "shape {second}/{name_len}: framing {framing} over {MAX_FRAMING_BYTES} (content {})",
                rendered.bytes
            );
            assert!(rendered.truncated);
            assert!(
                rendered.text.contains("omitted (framing budget spent): ")
                    && rendered.text.contains("truncated=true]")
                    && rendered.text.contains("skipped: ")
                    && rendered.text.contains("shadowed: "),
                "every list is still present, shorter"
            );
            assert!(
                rendered.bytes < caps.max_total_bytes,
                "the entries stopped at the framing budget, not the total cap"
            );
        }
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

    /// The worst interleaving of the restart window: a pending row sits on
    /// the inbox when the tree is walked and a drain consumes it before the
    /// admit — no unconsumed row remains, but the stream now carries an
    /// `input/admitted`. The inbox read alone would pass; the admission
    /// section reads the stream after the inbox and refuses, so no
    /// instructions row lands behind the prompt.
    #[tokio::test]
    async fn a_row_consumed_while_the_tree_was_walked_blocks_injection() {
        let root = tree("inject-consumed");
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
        let session = SessionId::new();
        let ctx = claimed_ctx(&store, session).await;
        store
            .admit(kian_core::model::InputRow {
                id: uuid::Uuid::new_v4(),
                session,
                payload: json!({"content": "hi"}),
                admitted_at: 1,
                eligible_at: 1,
                idempotency_key: None,
            })
            .await
            .expect("admit the pending row");
        assert_eq!(
            ctx.take_eligible_inputs().await.expect("take").len(),
            1,
            "a drain consumed the pending row while the tree was walked"
        );
        assert!(
            !store.has_unconsumed_inputs(session).await.expect("inbox"),
            "the inbox read alone would let the admit through"
        );
        let outcome = admit_if_fresh(
            &store,
            &engine,
            session,
            json!({"content": "injected", "instructions": {}}),
            instructions_inject_key(&session),
        )
        .await
        .expect("the section opens");
        assert!(
            matches!(outcome, FreshAdmit::NotFresh(_)),
            "the stream read refuses: the row would follow the prompt"
        );
        assert!(
            ctx.take_eligible_inputs().await.expect("take").is_empty(),
            "nothing landed"
        );
        let events = store.rebuild(session).await.expect("rebuild");
        assert_eq!(
            events
                .iter()
                .filter(|e| e.kind == EventKind::InputAdmitted)
                .count(),
            1,
            "the prompt alone"
        );
        store.close().await;
    }

    /// A submit racing the injection either wins the admission section — and
    /// the section then sees the row and injects nothing — or waits on it and
    /// lands after. Whichever way each race goes, an instructions row is
    /// never behind a prompt in the order the drain takes rows.
    #[tokio::test]
    async fn a_submit_racing_the_injection_never_lands_ahead_of_the_instructions_row() {
        let root = tree("inject-race");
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
        let plan = Arc::new(plan(Some(&root), None, Caps::default()));
        let mut injected_sessions = 0usize;
        for round in 0..16 {
            let session = SessionId::new();
            let _ctx = claimed_ctx(&store, session).await;
            let inject = tokio::spawn({
                let store = store.clone();
                let engine = engine.clone();
                let plan = plan.clone();
                async move {
                    inject_instructions(Some(&plan), &store, &engine, session, None).await;
                }
            });
            // Half the rounds let the injection reach its section first;
            // half submit while the tree is still being walked.
            if round % 2 == 0 {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            // The same admission section `Engine::admit` writes through
            // (the wake is beside the point: it is the row that orders).
            for i in 0..6 {
                store
                    .admit(kian_core::model::InputRow {
                        id: uuid::Uuid::new_v4(),
                        session,
                        payload: json!({"content": format!("hi {i}")}),
                        admitted_at: engine.now_ms(),
                        eligible_at: engine.now_ms(),
                        idempotency_key: None,
                    })
                    .await
                    .expect("racing submit");
                tokio::task::yield_now().await;
            }
            inject.await.expect("injection task");
            let rows = store
                .eligible_inputs(session, engine.now_ms())
                .await
                .expect("eligible");
            let instructions: Vec<usize> = rows
                .iter()
                .enumerate()
                .filter(|(_, row)| row.payload.get("instructions").is_some())
                .map(|(i, _)| i)
                .collect();
            assert!(
                instructions.iter().all(|position| *position == 0),
                "an instructions row is first in the drain's order, never behind a prompt: \
                 {instructions:?} of {} rows",
                rows.len()
            );
            injected_sessions += usize::from(!instructions.is_empty());
        }
        assert!(
            injected_sessions > 0,
            "the race must have let at least one injection through to mean anything"
        );
        store.close().await;
    }
}
