//! The one git spawn helper (environment gotcha in AGENTS.md).
//!
//! A nested git inherits the caller's repository: git runs hooks with GIT_DIR
//! exported and takes that over -C. Every kernel and bundle spawn goes through
//! here.

use std::process::Command;

/// The environment variables git reads the target repository from. Git takes
/// them over `-C`, so a `kian` started under a hook — which exports `GIT_DIR`
/// and friends — would otherwise inspect, create and clean up worktrees in
/// that checkout instead of the repository it was asked about.
const GIT_REPOSITORY_ENV: &[&str] = &[
    "GIT_DIR",
    "GIT_WORK_TREE",
    "GIT_INDEX_FILE",
    "GIT_OBJECT_DIRECTORY",
    "GIT_ALTERNATE_OBJECT_DIRECTORIES",
    "GIT_COMMON_DIR",
    "GIT_NAMESPACE",
    "GIT_PREFIX",
    "GIT_QUARANTINE_PATH",
    "GIT_SHALLOW_FILE",
    "GIT_REPLACE_REF_BASE",
];

/// One `git` command with the inherited repository environment scrubbed. Every
/// spawn in this crate goes through here.
pub fn git_command() -> Command {
    let mut command = Command::new("git");
    for key in GIT_REPOSITORY_ENV {
        command.env_remove(key);
    }
    command
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn git_spawns_scrub_the_inherited_repository_environment() {
        let scrubbed: Vec<String> = git_command()
            .get_envs()
            .filter(|(_, value)| value.is_none())
            .map(|(key, _)| key.to_string_lossy().into_owned())
            .collect();
        for key in GIT_REPOSITORY_ENV {
            assert!(
                scrubbed.iter().any(|scrubbed| scrubbed == key),
                "{key} is not scrubbed: {scrubbed:?}"
            );
        }
    }
}
