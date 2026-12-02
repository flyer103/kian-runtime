//! `kiand` binary entry point: the endpoint daemon — `kian-endpoint` + a thin main.
//!
//! All behavior lives in [`kiand::run_argv`] so an out-of-tree host can host the
//! daemon without copying the wiring. The flag surface, config precedence and
//! lifecycle are documented there.

use std::process::ExitCode;

fn main() -> ExitCode {
    kiand::run_argv(std::env::args().skip(1).collect())
}
