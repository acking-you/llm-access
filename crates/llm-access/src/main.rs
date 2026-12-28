//! llm-access executable.

use better_mimalloc_rs::MiMalloc;

const DEFAULT_LOG_FILTER: &str =
    "warn,llm_access=info,llm_access_core=info,llm_access_store=info,llm_access_kiro=info";

#[global_allocator]
static GLOBAL_MIMALLOC: MiMalloc = MiMalloc;

fn main() -> anyhow::Result<()> {
    llm_access::allocator::configure_process_allocator_for_low_rss();
    #[cfg(feature = "console")]
    match std::env::args_os()
        .nth(1)
        .as_deref()
        .and_then(std::ffi::OsStr::to_str)
    {
        Some("console") => return llm_access_console::run(),
        Some("--help" | "-h") => {
            println!(
                "Usage: llm-access <command> [options]\n\n  console [--port 19191]  Serve the \
                 embedded operator UI\n  init                    Initialize gateway storage\n  \
                 serve                   Start the gateway"
            );
            return Ok(());
        },
        _ => {},
    }
    let _log_guards = llm_access_support::runtime_logging::init_runtime_logging(
        "llm-access",
        DEFAULT_LOG_FILTER,
    )?;
    llm_access::run_from_env()
}
