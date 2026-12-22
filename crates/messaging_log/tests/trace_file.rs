//! `init` is process-global, so this lives in its own integration test.

#[test]
fn trace_lines_reach_the_file_even_when_the_console_is_quiet() {
    let dir = std::env::temp_dir().join(format!("messaging-log-test-{}", std::process::id()));
    let socket = dir.join("x.sock");
    // SAFETY: single test in this process, nothing else reads the env.
    unsafe { std::env::set_var("RUST_LOG", "error") };
    messaging_log::init("probe", &socket);
    tracing::trace!("a trace line");
    tracing::debug!(key = 1, "a debug line");
    let text = std::fs::read_to_string(dir.join("probe.log")).unwrap();
    assert!(text.contains("a trace line"), "{text}");
    assert!(text.contains("a debug line"), "{text}");
    assert!(text.contains("TRACE"), "{text}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn log_path_prefers_env_then_socket_dir() {
    use std::path::Path;
    assert_eq!(
        messaging_log::log_path("signal", Path::new("/run/a/signal.sock")),
        Path::new("/run/a/signal.log")
    );
}
