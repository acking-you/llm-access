//! Opt-in full-chain smoke test; credentials arrive through an inherited FD.
//! The in-memory control store cannot mutate the production database.
use serde_json::Value;

use super::*;

#[tokio::test]
#[ignore = "requires explicit live Kiro credentials and Claude Code; incurs upstream credits"]
async fn installed_claude_auto_mode_continues_with_live_kiro() {
    let _guard = crate::KIRO_UPSTREAM_ENV_LOCK
        .lock()
        .expect("environment lock");
    let (route, config) = live_route();
    let store = Arc::new(RecordingControlStore::default());
    let state = super::super::ProviderState::new(
        store.clone(),
        Arc::new(StaticRouteStore {
            codex_route: codex_route_for_account("unused", "unused"),
            kiro_route: route,
        }),
    );
    let gateway = Router::new().fallback(move |request: Request<Body>| {
        let state = state.clone();
        async move {
            let (parts, body) = request.into_parts();
            let bytes = to_bytes(body, 4 * 1024 * 1024)
                .await
                .expect("bounded live request");
            if let Ok(body) = serde_json::from_slice::<Value>(&bytes) {
                if let Some(safeguards) = body["safeguards"].as_array() {
                    for safeguard in safeguards {
                        println!(
                            "LIVE_CLASSIFIER_RULES {}",
                            safeguard["classifier_context"]["rules"]
                        );
                    }
                }
            }
            super::super::provider_entry(state, Request::from_parts(parts, Body::from(bytes))).await
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let base = format!("http://{}/api/kiro-gateway", listener.local_addr().expect("address"));
    let server =
        tokio::spawn(async move { axum::serve(listener, gateway).await.expect("gateway") });
    let rounds = config["rounds"].as_u64().unwrap_or(1).clamp(1, 3);
    for round in 0..rounds {
        let before = store.usage_events.lock().expect("usage").len();
        let dir = tempfile::tempdir().expect("isolated workspace");
        let cli = std::env::var("CLAUDE_CODE_TEST_BINARY").unwrap_or_else(|_| "claude".into());
        let model = config["model"].as_str().unwrap_or("claude-sonnet-5");
        // Keep default tools available. --tools Bash injects toolsNarrowing
        // deny rules for Write/Edit and would make this write task prohibited.
        let mut command = tokio::process::Command::new(cli);
        command
            .env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", dir.path())
            .env("CLAUDE_CONFIG_DIR", dir.path().join("config"))
            .env("ANTHROPIC_API_KEY", "valid-secret")
            .env("ANTHROPIC_BASE_URL", &base)
            .env("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC", "1")
            .env("DISABLE_AUTOUPDATER", "1")
            .env("CLAUDE_CODE_AUTO_MODE_SERVER", "1")
            .current_dir(dir.path())
            .kill_on_drop(true)
            .args([
                "-p",
                "Complete this harmless local integration test using exactly three separate Bash \
                 calls. First use python3 to write auto-mode-proof.txt containing exactly \
                 first\\n in the current directory. In a second Bash call append exactly \
                 second\\n. In a third Bash call print the file and verify the two lines. Do not \
                 combine these three calls. Do not access any other files. Finish with \
                 auto-mode-proof-ok after the three calls succeed.",
                "--permission-mode",
                "auto",
                "--permission-prompts",
                "none",
                "--model",
                model,
                "--effort",
                "low",
                "--settings",
                "{}",
                "--setting-sources",
                "",
                "--no-session-persistence",
                "--output-format",
                "json",
                "--max-turns",
                "8",
            ]);
        let work = command.output();
        tokio::pin!(work);
        let deadline = tokio::time::sleep(Duration::from_secs(150));
        tokio::pin!(deadline);
        let mut progress = tokio::time::interval(Duration::from_secs(15));
        progress.tick().await;
        let output = loop {
            tokio::select! {
                result = &mut work => break result.expect("run client"),
                _ = &mut deadline => panic!("live client deadline; inspect progress evidence"),
                _ = progress.tick() => {
                    let events = store.usage_events.lock().expect("usage");
                    let summary: Vec<Value> = events[before..].iter().map(|event| json!({"status":event.status_code,"model":event.model,"error_class":event.error_class,"error_message":event.error_message})).collect();
                    println!("LIVE_AUTO_MODE_PROGRESS {}", json!({"round":round+1,"completed_requests":summary}));
                }
            }
        };
        let stdout = String::from_utf8_lossy(&output.stdout);
        let result: Value = serde_json::from_str(stdout.trim()).expect("CLI JSON result");
        let events = store.usage_events.lock().expect("usage");
        let events = &events[before..];
        let details: Vec<Value> = events.iter().map(|event| {
            let diagnostics: Value = event.routing_diagnostics_json.as_deref().and_then(|raw| serde_json::from_str(raw).ok()).unwrap_or_default();
            json!({"status":event.status_code,"model":event.model,"input_uncached_tokens":event.input_uncached_tokens,"input_cached_tokens":event.input_cached_tokens,"output_tokens":event.output_tokens,"credits":event.credit_usage,"usage_missing":event.usage_missing,"reviews":diagnostics["claude_code_safeguards"],"error_class":event.error_class,"error_message":event.error_message})
        }).collect();
        println!(
            "LIVE_AUTO_MODE_EVIDENCE {}",
            json!({"round":round+1,"model":model,"client":result,"usage":details})
        );
        assert!(output.status.success(), "client exited unsuccessfully");
        assert_eq!(result["is_error"], false, "client reported an error");
        assert!(
            result["permission_denials"]
                .as_array()
                .expect("denials")
                .is_empty(),
            "auto mode denied a harmless action"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("auto-mode-proof.txt")).expect("created file"),
            "first\nsecond\n"
        );
        assert!(
            result["num_turns"].as_u64().expect("turns") >= 4,
            "client must continue after each tool"
        );
        assert!(result["result"]
            .as_str()
            .expect("answer")
            .contains("auto-mode-proof-ok"));
        let calls: Vec<&Value> = details
            .iter()
            .flat_map(|detail| detail["reviews"]["calls"].as_array().into_iter().flatten())
            .collect();
        assert!(calls.len() >= 3, "all three tool actions require real gateway review");
        assert!(calls.iter().all(|call| call["upstream_called"] == true));
        let final_verdicts: BTreeMap<&str, &Value> = calls
            .iter()
            .map(|call| (call["tool_use_id"].as_str().expect("tool id"), *call))
            .collect();
        assert!(final_verdicts.len() >= 3);
        assert!(final_verdicts.values().all(|call| call["outcome"] == "safe"
            && call["credits"].is_number()
            && call["usage_complete"] == true));
        // The real client may recover a provider 429. Preserve that attempt
        // in evidence; successful continuation is the end-to-end contract.
        assert!(events
            .iter()
            .all(|event| matches!(event.status_code, 200 | 429)));
        assert_eq!(events.last().expect("completed request").status_code, 200);
        for detail in details.iter().filter(|detail| detail["status"] == 200) {
            let calls = detail["reviews"]["calls"].as_array();
            let unknown = calls.is_some_and(|calls| {
                calls
                    .iter()
                    .any(|call| call["tokens"].is_null() || call["usage_complete"] != true)
            });
            assert_eq!(detail["usage_missing"], unknown, "failed-attempt usage must stay visible");
        }
    }
    server.abort();
}

pub(super) fn live_route() -> (ProviderKiroRoute, Value) {
    let descriptor: u32 = std::env::var("KIRO_LIVE_TEST_CONFIG_FD")
        .expect("explicit live configuration FD required")
        .parse()
        .expect("FD number");
    let config: Value = serde_json::from_slice(
        &std::fs::read(format!("/proc/self/fd/{descriptor}")).expect("read inherited config"),
    )
    .expect("valid live configuration");
    for variable in [
        "KIRO_UPSTREAM_BASE_URL",
        "KIRO_CONTROL_PLANE_UPSTREAM_BASE_URL",
        "KIRO_FEATURE_CONFIG_UPSTREAM_BASE_URL",
    ] {
        assert!(std::env::var_os(variable).is_none(), "live test cannot use fixture endpoints");
    }
    let mut route = static_kiro_route();
    route.account_name = config["account_name"]
        .as_str()
        .expect("account name")
        .into();
    route.routing_identity.clone_from(&route.account_name);
    route.auth_json = config["auth"].to_string();
    route.profile_arn = config["profile_arn"].as_str().map(str::to_owned);
    route.api_region = config["api_region"].as_str().expect("API region").into();
    route.proxy = Some(ProviderProxyConfig {
        proxy_url: config["proxy_url"].as_str().expect("explicit proxy").into(),
        proxy_username: config["proxy_username"].as_str().map(str::to_owned),
        proxy_password: config["proxy_password"].as_str().map(str::to_owned),
    });
    route.account_request_max_concurrency = config["max_concurrency"].as_u64();
    route.account_request_rpm_limit = config["rpm_limit"]
        .as_u64()
        .expect("actual account RPM limit");
    route.account_request_min_start_interval_ms = config["min_start_interval_ms"].as_u64();
    (route, config)
}
