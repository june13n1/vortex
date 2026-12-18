use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use axum::extract::Json;
use axum::http::HeaderMap;
use axum::response::Html;
use axum::routing::{get, post};
use axum::Router;
use serde_json::Value;
use tokio::net::TcpListener;
use url::Url;
use vortex_core::{PluginContext, PluginError, PluginResult, PluginRunner};
use vortex_plugin_host::{match_domain, JsPluginHost, MatchRank, SandboxConfig};

async fn spawn_mock_server() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind local test server");
    let addr = listener.local_addr().expect("local addr");
    let base_url = format!("http://127.0.0.1:{}", addr.port());
    let download_url = format!("{base_url}/files/archive.zip");

    let app = Router::new()
        .route(
            "/download",
            get({
                let download_url = download_url.clone();
                move |headers: HeaderMap| {
                    let custom_header = headers
                        .get("x-vortex-test")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("none")
                        .to_string();
                    async move {
                        Html(format!(
                            r#"<!DOCTYPE html>
<html>
  <head><title>Download Page</title></head>
  <body data-test="{custom_header}">
    <a class="btn" href="{download_url}">Download archive.zip</a>
  </body>
</html>"#
                        ))
                    }
                }
            }),
        )
        .route(
            "/api/token",
            post(|headers: HeaderMap, Json(payload): Json<Value>| async move {
                let auth = headers
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let item = payload
                    .get("item")
                    .and_then(|v| v.as_str())
                    .unwrap_or("unknown");
                Json(serde_json::json!({
                    "ok": true,
                    "auth": auth,
                    "item": item,
                    "url": format!("http://127.0.0.1/generated/{item}.tar.gz")
                }))
            }),
        );

    let handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve axum app");
    });

    (base_url, handle)
}

#[tokio::test]
async fn example_direct_http_plugin_loads_routes_and_resolves() {
    let (base_url, server_handle) = spawn_mock_server().await;

    let examples_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("plugins")
        .join("examples");

    let host = JsPluginHost::new().expect("create JsPluginHost");
    let loaded = host
        .load_dir(&examples_dir)
        .await
        .expect("load examples directory");
    assert!(
        loaded.iter().any(|p| p.id == "direct_http"),
        "expected direct_http plugin to be loaded, got: {loaded:?}"
    );

    let plugins = host.list_plugins().await.expect("list_plugins");
    assert_eq!(plugins.len(), 1);
    assert_eq!(plugins[0].id, "direct_http");

    // Exact domain, subdomain, IPv4, and unsupported domain checks
    assert_eq!(
        host.can_handle(&Url::parse("https://example.com/file").unwrap())
            .await
            .unwrap(),
        Some("direct_http".to_string())
    );
    assert_eq!(
        host.can_handle(&Url::parse("https://dl.example.com/file").unwrap())
            .await
            .unwrap(),
        Some("direct_http".to_string())
    );
    assert_eq!(
        host.can_handle(&Url::parse("https://direct.local/page").unwrap())
            .await
            .unwrap(),
        Some("direct_http".to_string())
    );
    assert_eq!(
        host.can_handle(&Url::parse("https://unmatched.org/file").unwrap())
            .await
            .unwrap(),
        None
    );

    let page_url = Url::parse(&format!("{base_url}/download")).unwrap();
    assert_eq!(
        host.can_handle(&page_url).await.unwrap(),
        Some("direct_http".to_string())
    );

    let mut headers = HashMap::new();
    headers.insert("X-Vortex-Test".to_string(), "hello-sandbox".to_string());
    let ctx = PluginContext {
        headers,
        ..Default::default()
    };

    let result = host
        .resolve_url(&page_url, &ctx)
        .await
        .expect("resolve_url should succeed");

    match result {
        PluginResult::DirectDownload(file) => {
            assert_eq!(
                file.direct_url.as_str(),
                format!("{base_url}/files/archive.zip")
            );
            assert_eq!(file.file_name.as_deref(), Some("archive.zip"));
            assert!(file.resumable);
        }
        other => panic!("expected DirectDownload, got: {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test]
async fn http_post_and_regex_extract_work_in_sandbox() {
    let (base_url, server_handle) = spawn_mock_server().await;

    let script = r#"
        function pluginMeta() {
            return {
                id: "post_tester",
                name: "POST & Regex Tester",
                version: "1.0.0",
                supported_domains: ["127.0.0.1"]
            };
        }

        function resolve(url, context) {
            const noMatch = regex_extract("abcdef", "(\\d+)");
            if (noMatch !== null) {
                throw new Error("expected null for unmatched regex");
            }

            const resp = http_post(
                url,
                JSON.stringify({ item: "bundle" }),
                { "Content-Type": "application/json", "X-Api-Key": "secret-123" }
            );
            if (resp.status !== 200) {
                throw new Error("unexpected status: " + resp.status);
            }

            const parsed = JSON.parse(resp.body);
            if (!parsed.ok || parsed.auth !== "secret-123") {
                throw new Error("unexpected response payload: " + resp.body);
            }

            const extracted = regex_extract(parsed.url, "/generated/([^/]+)$");
            if (!extracted || extracted[1] !== "bundle.tar.gz") {
                throw new Error("regex_extract failed to capture filename");
            }

            return {
                kind: "direct_download",
                data: {
                    direct_url: parsed.url,
                    file_name: extracted[1]
                }
            };
        }
    "#;

    let host = JsPluginHost::new().expect("create JsPluginHost");
    host.load_script("post_tester.js", script)
        .await
        .expect("load post_tester");

    let api_url = Url::parse(&format!("{base_url}/api/token")).unwrap();
    let result = host
        .resolve_url(&api_url, &PluginContext::default())
        .await
        .expect("resolve via http_post");

    match result {
        PluginResult::DirectDownload(file) => {
            assert_eq!(file.direct_url.as_str(), "http://127.0.0.1/generated/bundle.tar.gz");
            assert_eq!(file.file_name.as_deref(), Some("bundle.tar.gz"));
        }
        other => panic!("expected DirectDownload, got: {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test]
async fn sandbox_blocks_disallowed_schemes_and_dangerous_globals() {
    let host = JsPluginHost::new().expect("create JsPluginHost");

    // 1. Verify no `std`, `os`, `require`, `process`, or `fs` globals exist.
    let globals_check_script = r#"
        const PLUGIN_META = {
            id: "sandbox_globals",
            name: "Sandbox Globals Check",
            version: "0.1.0",
            supported_domains: ["sandbox.test"]
        };

        function resolve(url, context) {
            if (typeof std !== "undefined") throw new Error("std should be undefined");
            if (typeof os !== "undefined") throw new Error("os should be undefined");
            if (typeof require !== "undefined") throw new Error("require should be undefined");
            if (typeof process !== "undefined") throw new Error("process should be undefined");
            if (typeof fs !== "undefined") throw new Error("fs should be undefined");
            if (typeof http_get !== "function") throw new Error("http_get should be function");
            if (typeof http_post !== "function") throw new Error("http_post should be function");
            if (typeof regex_extract !== "function") throw new Error("regex_extract should be function");
            if (typeof log !== "function") throw new Error("log should be function");

            return {
                kind: "unavailable",
                data: { reason: "globals verified" }
            };
        }
    "#;

    host.load_script("sandbox_globals.js", globals_check_script)
        .await
        .expect("load sandbox_globals");

    let res = host
        .resolve_url(
            &Url::parse("https://sandbox.test/check").unwrap(),
            &PluginContext::default(),
        )
        .await
        .expect("globals check should pass");
    assert_eq!(
        res,
        PluginResult::Unavailable {
            reason: "globals verified".to_string()
        }
    );

    // 2. Verify `http_get("file:///etc/passwd")` is rejected.
    let file_scheme_script = r#"
        const PLUGIN_META = {
            id: "file_probe",
            name: "File Scheme Probe",
            version: "0.1.0",
            supported_domains: ["probe.test"]
        };

        function resolve(url, context) {
            return http_get("file:///etc/passwd");
        }
    "#;
    host.load_script("file_probe.js", file_scheme_script)
        .await
        .expect("load file_probe");

    let err = host
        .resolve_url(
            &Url::parse("https://probe.test/x").unwrap(),
            &PluginContext::default(),
        )
        .await
        .expect_err("file:// scheme must be rejected");
    match err {
        PluginError::ExecutionFailed(msg) => {
            assert!(
                msg.contains("disallowed URL scheme") || msg.contains("http"),
                "unexpected error message: {msg}"
            );
        }
        other => panic!("expected ExecutionFailed, got: {other:?}"),
    }

    // 3. Verify `http_post("ftp://example.com/upload")` is rejected.
    let ftp_scheme_script = r#"
        const PLUGIN_META = {
            id: "ftp_probe",
            name: "FTP Scheme Probe",
            version: "0.1.0",
            supported_domains: ["ftpprobe.test"]
        };

        function resolve(url, context) {
            return http_post("ftp://example.com/upload", "data");
        }
    "#;
    host.load_script("ftp_probe.js", ftp_scheme_script)
        .await
        .expect("load ftp_probe");

    let err = host
        .resolve_url(
            &Url::parse("https://ftpprobe.test/x").unwrap(),
            &PluginContext::default(),
        )
        .await
        .expect_err("ftp:// scheme must be rejected");
    assert!(matches!(err, PluginError::ExecutionFailed(_)));
}

#[tokio::test]
async fn sandbox_enforces_execution_timeout_and_domain_priority() {
    let config = SandboxConfig {
        default_timeout: Duration::from_millis(150),
        ..Default::default()
    };
    let host = JsPluginHost::with_config(config).expect("create JsPluginHost");

    let infinite_loop_script = r#"
        const PLUGIN_META = {
            id: "looper",
            name: "Infinite Loop Plugin",
            version: "0.1.0",
            supported_domains: ["*"]
        };

        function resolve(url, context) {
            while (true) {}
        }
    "#;
    host.load_script("looper.js", infinite_loop_script)
        .await
        .expect("load looper");

    let err = host
        .resolve_url(
            &Url::parse("https://anything.test/123").unwrap(),
            &PluginContext::default(),
        )
        .await
        .expect_err("infinite loop should time out");
    assert!(
        matches!(err, PluginError::Timeout),
        "expected PluginError::Timeout, got: {err:?}"
    );

    // Exact match should outrank wildcard "*"
    let exact_script = r#"
        const PLUGIN_META = {
            id: "exact_site",
            name: "Exact Site",
            version: "0.1.0",
            supported_domains: ["specific.test"]
        };
        function resolve(url, context) {
            return { kind: "unavailable", data: { reason: "from exact" } };
        }
    "#;
    host.load_script("exact_site.js", exact_script)
        .await
        .expect("load exact_site");

    assert_eq!(
        host.can_handle(&Url::parse("https://specific.test/a").unwrap())
            .await
            .unwrap(),
        Some("exact_site".to_string())
    );
    assert_eq!(
        host.can_handle(&Url::parse("https://sub.specific.test/a").unwrap())
            .await
            .unwrap(),
        Some("exact_site".to_string())
    );
    assert_eq!(
        host.can_handle(&Url::parse("https://other.test/a").unwrap())
            .await
            .unwrap(),
        Some("looper".to_string())
    );

    // Verify `file://` URLs are never routed to plugins even with `"*"` wildcard.
    assert_eq!(
        host.can_handle(&Url::parse("file:///C:/secret.txt").unwrap())
            .await
            .unwrap(),
        None
    );

    assert_eq!(match_domain("example.com", "example.com"), Some(MatchRank::Exact));
    assert_eq!(
        match_domain("example.com", "dl.example.com"),
        Some(MatchRank::Subdomain)
    );
    assert_eq!(match_domain("example.com", "notexample.com"), None);
    assert_eq!(match_domain("*", "any.host"), Some(MatchRank::Wildcard));
}

#[tokio::test]
async fn load_dir_with_tempdir_loads_only_js_files() {
    let temp = tempfile::tempdir().expect("create tempdir");
    tokio::fs::write(
        temp.path().join("alpha.js"),
        r#"
        const PLUGIN_META = {
            id: "alpha",
            name: "Alpha",
            version: "0.1.0",
            supported_domains: ["alpha.example"]
        };
        function resolve(url) {
            return { kind: "unavailable", data: { reason: "alpha" } };
        }
        "#,
    )
    .await
    .unwrap();
    tokio::fs::write(temp.path().join("README.txt"), "not a plugin")
        .await
        .unwrap();

    let host = JsPluginHost::new().unwrap();
    let loaded = host.load_dir(temp.path()).await.unwrap();
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].id, "alpha");
}

#[tokio::test]
async fn load_dir_skips_invalid_plugins_instead_of_failing() {
    let temp = tempfile::tempdir().expect("create tempdir");
    tokio::fs::write(
        temp.path().join("good.js"),
        r#"
        const PLUGIN_META = {
            id: "good",
            name: "Good",
            version: "0.1.0",
            supported_domains: ["good.example"]
        };
        function resolve(url) {
            return { kind: "unavailable", data: { reason: "good" } };
        }
        "#,
    )
    .await
    .unwrap();
    // Syntax error, and a script with no PLUGIN_META: both must be skipped, not fatal.
    tokio::fs::write(temp.path().join("broken.js"), "const PLUGIN_META = {")
        .await
        .unwrap();
    tokio::fs::write(temp.path().join("nometa.js"), "function resolve(url) { return null; }")
        .await
        .unwrap();

    let host = JsPluginHost::new().unwrap();
    let loaded = host
        .load_dir(temp.path())
        .await
        .expect("one bad plugin must not abort loading the directory");
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].id, "good");
}

#[tokio::test]
async fn sandbox_enforces_memory_limit() {
    let config = SandboxConfig {
        memory_limit_bytes: 2 * 1024 * 1024, // 2 MiB
        default_timeout: Duration::from_secs(5),
        ..Default::default()
    };
    let host = JsPluginHost::with_config(config).expect("create JsPluginHost");

    let oom_script = r#"
        const PLUGIN_META = {
            id: "oom_probe",
            name: "OOM Probe",
            version: "0.1.0",
            supported_domains: ["oom.test"]
        };

        function resolve(url) {
            const chunks = [];
            while (true) {
                chunks.push("x".repeat(65536));
            }
        }
    "#;
    host.load_script("oom_probe.js", oom_script)
        .await
        .expect("load oom_probe");

    let err = host
        .resolve_url(
            &Url::parse("https://oom.test/x").unwrap(),
            &PluginContext::default(),
        )
        .await
        .expect_err("excessive allocation must fail");
    assert!(
        matches!(err, PluginError::ExecutionFailed(_)),
        "expected ExecutionFailed on OOM, got: {err:?}"
    );
}
