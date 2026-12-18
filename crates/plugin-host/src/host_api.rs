//! Sandboxed Host API functions exposed to JavaScript plugins.
//!
//! Only four global functions are registered in the QuickJS context:
//! - `http_get(url, headers)`
//! - `http_post(url, body, headers)`
//! - `regex_extract(text, pattern)`
//! - `log(level, msg)`
//!
//! No filesystem, OS, process, or module-loading capabilities are exposed.

use std::str::FromStr;
use std::time::{Duration, Instant};

use regex::RegexBuilder;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::{Client, Method};
use rquickjs::function::Opt;
use rquickjs::{Array, Ctx, Exception, Function, Object, Value};
use tokio::runtime::Handle;
use url::Url;

/// Maximum response body size read into the JS sandbox (8 MiB).
pub const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

/// Maximum compiled regex size limit (1 MiB) to prevent ReDoS/memory abuse.
const MAX_REGEX_SIZE_BYTES: usize = 1024 * 1024;

/// Configuration and runtime handles passed into the JS Host API.
#[derive(Clone)]
pub struct HostApiConfig {
    pub plugin_id: String,
    pub http_client: Client,
    pub runtime_handle: Handle,
    pub deadline: Instant,
    pub http_timeout: Duration,
}

/// Validates that a URL is well-formed and uses strictly `http` or `https`.
pub fn validate_http_url(raw_url: &str) -> Result<Url, String> {
    let parsed = Url::parse(raw_url).map_err(|err| format!("invalid URL '{raw_url}': {err}"))?;
    match parsed.scheme() {
        "http" | "https" => {}
        scheme => {
            return Err(format!(
                "disallowed URL scheme '{scheme}': only 'http' and 'https' are permitted"
            ));
        }
    }
    if parsed.host_str().is_none() {
        return Err(format!("URL '{raw_url}' is missing a host"));
    }
    Ok(parsed)
}

/// Registers the restricted Host API globals (`http_get`, `http_post`, `regex_extract`, `log`).
pub fn register_host_api<'js>(ctx: &Ctx<'js>, config: HostApiConfig) -> rquickjs::Result<()> {
    let globals = ctx.globals();

    let get_cfg = config.clone();
    globals.set(
        "http_get",
        Function::new(
            ctx.clone(),
            move |ctx: Ctx<'js>, url: String, headers: Opt<Value<'js>>| {
                handle_http_get(&ctx, &get_cfg, &url, headers.0)
            },
        )?,
    )?;

    let post_cfg = config.clone();
    globals.set(
        "http_post",
        Function::new(
            ctx.clone(),
            move |ctx: Ctx<'js>, url: String, body: Opt<Value<'js>>, headers: Opt<Value<'js>>| {
                handle_http_post(&ctx, &post_cfg, &url, body.0, headers.0)
            },
        )?,
    )?;

    globals.set(
        "regex_extract",
        Function::new(
            ctx.clone(),
            |ctx: Ctx<'js>, text: String, pattern: String| {
                handle_regex_extract(&ctx, &text, &pattern)
            },
        )?,
    )?;

    let log_plugin_id = config.plugin_id;
    globals.set(
        "log",
        Function::new(ctx.clone(), move |level: String, msg: String| {
            handle_log(&log_plugin_id, &level, &msg);
        })?,
    )?;

    Ok(())
}

fn handle_http_get<'js>(
    ctx: &Ctx<'js>,
    config: &HostApiConfig,
    raw_url: &str,
    headers_val: Option<Value<'js>>,
) -> rquickjs::Result<Object<'js>> {
    let url = validate_http_url(raw_url)
        .map_err(|msg| Exception::throw_message(ctx, &msg))?;
    let headers = parse_headers(ctx, headers_val)?;
    execute_http_into_js(ctx, config, Method::GET, url, None, headers)
}

fn handle_http_post<'js>(
    ctx: &Ctx<'js>,
    config: &HostApiConfig,
    raw_url: &str,
    body_val: Option<Value<'js>>,
    headers_val: Option<Value<'js>>,
) -> rquickjs::Result<Object<'js>> {
    let url = validate_http_url(raw_url)
        .map_err(|msg| Exception::throw_message(ctx, &msg))?;
    let body = extract_request_body(ctx, body_val)?;
    let headers = parse_headers(ctx, headers_val)?;
    execute_http_into_js(ctx, config, Method::POST, url, body, headers)
}

fn extract_request_body<'js>(
    ctx: &Ctx<'js>,
    body_val: Option<Value<'js>>,
) -> rquickjs::Result<Option<String>> {
    let Some(val) = body_val else {
        return Ok(None);
    };
    if val.is_undefined() || val.is_null() {
        return Ok(None);
    }
    if let Some(s) = val.as_string() {
        return Ok(Some(s.to_string()?));
    }
    let stringified = ctx.json_stringify(val)?;
    stringified.map(|s| s.to_string()).transpose()
}

fn parse_headers<'js>(
    ctx: &Ctx<'js>,
    headers_val: Option<Value<'js>>,
) -> rquickjs::Result<HeaderMap> {
    let mut map = HeaderMap::new();
    let Some(val) = headers_val else {
        return Ok(map);
    };
    if val.is_undefined() || val.is_null() {
        return Ok(map);
    }
    let obj = val
        .into_object()
        .ok_or_else(|| Exception::throw_message(ctx, "headers argument must be an object"))?;

    for entry in obj.props::<String, Value<'js>>() {
        let (key, value) = entry?;
        if value.is_undefined() || value.is_null() {
            continue;
        }
        let value_str: String = if let Some(s) = value.as_string() {
            s.to_string()?
        } else {
            value
                .get::<rquickjs::convert::Coerced<String>>()
                .map(|c| c.0)
                .map_err(|_| {
                    Exception::throw_message(
                        ctx,
                        &format!("header '{key}' value must be convertible to string"),
                    )
                })?
        };

        let header_name = HeaderName::from_str(&key).map_err(|err| {
            Exception::throw_message(ctx, &format!("invalid header name '{key}': {err}"))
        })?;
        let header_value = HeaderValue::from_str(&value_str).map_err(|err| {
            Exception::throw_message(ctx, &format!("invalid header value for '{key}': {err}"))
        })?;
        map.insert(header_name, header_value);
    }

    Ok(map)
}

fn execute_http_into_js<'js>(
    ctx: &Ctx<'js>,
    config: &HostApiConfig,
    method: Method,
    url: Url,
    body: Option<String>,
    headers: HeaderMap,
) -> rquickjs::Result<Object<'js>> {
    let remaining = config.deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Exception::throw_message(ctx, "plugin execution timed out"));
    }
    let timeout = remaining.min(config.http_timeout);

    let response = config
        .runtime_handle
        .block_on(send_http_request(
            &config.http_client,
            method,
            url,
            body,
            headers,
            timeout,
        ))
        .map_err(|msg| Exception::throw_message(ctx, &msg))?;

    let result_obj = Object::new(ctx.clone())?;
    result_obj.set("status", response.status)?;

    let headers_obj = Object::new(ctx.clone())?;
    for (k, v) in response.headers {
        headers_obj.set(k, v)?;
    }
    result_obj.set("headers", headers_obj)?;
    result_obj.set("body", response.body)?;

    Ok(result_obj)
}

struct HttpResponseData {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

async fn send_http_request(
    client: &Client,
    method: Method,
    url: Url,
    body: Option<String>,
    headers: HeaderMap,
    timeout: Duration,
) -> Result<HttpResponseData, String> {
    let mut req = client.request(method, url).headers(headers).timeout(timeout);
    if let Some(payload) = body {
        req = req.body(payload);
    }

    let mut resp = req
        .send()
        .await
        .map_err(|err| format!("HTTP request failed: {err}"))?;

    let status = resp.status().as_u16();
    let resp_headers = resp
        .headers()
        .iter()
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|v| (name.as_str().to_ascii_lowercase(), v.to_string()))
        })
        .collect();

    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|err| format!("failed reading HTTP response body: {err}"))?
    {
        if bytes.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(format!(
                "HTTP response exceeded maximum allowed size of {MAX_RESPONSE_BYTES} bytes"
            ));
        }
        bytes.extend_from_slice(&chunk);
    }

    let body_text = String::from_utf8_lossy(&bytes).into_owned();
    Ok(HttpResponseData {
        status,
        headers: resp_headers,
        body: body_text,
    })
}

fn handle_regex_extract<'js>(
    ctx: &Ctx<'js>,
    text: &str,
    pattern: &str,
) -> rquickjs::Result<Value<'js>> {
    let re = RegexBuilder::new(pattern)
        .size_limit(MAX_REGEX_SIZE_BYTES)
        .build()
        .map_err(|err| Exception::throw_message(ctx, &format!("invalid regex '{pattern}': {err}")))?;

    let Some(caps) = re.captures(text) else {
        return Ok(Value::new_null(ctx.clone()));
    };

    let arr = Array::new(ctx.clone())?;
    for idx in 0..caps.len() {
        let item = caps.get(idx).map(|m| m.as_str());
        arr.set(idx, item)?;
    }

    Ok(arr.into_value())
}

fn handle_log(plugin_id: &str, level: &str, msg: &str) {
    match level.trim().to_ascii_lowercase().as_str() {
        "error" => tracing::error!(target: "vortex_plugin", plugin_id = %plugin_id, "{msg}"),
        "warn" | "warning" => {
            tracing::warn!(target: "vortex_plugin", plugin_id = %plugin_id, "{msg}")
        }
        "debug" => tracing::debug!(target: "vortex_plugin", plugin_id = %plugin_id, "{msg}"),
        "trace" => tracing::trace!(target: "vortex_plugin", plugin_id = %plugin_id, "{msg}"),
        _ => tracing::info!(target: "vortex_plugin", plugin_id = %plugin_id, "{msg}"),
    }
}
