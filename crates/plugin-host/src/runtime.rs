//! Sandboxed QuickJS runtime creation, metadata inspection, and plugin execution.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use reqwest::Client;
use rquickjs::{CatchResultExt, CaughtError, Context, Ctx, Function, Runtime, Value};
use tokio::runtime::Handle;
use url::Url;
use vortex_core::{PluginContext, PluginError, PluginMetadata, PluginResult};

use crate::host_api::{register_host_api, HostApiConfig};

/// Default QuickJS heap memory limit (32 MiB).
pub const DEFAULT_MEMORY_LIMIT_BYTES: usize = 32 * 1024 * 1024;

/// Default QuickJS call stack limit (1 MiB).
pub const DEFAULT_MAX_STACK_SIZE_BYTES: usize = 1024 * 1024;

/// Default plugin execution timeout in seconds.
pub const DEFAULT_TIMEOUT_SECS: u64 = 15;

/// Configuration for the sandboxed QuickJS plugin execution environment.
#[derive(Debug, Clone)]
pub struct SandboxConfig {
    pub memory_limit_bytes: usize,
    pub max_stack_size_bytes: usize,
    pub default_timeout: Duration,
    pub http_timeout: Duration,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            memory_limit_bytes: DEFAULT_MEMORY_LIMIT_BYTES,
            max_stack_size_bytes: DEFAULT_MAX_STACK_SIZE_BYTES,
            default_timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECS),
            http_timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECS),
        }
    }
}

struct SandboxedVm {
    _runtime: Runtime,
    context: Context,
    timed_out: Arc<AtomicBool>,
}

fn create_sandboxed_vm(
    memory_limit_bytes: usize,
    max_stack_size_bytes: usize,
    deadline: Instant,
) -> Result<SandboxedVm, PluginError> {
    let runtime = Runtime::new()
        .map_err(|err| PluginError::ExecutionFailed(format!("failed to create QuickJS runtime: {err}")))?;
    runtime.set_memory_limit(memory_limit_bytes);
    runtime.set_max_stack_size(max_stack_size_bytes);

    let timed_out = Arc::new(AtomicBool::new(false));
    let timeout_flag = Arc::clone(&timed_out);
    runtime.set_interrupt_handler(Some(Box::new(move || {
        if Instant::now() >= deadline {
            timeout_flag.store(true, Ordering::SeqCst);
            true
        } else {
            false
        }
    })));

    // `Context::full` initializes standard ECMAScript built-ins only; QuickJS does not
    // include `std`, `os`, `fs`, `require`, or process execution bindings here.
    let context = Context::full(&runtime).map_err(|err| {
        PluginError::ExecutionFailed(format!("failed to create QuickJS context: {err}"))
    })?;

    Ok(SandboxedVm {
        _runtime: runtime,
        context,
        timed_out,
    })
}

fn format_caught_error<'js>(err: CaughtError<'js>, timed_out: &AtomicBool) -> PluginError {
    if timed_out.load(Ordering::SeqCst) {
        return PluginError::Timeout;
    }
    match err {
        CaughtError::Exception(ex) => {
            let msg = ex
                .message()
                .unwrap_or_else(|| "JavaScript exception".to_string());
            if let Some(stack) = ex.stack() {
                PluginError::ExecutionFailed(format!("{msg}\n{stack}"))
            } else {
                PluginError::ExecutionFailed(msg)
            }
        }
        CaughtError::Value(val) => {
            PluginError::ExecutionFailed(format!("JavaScript threw non-Error value: {val:?}"))
        }
        CaughtError::Error(e) => PluginError::ExecutionFailed(e.to_string()),
    }
}

/// Evaluates a plugin script in a network-free sandbox to extract its [`PluginMetadata`]
/// and verify that it defines a `resolve(url, context)` function.
pub fn inspect_plugin_metadata(source: &str) -> Result<PluginMetadata, PluginError> {
    let deadline = Instant::now() + Duration::from_secs(2);
    let vm = create_sandboxed_vm(8 * 1024 * 1024, DEFAULT_MAX_STACK_SIZE_BYTES, deadline)?;

    vm.context.with(|ctx| {
        ctx.eval::<(), _>(source)
            .catch(&ctx)
            .map_err(|err| format_caught_error(err, &vm.timed_out))?;

        let has_resolve: bool = ctx
            .eval("typeof resolve === 'function'")
            .catch(&ctx)
            .map_err(|err| format_caught_error(err, &vm.timed_out))?;
        if !has_resolve {
            return Err(PluginError::InvalidOutput(
                "plugin must define a `resolve(url, context)` function".to_string(),
            ));
        }

        let meta_val: Value = ctx
            .eval(
                r#"
                (() => {
                    if (typeof PLUGIN_META !== "undefined") return PLUGIN_META;
                    if (typeof pluginMeta === "function") return pluginMeta();
                    return undefined;
                })()
                "#,
            )
            .catch(&ctx)
            .map_err(|err| format_caught_error(err, &vm.timed_out))?;

        if meta_val.is_undefined() || meta_val.is_null() {
            return Err(PluginError::InvalidOutput(
                "plugin must define `PLUGIN_META` object or `pluginMeta()` function".to_string(),
            ));
        }

        let meta_json = stringify_js_value(&ctx, meta_val, "plugin metadata")?;
        let mut metadata: PluginMetadata = serde_json::from_str(&meta_json).map_err(|err| {
            PluginError::InvalidOutput(format!("invalid plugin metadata schema: {err}"))
        })?;

        metadata.id = metadata.id.trim().to_string();
        metadata.name = metadata.name.trim().to_string();
        metadata.version = metadata.version.trim().to_string();

        if metadata.id.is_empty() {
            return Err(PluginError::InvalidOutput(
                "plugin metadata `id` must not be empty".to_string(),
            ));
        }
        if metadata.name.is_empty() {
            return Err(PluginError::InvalidOutput(
                "plugin metadata `name` must not be empty".to_string(),
            ));
        }
        if metadata.version.is_empty() {
            return Err(PluginError::InvalidOutput(
                "plugin metadata `version` must not be empty".to_string(),
            ));
        }

        metadata.supported_domains = metadata
            .supported_domains
            .into_iter()
            .map(|d| d.trim().trim_end_matches('.').to_ascii_lowercase())
            .filter(|d| !d.is_empty())
            .collect();

        if metadata.supported_domains.is_empty() {
            return Err(PluginError::InvalidOutput(
                "plugin metadata `supported_domains` must contain at least one domain".to_string(),
            ));
        }

        Ok(metadata)
    })
}

/// Executes `resolve(url, context)` for a plugin inside a fresh sandboxed QuickJS VM
/// on a blocking Tokio worker thread.
pub async fn execute_plugin_resolve(
    plugin_id: String,
    source: Arc<str>,
    url: Url,
    plugin_context: PluginContext,
    http_client: Client,
    sandbox_config: SandboxConfig,
) -> Result<PluginResult, PluginError> {
    let runtime_handle = Handle::current();
    let timeout = plugin_context
        .timeout_secs
        .map(Duration::from_secs)
        .unwrap_or(sandbox_config.default_timeout);
    let context_json = serde_json::to_string(&plugin_context).map_err(|err| {
        PluginError::ExecutionFailed(format!("failed to serialize PluginContext: {err}"))
    })?;

    tokio::task::spawn_blocking(move || {
        execute_resolve_blocking(
            plugin_id,
            &source,
            url,
            &context_json,
            http_client,
            runtime_handle,
            sandbox_config,
            timeout,
        )
    })
    .await
    .map_err(|err| PluginError::ExecutionFailed(format!("plugin worker task failed: {err}")))?
}

#[allow(clippy::too_many_arguments)]
fn execute_resolve_blocking(
    plugin_id: String,
    source: &str,
    url: Url,
    context_json: &str,
    http_client: Client,
    runtime_handle: Handle,
    sandbox_config: SandboxConfig,
    timeout: Duration,
) -> Result<PluginResult, PluginError> {
    let deadline = Instant::now() + timeout;
    let vm = create_sandboxed_vm(
        sandbox_config.memory_limit_bytes,
        sandbox_config.max_stack_size_bytes,
        deadline,
    )?;

    vm.context.with(|ctx| {
        register_host_api(
            &ctx,
            HostApiConfig {
                plugin_id,
                http_client,
                runtime_handle,
                deadline,
                http_timeout: sandbox_config.http_timeout,
            },
        )
        .catch(&ctx)
        .map_err(|err| format_caught_error(err, &vm.timed_out))?;

        ctx.eval::<(), _>(source)
            .catch(&ctx)
            .map_err(|err| format_caught_error(err, &vm.timed_out))?;

        let resolve_fn: Function = ctx
            .eval("typeof resolve === 'function' ? resolve : undefined")
            .catch(&ctx)
            .map_err(|err| format_caught_error(err, &vm.timed_out))
            .map_err(|_| {
                PluginError::InvalidOutput(
                    "plugin does not export a `resolve` function".to_string(),
                )
            })?;

        let ctx_val = ctx.json_parse(context_json).catch(&ctx).map_err(|err| {
            format_caught_error(err, &vm.timed_out)
        })?;

        let result_val: Value = resolve_fn
            .call((url.as_str(), ctx_val))
            .catch(&ctx)
            .map_err(|err| format_caught_error(err, &vm.timed_out))?;

        if vm.timed_out.load(Ordering::SeqCst) {
            return Err(PluginError::Timeout);
        }

        let result_json = stringify_js_value(&ctx, result_val, "resolve() return value")?;
        deserialize_plugin_result(&result_json)
    })
}

fn stringify_js_value<'js>(
    ctx: &Ctx<'js>,
    val: Value<'js>,
    label: &str,
) -> Result<String, PluginError> {
    if val.is_undefined() || val.is_null() {
        return Err(PluginError::InvalidOutput(format!(
            "{label} must be an object, got null/undefined"
        )));
    }
    let json_str_opt = ctx
        .json_stringify(val)
        .map_err(|err| PluginError::InvalidOutput(format!("failed to serialize {label}: {err}")))?;
    let Some(json_str) = json_str_opt else {
        return Err(PluginError::InvalidOutput(format!(
            "{label} is not JSON-serializable"
        )));
    };
    json_str
        .to_string()
        .map_err(|err| PluginError::InvalidOutput(format!("invalid UTF-8 in {label}: {err}")))
}

fn deserialize_plugin_result(raw_json: &str) -> Result<PluginResult, PluginError> {
    let mut value: serde_json::Value = serde_json::from_str(raw_json).map_err(|err| {
        PluginError::InvalidOutput(format!("invalid JSON returned by resolve(): {err}"))
    })?;

    // Normalize optional defaults on `direct_download` so JS plugins do not fail if they omit
    // `headers` or `resumable`.
    if let Some(obj) = value.as_object_mut() {
        if obj.get("kind").and_then(|v| v.as_str()) == Some("direct_download") {
            if let Some(data) = obj.get_mut("data").and_then(|v| v.as_object_mut()) {
                data.entry("headers")
                    .or_insert_with(|| serde_json::json!({}));
                data.entry("resumable")
                    .or_insert_with(|| serde_json::json!(true));
            }
        }
    }

    serde_json::from_value::<PluginResult>(value).map_err(|err| {
        PluginError::InvalidOutput(format!("resolve() output does not match PluginResult: {err}"))
    })
}
