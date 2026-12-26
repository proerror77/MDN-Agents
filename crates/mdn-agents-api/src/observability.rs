use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::AppError;

pub(crate) const DEFAULT_OTLP_QUEUE_CAPACITY: usize = 1024;
pub(crate) const DEFAULT_OTLP_EXPORT_TIMEOUT_MS: u64 = 2_000;
pub(crate) const DEFAULT_OTLP_SHUTDOWN_DRAIN_TIMEOUT_MS: u64 = 2_000;
const DEFAULT_OTLP_HEALTH_TIMEOUT_MS: u64 = 3_000;

pub(crate) fn otlp_shutdown_drain_timeout() -> Duration {
    let ms = std::env::var("MDN_AGENTS_OTEL_SHUTDOWN_DRAIN_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(|value| value.clamp(50, 10_000))
        .unwrap_or(DEFAULT_OTLP_SHUTDOWN_DRAIN_TIMEOUT_MS);
    Duration::from_millis(ms)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum OtlpBackpressurePolicy {
    DropOldest,
    DropNewest,
}

impl OtlpBackpressurePolicy {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::DropOldest => "drop_oldest",
            Self::DropNewest => "drop_newest",
        }
    }

    fn from_str_lossy(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "drop_newest" | "drop-newest" => Self::DropNewest,
            _ => Self::DropOldest,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct OtlpExportMetricsSnapshot {
    pub(crate) mode: String,
    pub(crate) queue_capacity: usize,
    pub(crate) queue_depth: usize,
    pub(crate) export_timeout_ms: u64,
    pub(crate) backpressure_policy: String,
    pub(crate) enqueued_total: u64,
    pub(crate) exported_total: u64,
    pub(crate) failed_total: u64,
    pub(crate) timed_out_total: u64,
    pub(crate) dropped_queue_full_total: u64,
    pub(crate) dropped_sampled_out_total: u64,
}

impl Default for OtlpExportMetricsSnapshot {
    fn default() -> Self {
        Self {
            mode: "disabled".to_string(),
            queue_capacity: 0,
            queue_depth: 0,
            export_timeout_ms: 0,
            backpressure_policy: OtlpBackpressurePolicy::DropOldest.as_str().to_string(),
            enqueued_total: 0,
            exported_total: 0,
            failed_total: 0,
            timed_out_total: 0,
            dropped_queue_full_total: 0,
            dropped_sampled_out_total: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[allow(dead_code)]
pub(crate) struct ObservabilityConfig {
    pub(crate) service_name: String,
    pub(crate) otlp_endpoint: Option<String>,
    pub(crate) collector_health_endpoint: Option<String>,
    pub(crate) sample_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[allow(dead_code)]
pub(crate) struct TelemetryEvent {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) attributes: Value,
}

#[async_trait]
#[allow(dead_code)]
pub(crate) trait TelemetryExporter: Send + Sync {
    async fn health_check(&self, config: &ObservabilityConfig) -> Result<(), AppError>;

    async fn export_event(
        &self,
        config: &ObservabilityConfig,
        event: TelemetryEvent,
    ) -> Result<(), AppError>;

    fn record_sampled_out(&self) {}

    fn metrics_snapshot(&self) -> OtlpExportMetricsSnapshot {
        OtlpExportMetricsSnapshot::default()
    }

    /// Bounded drain of queued background telemetry on normal process/worker exit.
    /// Returns `true` if all queued/in-flight telemetry drained within `timeout`.
    async fn flush_and_shutdown(&self, _timeout: Duration) -> bool {
        true
    }
}

#[allow(dead_code)]
impl ObservabilityConfig {
    pub(crate) fn from_env() -> Result<Self, AppError> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup<F>(lookup: F) -> Result<Self, AppError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let service_name = lookup("MDN_AGENTS_SERVICE_NAME")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| "mdn-agents-api".to_string());
        let otlp_endpoint = lookup("MDN_AGENTS_OTEL_EXPORTER_OTLP_ENDPOINT")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let collector_health_endpoint = lookup("MDN_AGENTS_OTEL_COLLECTOR_HEALTH_ENDPOINT")
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        let sample_ratio = lookup("MDN_AGENTS_OTEL_SAMPLE_RATIO")
            .and_then(|value| value.trim().parse::<f64>().ok())
            .unwrap_or(1.0);
        if !(0.0..=1.0).contains(&sample_ratio) {
            return Err(AppError::bad_request(
                "MDN_AGENTS_OTEL_SAMPLE_RATIO must be between 0 and 1",
            ));
        }

        Ok(Self {
            service_name,
            otlp_endpoint,
            collector_health_endpoint,
            sample_ratio,
        })
    }

    pub(crate) fn is_enabled(&self) -> bool {
        self.otlp_endpoint.is_some()
    }

    fn normalized_otlp_endpoint(&self) -> Option<String> {
        self.otlp_endpoint
            .as_deref()
            .map(|endpoint| endpoint.trim_end_matches('/').to_string())
    }

    fn normalized_collector_health_endpoint(&self) -> Option<String> {
        self.collector_health_endpoint
            .as_deref()
            .map(|endpoint| endpoint.trim_end_matches('/').to_string())
    }
}

#[allow(dead_code)]
pub(crate) struct ReservedTelemetryExporter;

#[async_trait]
impl TelemetryExporter for ReservedTelemetryExporter {
    async fn health_check(&self, config: &ObservabilityConfig) -> Result<(), AppError> {
        if !config.is_enabled() {
            return Ok(());
        }

        Err(AppError::bad_request(
            "OTel exporter health check is reserved but not implemented",
        ))
    }

    async fn export_event(
        &self,
        config: &ObservabilityConfig,
        _event: TelemetryEvent,
    ) -> Result<(), AppError> {
        if !config.is_enabled() {
            return Ok(());
        }

        Err(AppError::bad_request(
            "OTel event export is reserved but not implemented",
        ))
    }

    fn metrics_snapshot(&self) -> OtlpExportMetricsSnapshot {
        OtlpExportMetricsSnapshot {
            mode: "reserved".to_string(),
            ..OtlpExportMetricsSnapshot::default()
        }
    }
}

struct OtlpQueueState {
    queue: VecDeque<(ObservabilityConfig, TelemetryEvent)>,
    in_flight: usize,
}

struct OtlpBackgroundDispatcher {
    client: reqwest::Client,
    health_client: reqwest::Client,
    state: Mutex<OtlpQueueState>,
    notify: Notify,
    idle_notify: Notify,
    capacity: usize,
    export_timeout: Duration,
    backpressure_policy: OtlpBackpressurePolicy,
    worker_started: AtomicBool,
    enqueued_total: AtomicU64,
    exported_total: AtomicU64,
    failed_total: AtomicU64,
    timed_out_total: AtomicU64,
    dropped_queue_full_total: AtomicU64,
    dropped_sampled_out_total: AtomicU64,
}

impl OtlpBackgroundDispatcher {
    fn snapshot(&self) -> OtlpExportMetricsSnapshot {
        let queue_depth = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .queue
            .len();
        OtlpExportMetricsSnapshot {
            mode: "async_bounded_queue".to_string(),
            queue_capacity: self.capacity,
            queue_depth,
            export_timeout_ms: self.export_timeout.as_millis().min(u64::MAX as u128) as u64,
            backpressure_policy: self.backpressure_policy.as_str().to_string(),
            enqueued_total: self.enqueued_total.load(Ordering::Relaxed),
            exported_total: self.exported_total.load(Ordering::Relaxed),
            failed_total: self.failed_total.load(Ordering::Relaxed),
            timed_out_total: self.timed_out_total.load(Ordering::Relaxed),
            dropped_queue_full_total: self.dropped_queue_full_total.load(Ordering::Relaxed),
            dropped_sampled_out_total: self.dropped_sampled_out_total.load(Ordering::Relaxed),
        }
    }

    fn ensure_worker_started(self: &Arc<Self>) {
        if self
            .worker_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                let dispatcher = Arc::clone(self);
                handle.spawn(async move {
                    dispatcher.run_worker_loop().await;
                });
            } else {
                self.worker_started.store(false, Ordering::Release);
            }
        }
    }

    fn enqueue(self: &Arc<Self>, config: ObservabilityConfig, event: TelemetryEvent) {
        self.ensure_worker_started();
        {
            let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if guard.queue.len() >= self.capacity {
                self.dropped_queue_full_total
                    .fetch_add(1, Ordering::Relaxed);
                match self.backpressure_policy {
                    OtlpBackpressurePolicy::DropOldest => {
                        guard.queue.pop_front();
                        guard.queue.push_back((config, event));
                        self.enqueued_total.fetch_add(1, Ordering::Relaxed);
                    }
                    OtlpBackpressurePolicy::DropNewest => {
                        return;
                    }
                }
            } else {
                guard.queue.push_back((config, event));
                self.enqueued_total.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.notify.notify_one();
    }

    async fn run_worker_loop(self: Arc<Self>) {
        loop {
            let next_item = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(item) = guard.queue.pop_front() {
                    // Atomically increment in_flight under the same lock as pop_front()
                    // so wait_idle() can never observe an empty queue + zero in_flight gap.
                    guard.in_flight += 1;
                    Some(item)
                } else {
                    if guard.in_flight == 0 {
                        self.idle_notify.notify_waiters();
                    }
                    None
                }
            };
            let Some((config, event)) = next_item else {
                self.notify.notified().await;
                continue;
            };
            self.export_one_bounded(&config, &event).await;
            let became_idle = {
                let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.in_flight = guard.in_flight.saturating_sub(1);
                guard.in_flight == 0 && guard.queue.is_empty()
            };
            if became_idle {
                self.idle_notify.notify_waiters();
            }
        }
    }

    async fn export_one_bounded(&self, config: &ObservabilityConfig, event: &TelemetryEvent) {
        let Some(logs_url) = HttpTelemetryExporter::logs_url(config) else {
            return;
        };
        let traces_url = HttpTelemetryExporter::traces_url(config);
        let metrics_url = HttpTelemetryExporter::metrics_url(config);

        let logs_payload = HttpTelemetryExporter::log_payload(config, event);
        let traces_payload = HttpTelemetryExporter::trace_payload(config, event);
        let metrics_payload = HttpTelemetryExporter::metric_payload(config, event);

        let export_fut = async {
            let logs_fut = self.post_otlp(logs_url, logs_payload, "logs");
            let traces_fut = async {
                if let Some(url) = traces_url {
                    self.post_otlp(url, traces_payload, "traces").await
                } else {
                    Ok(())
                }
            };
            let metrics_fut = async {
                if let Some(url) = metrics_url {
                    self.post_otlp(url, metrics_payload, "metrics").await
                } else {
                    Ok(())
                }
            };
            let (logs_res, traces_res, metrics_res) =
                tokio::join!(logs_fut, traces_fut, metrics_fut);
            let mut timed_out = false;
            let mut failed = false;
            for res in [logs_res, traces_res, metrics_res] {
                if let Err(is_timeout) = res {
                    failed = true;
                    timed_out |= is_timeout;
                }
            }
            (failed, timed_out)
        };

        match tokio::time::timeout(self.export_timeout, export_fut).await {
            Ok((false, _)) => {
                self.exported_total.fetch_add(1, Ordering::Relaxed);
            }
            Ok((true, timed_out)) => {
                self.failed_total.fetch_add(1, Ordering::Relaxed);
                if timed_out {
                    self.timed_out_total.fetch_add(1, Ordering::Relaxed);
                }
            }
            Err(_) => {
                self.failed_total.fetch_add(1, Ordering::Relaxed);
                self.timed_out_total.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    async fn post_otlp(&self, url: String, payload: Value, _signal: &str) -> Result<(), bool> {
        match self.client.post(url).json(&payload).send().await {
            Ok(response) if response.status().is_success() => Ok(()),
            Ok(_) => Err(false),
            Err(err) => Err(err.is_timeout()),
        }
    }

    async fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.idle_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let is_idle = {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                guard.queue.is_empty() && guard.in_flight == 0
            };
            if is_idle {
                return true;
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return false;
            }
            if tokio::time::timeout(deadline - now, notified)
                .await
                .is_err()
            {
                let guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
                return guard.queue.is_empty() && guard.in_flight == 0;
            }
        }
    }
}

#[allow(dead_code)]
pub(crate) struct HttpTelemetryExporter {
    dispatcher: Arc<OtlpBackgroundDispatcher>,
}

#[allow(dead_code)]
impl HttpTelemetryExporter {
    pub(crate) fn new() -> Result<Self, AppError> {
        let capacity = std::env::var("MDN_AGENTS_OTEL_QUEUE_CAPACITY")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .map(|v| v.clamp(4, 65_536))
            .unwrap_or(DEFAULT_OTLP_QUEUE_CAPACITY);
        let export_timeout_ms = std::env::var("MDN_AGENTS_OTEL_EXPORT_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|v| v.clamp(50, 10_000))
            .unwrap_or(DEFAULT_OTLP_EXPORT_TIMEOUT_MS);
        let backpressure_policy = std::env::var("MDN_AGENTS_OTEL_BACKPRESSURE_POLICY")
            .ok()
            .map(|v| OtlpBackpressurePolicy::from_str_lossy(&v))
            .unwrap_or(OtlpBackpressurePolicy::DropOldest);
        Self::with_options(
            capacity,
            Duration::from_millis(export_timeout_ms),
            backpressure_policy,
        )
    }

    pub(crate) fn with_options(
        capacity: usize,
        export_timeout: Duration,
        backpressure_policy: OtlpBackpressurePolicy,
    ) -> Result<Self, AppError> {
        let bounded_capacity = capacity.clamp(1, 65_536);
        let bounded_timeout =
            export_timeout.clamp(Duration::from_millis(20), Duration::from_secs(10));
        let connect_timeout = bounded_timeout.min(Duration::from_secs(1));
        let client = reqwest::Client::builder()
            .connect_timeout(connect_timeout)
            .timeout(bounded_timeout)
            .build()?;
        let health_client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_millis(DEFAULT_OTLP_HEALTH_TIMEOUT_MS))
            .build()?;
        let dispatcher = Arc::new(OtlpBackgroundDispatcher {
            client,
            health_client,
            state: Mutex::new(OtlpQueueState {
                queue: VecDeque::with_capacity(bounded_capacity.min(1024)),
                in_flight: 0,
            }),
            notify: Notify::new(),
            idle_notify: Notify::new(),
            capacity: bounded_capacity,
            export_timeout: bounded_timeout,
            backpressure_policy,
            worker_started: AtomicBool::new(false),
            enqueued_total: AtomicU64::new(0),
            exported_total: AtomicU64::new(0),
            failed_total: AtomicU64::new(0),
            timed_out_total: AtomicU64::new(0),
            dropped_queue_full_total: AtomicU64::new(0),
            dropped_sampled_out_total: AtomicU64::new(0),
        });
        Ok(Self { dispatcher })
    }

    #[cfg(test)]
    pub(crate) async fn wait_idle(&self, timeout: Duration) -> bool {
        self.dispatcher.wait_idle(timeout).await
    }

    fn health_url(config: &ObservabilityConfig) -> Option<String> {
        config.normalized_collector_health_endpoint().or_else(|| {
            config
                .normalized_otlp_endpoint()
                .map(|endpoint| format!("{endpoint}/healthz"))
        })
    }

    fn logs_url(config: &ObservabilityConfig) -> Option<String> {
        config
            .normalized_otlp_endpoint()
            .map(|endpoint| format!("{endpoint}/v1/logs"))
    }

    fn traces_url(config: &ObservabilityConfig) -> Option<String> {
        config
            .normalized_otlp_endpoint()
            .map(|endpoint| format!("{endpoint}/v1/traces"))
    }

    fn metrics_url(config: &ObservabilityConfig) -> Option<String> {
        config
            .normalized_otlp_endpoint()
            .map(|endpoint| format!("{endpoint}/v1/metrics"))
    }

    fn log_payload(config: &ObservabilityConfig, event: &TelemetryEvent) -> Value {
        let time_unix_nano = telemetry_time_unix_nano();
        json!({
            "resourceLogs": [{
                "resource": {
                    "attributes": [otlp_string_attr("service.name", &config.service_name)]
                },
                "scopeLogs": [{
                    "scope": {"name": "mdn-agents-runtime"},
                    "logRecords": [{
                        "timeUnixNano": time_unix_nano,
                        "severityText": telemetry_severity(event),
                        "body": {"stringValue": event.name},
                        "attributes": otlp_attributes(&event.attributes)
                    }]
                }]
            }]
        })
    }

    fn trace_payload(config: &ObservabilityConfig, event: &TelemetryEvent) -> Value {
        let time_unix_nano = telemetry_time_unix_nano();
        json!({
            "resourceSpans": [{
                "resource": {
                    "attributes": [otlp_string_attr("service.name", &config.service_name)]
                },
                "scopeSpans": [{
                    "scope": {"name": "mdn-agents-runtime"},
                    "spans": [{
                        "traceId": telemetry_trace_id(event),
                        "spanId": telemetry_span_id(event),
                        "name": event.name,
                        "kind": 1,
                        "startTimeUnixNano": time_unix_nano,
                        "endTimeUnixNano": time_unix_nano,
                        "attributes": otlp_attributes(&event.attributes),
                        "status": {"code": telemetry_status_code(event)}
                    }]
                }]
            }]
        })
    }

    fn metric_payload(config: &ObservabilityConfig, event: &TelemetryEvent) -> Value {
        let time_unix_nano = telemetry_time_unix_nano();
        let metric_name = event
            .attributes
            .get("metrics")
            .and_then(|metrics| metrics.get("metric_name"))
            .and_then(Value::as_str)
            .unwrap_or("mdn-agents.events");
        json!({
            "resourceMetrics": [{
                "resource": {
                    "attributes": [otlp_string_attr("service.name", &config.service_name)]
                },
                "scopeMetrics": [{
                    "scope": {"name": "mdn-agents-runtime"},
                    "metrics": [{
                        "name": metric_name,
                        "description": "MDN Agents runtime event count",
                        "unit": "1",
                        "sum": {
                            "aggregationTemporality": 2,
                            "isMonotonic": true,
                            "dataPoints": [{
                                "timeUnixNano": time_unix_nano,
                                "asInt": "1",
                                "attributes": otlp_attributes(&event.attributes)
                            }]
                        }
                    }]
                }]
            }]
        })
    }
}

#[async_trait]
impl TelemetryExporter for HttpTelemetryExporter {
    async fn health_check(&self, config: &ObservabilityConfig) -> Result<(), AppError> {
        let Some(url) = Self::health_url(config) else {
            return Ok(());
        };
        let response = self.dispatcher.health_client.get(url).send().await?;
        if response.status().is_success() {
            return Ok(());
        }
        Err(AppError::bad_request(format!(
            "OTel exporter health check failed with status {}",
            response.status()
        )))
    }

    /// Strictly non-blocking enqueue onto the bounded background OTLP dispatcher.
    /// A blackholed or hung collector can never stall HTTP handlers or worker loops.
    async fn export_event(
        &self,
        config: &ObservabilityConfig,
        event: TelemetryEvent,
    ) -> Result<(), AppError> {
        if !config.is_enabled() {
            return Ok(());
        }
        self.dispatcher.enqueue(config.clone(), event);
        Ok(())
    }

    fn record_sampled_out(&self) {
        self.dispatcher
            .dropped_sampled_out_total
            .fetch_add(1, Ordering::Relaxed);
    }

    fn metrics_snapshot(&self) -> OtlpExportMetricsSnapshot {
        self.dispatcher.snapshot()
    }

    async fn flush_and_shutdown(&self, timeout: Duration) -> bool {
        self.dispatcher.wait_idle(timeout).await
    }
}

fn telemetry_time_unix_nano() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .to_string()
}

fn telemetry_severity(event: &TelemetryEvent) -> &'static str {
    match event
        .attributes
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("ok")
    {
        "error" => "ERROR",
        "warning" => "WARN",
        _ => "INFO",
    }
}

fn telemetry_status_code(event: &TelemetryEvent) -> i32 {
    if event
        .attributes
        .get("status")
        .and_then(Value::as_str)
        .is_some_and(|status| status == "error")
    {
        2
    } else {
        1
    }
}

fn telemetry_trace_id(event: &TelemetryEvent) -> String {
    event
        .attributes
        .get("session_id")
        .and_then(Value::as_str)
        .map(hex_32_from_text)
        .unwrap_or_else(|| "00000000000000000000000000000001".to_string())
}

fn telemetry_span_id(event: &TelemetryEvent) -> String {
    event
        .attributes
        .get("event_id")
        .and_then(Value::as_str)
        .map(hex_16_from_text)
        .unwrap_or_else(|| hex_16_from_text(&event.name))
}

fn hex_32_from_text(value: &str) -> String {
    let compact: String = value
        .chars()
        .filter(|character| *character != '-')
        .collect();
    let mut output: String = compact
        .chars()
        .filter(|character| character.is_ascii_hexdigit())
        .take(32)
        .collect();
    while output.len() < 32 {
        output.push('0');
    }
    output
}

fn hex_16_from_text(value: &str) -> String {
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{hash:016x}")
}

fn otlp_string_attr(key: &str, value: &str) -> Value {
    json!({"key": key, "value": {"stringValue": value}})
}

fn otlp_attributes(attributes: &Value) -> Vec<Value> {
    let Some(object) = attributes.as_object() else {
        return vec![];
    };
    object
        .iter()
        .map(|(key, value)| json!({"key": key, "value": otlp_any_value(value)}))
        .collect()
}

fn otlp_any_value(value: &Value) -> Value {
    match value {
        Value::Bool(value) => json!({"boolValue": value}),
        Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                json!({"intValue": value.to_string()})
            } else if let Some(value) = value.as_u64() {
                json!({"intValue": value.to_string()})
            } else {
                json!({"doubleValue": value.as_f64().unwrap_or_default()})
            }
        }
        Value::String(value) => json!({"stringValue": value}),
        Value::Array(values) => json!({
            "arrayValue": {
                "values": values.iter().map(otlp_any_value).collect::<Vec<_>>()
            }
        }),
        Value::Object(_) => json!({"stringValue": value.to_string()}),
        Value::Null => json!({"stringValue": ""}),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::{Duration, Instant};

    use axum::{Json, Router, extract::State, routing::get, routing::post};
    use serde_json::json;

    use super::{
        HttpTelemetryExporter, ObservabilityConfig, OtlpBackpressurePolicy,
        ReservedTelemetryExporter, TelemetryEvent, TelemetryExporter,
    };

    #[derive(Default)]
    struct MockOtelCounts {
        logs: AtomicUsize,
        traces: AtomicUsize,
        metrics: AtomicUsize,
    }

    async fn mock_otel_health() -> Json<serde_json::Value> {
        Json(json!({"status": "ok"}))
    }

    async fn mock_otel_logs(
        State(counts): State<Arc<MockOtelCounts>>,
        Json(payload): Json<serde_json::Value>,
    ) -> Json<serde_json::Value> {
        assert_eq!(
            payload["resourceLogs"][0]["resource"]["attributes"][0]["value"]["stringValue"],
            "agent-os-api"
        );
        assert_eq!(
            payload["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]["body"]["stringValue"],
            "session.started"
        );
        counts.logs.fetch_add(1, Ordering::Relaxed);
        Json(json!({"accepted": true}))
    }

    async fn mock_otel_traces(
        State(counts): State<Arc<MockOtelCounts>>,
        Json(payload): Json<serde_json::Value>,
    ) -> Json<serde_json::Value> {
        assert_eq!(
            payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["name"],
            "session.started"
        );
        assert_eq!(
            payload["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["traceId"],
            "00000000000000000000000000000001"
        );
        counts.traces.fetch_add(1, Ordering::Relaxed);
        Json(json!({"accepted": true}))
    }

    async fn mock_otel_metrics(
        State(counts): State<Arc<MockOtelCounts>>,
        Json(payload): Json<serde_json::Value>,
    ) -> Json<serde_json::Value> {
        assert_eq!(
            payload["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["name"],
            "mdn-agents.session.events"
        );
        assert_eq!(
            payload["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["sum"]["dataPoints"][0]
                ["asInt"],
            "1"
        );
        counts.metrics.fetch_add(1, Ordering::Relaxed);
        Json(json!({"accepted": true}))
    }

    #[test]
    fn observability_config_defaults_to_disabled_exporter() {
        let config = ObservabilityConfig::from_lookup(|_| None).expect("default config");

        assert_eq!(config.service_name, "mdn-agents-api");
        assert_eq!(config.sample_ratio, 1.0);
        assert!(!config.is_enabled());
    }

    #[test]
    fn observability_config_parses_endpoint_and_sampling() {
        let config = ObservabilityConfig::from_lookup(|key| match key {
            "MDN_AGENTS_SERVICE_NAME" => Some("agent-os-api".to_string()),
            "MDN_AGENTS_OTEL_EXPORTER_OTLP_ENDPOINT" => Some("http://otel:4318".to_string()),
            "MDN_AGENTS_OTEL_COLLECTOR_HEALTH_ENDPOINT" => {
                Some("http://otel:13133/healthz".to_string())
            }
            "MDN_AGENTS_OTEL_SAMPLE_RATIO" => Some("0.25".to_string()),
            _ => None,
        })
        .expect("otel config");

        assert_eq!(config.service_name, "agent-os-api");
        assert_eq!(config.otlp_endpoint.as_deref(), Some("http://otel:4318"));
        assert_eq!(
            config.collector_health_endpoint.as_deref(),
            Some("http://otel:13133/healthz")
        );
        assert_eq!(
            HttpTelemetryExporter::health_url(&config).as_deref(),
            Some("http://otel:13133/healthz")
        );
        assert_eq!(config.sample_ratio, 0.25);
        assert!(config.is_enabled());
    }

    #[test]
    fn observability_config_rejects_invalid_sampling() {
        assert!(
            ObservabilityConfig::from_lookup(|key| match key {
                "MDN_AGENTS_OTEL_SAMPLE_RATIO" => Some("1.5".to_string()),
                _ => None,
            })
            .is_err()
        );
    }

    #[tokio::test]
    async fn reserved_telemetry_exporter_is_noop_until_enabled() {
        let config = ObservabilityConfig::from_lookup(|_| None).expect("default config");
        let exporter = ReservedTelemetryExporter;

        exporter.health_check(&config).await.expect("noop health");
        exporter
            .export_event(
                &config,
                TelemetryEvent {
                    name: "session.started".to_string(),
                    attributes: json!({}),
                },
            )
            .await
            .expect("noop export");
    }

    #[tokio::test]
    async fn reserved_telemetry_exporter_fails_closed_when_enabled() {
        let config = ObservabilityConfig::from_lookup(|key| match key {
            "MDN_AGENTS_OTEL_EXPORTER_OTLP_ENDPOINT" => Some("http://otel:4318".to_string()),
            _ => None,
        })
        .expect("otel config");
        let exporter = ReservedTelemetryExporter;

        assert!(exporter.health_check(&config).await.is_err());
        assert!(
            exporter
                .export_event(
                    &config,
                    TelemetryEvent {
                        name: "session.started".to_string(),
                        attributes: json!({}),
                    },
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn http_telemetry_exporter_noops_until_enabled() {
        let config = ObservabilityConfig::from_lookup(|_| None).expect("default config");
        let exporter = HttpTelemetryExporter::new().expect("exporter");

        exporter.health_check(&config).await.expect("noop health");
        exporter
            .export_event(
                &config,
                TelemetryEvent {
                    name: "session.started".to_string(),
                    attributes: json!({"session_id": "session-1"}),
                },
            )
            .await
            .expect("noop export");
    }

    #[tokio::test]
    async fn http_telemetry_exporter_posts_logs_traces_and_metrics_to_otlp_boundary() {
        let counts = Arc::new(MockOtelCounts::default());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("listener");
        let addr = listener.local_addr().expect("local addr");
        let app = Router::new()
            .route("/healthz", get(mock_otel_health))
            .route("/v1/logs", post(mock_otel_logs))
            .route("/v1/traces", post(mock_otel_traces))
            .route("/v1/metrics", post(mock_otel_metrics))
            .with_state(counts.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.expect("mock otel");
        });
        let config = ObservabilityConfig::from_lookup(|key| match key {
            "MDN_AGENTS_SERVICE_NAME" => Some("agent-os-api".to_string()),
            "MDN_AGENTS_OTEL_EXPORTER_OTLP_ENDPOINT" => Some(format!("http://{addr}/")),
            _ => None,
        })
        .expect("otel config");
        let exporter = HttpTelemetryExporter::new().expect("exporter");

        exporter.health_check(&config).await.expect("health");
        exporter
            .export_event(
                &config,
                TelemetryEvent {
                    name: "session.started".to_string(),
                    attributes: json!({
                        "session_id": "00000000-0000-0000-0000-000000000001",
                        "event_id": "event-1",
                        "status": "ok",
                        "metrics": {"metric_name": "mdn-agents.session.events"}
                    }),
                },
            )
            .await
            .expect("export");
        assert!(exporter.wait_idle(Duration::from_secs(3)).await);
        assert_eq!(counts.logs.load(Ordering::Relaxed), 1);
        assert_eq!(counts.traces.load(Ordering::Relaxed), 1);
        assert_eq!(counts.metrics.load(Ordering::Relaxed), 1);
        let snap = exporter.metrics_snapshot();
        assert_eq!(snap.enqueued_total, 1);
        assert_eq!(snap.exported_total, 1);
        assert_eq!(snap.failed_total, 0);

        server.abort();
    }

    #[tokio::test]
    async fn http_telemetry_exporter_never_blocks_caller_on_hung_blackhole_collector() {
        // TCP listener that accepts connections and deliberately never responds (hung collector).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind blackhole");
        let addr = listener.local_addr().expect("addr");
        let blackhole = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });

        let config = ObservabilityConfig::from_lookup(|key| match key {
            "MDN_AGENTS_SERVICE_NAME" => Some("agent-os-api".to_string()),
            "MDN_AGENTS_OTEL_EXPORTER_OTLP_ENDPOINT" => Some(format!("http://{addr}")),
            _ => None,
        })
        .expect("otel config");
        let exporter = HttpTelemetryExporter::with_options(
            4,
            Duration::from_millis(120),
            OtlpBackpressurePolicy::DropOldest,
        )
        .expect("exporter");

        let started = Instant::now();
        for idx in 0..10 {
            exporter
                .export_event(
                    &config,
                    TelemetryEvent {
                        name: format!("session.event.{idx}"),
                        attributes: json!({"session_id": "00000000-0000-0000-0000-000000000001"}),
                    },
                )
                .await
                .expect("non-blocking enqueue");
        }
        let enqueue_elapsed = started.elapsed();
        assert!(
            enqueue_elapsed < Duration::from_millis(200),
            "OTLP enqueue must be non-blocking, took {enqueue_elapsed:?}"
        );

        assert!(exporter.wait_idle(Duration::from_secs(3)).await);
        let snap = exporter.metrics_snapshot();
        assert!(
            snap.dropped_queue_full_total >= 5,
            "expected bounded backpressure drops, got {snap:?}"
        );
        assert!(
            snap.timed_out_total >= 1 && snap.failed_total >= 1,
            "expected timeout/failure counters on blackhole collector, got {snap:?}"
        );

        blackhole.abort();
    }
}
