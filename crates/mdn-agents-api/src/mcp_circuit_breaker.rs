use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::AppError;

pub(crate) const DEFAULT_MCP_CIRCUIT_FAILURE_THRESHOLD: u32 = 5;
pub(crate) const DEFAULT_MCP_CIRCUIT_OPEN_COOLDOWN_MS: u64 = 30_000;
pub(crate) const DEFAULT_MCP_CIRCUIT_HALF_OPEN_MAX_PROBES: u32 = 1;
const MAX_TRACKED_CIRCUIT_ENDPOINTS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WarmMcpCircuitBreakerConfig {
    pub(crate) failure_threshold: u32,
    pub(crate) open_cooldown_ms: u64,
    pub(crate) half_open_max_probes: u32,
}

impl Default for WarmMcpCircuitBreakerConfig {
    fn default() -> Self {
        Self::from_env()
    }
}

impl WarmMcpCircuitBreakerConfig {
    pub(crate) fn from_env() -> Self {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    pub(crate) fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        let failure_threshold = lookup("MDN_AGENTS_MCP_CIRCUIT_FAILURE_THRESHOLD")
            .and_then(|v| v.trim().parse::<u32>().ok())
            .map(|v| v.clamp(1, 100))
            .unwrap_or(DEFAULT_MCP_CIRCUIT_FAILURE_THRESHOLD);
        let open_cooldown_ms = lookup("MDN_AGENTS_MCP_CIRCUIT_OPEN_COOLDOWN_MS")
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|v| v.clamp(50, 600_000))
            .unwrap_or(DEFAULT_MCP_CIRCUIT_OPEN_COOLDOWN_MS);
        let half_open_max_probes = lookup("MDN_AGENTS_MCP_CIRCUIT_HALF_OPEN_MAX_PROBES")
            .and_then(|v| v.trim().parse::<u32>().ok())
            .map(|v| v.clamp(1, 10))
            .unwrap_or(DEFAULT_MCP_CIRCUIT_HALF_OPEN_MAX_PROBES);
        Self {
            failure_threshold,
            open_cooldown_ms,
            half_open_max_probes,
        }
    }

    pub(crate) fn from_json_value(value: &Value) -> Result<Self, AppError> {
        let obj = value.as_object().ok_or_else(|| {
            AppError::bad_request(
                "streamable_http MCP server config.circuit_breaker must be a JSON object",
            )
        })?;
        for key in obj.keys() {
            if !matches!(
                key.as_str(),
                "failure_threshold"
                    | "open_cooldown_ms"
                    | "open_duration_ms"
                    | "half_open_max_probes"
            ) {
                return Err(AppError::bad_request(format!(
                    "unsupported streamable_http MCP config.circuit_breaker field '{key}'"
                )));
            }
        }
        let defaults = Self::from_env();
        let failure_threshold = match obj.get("failure_threshold") {
            None | Some(Value::Null) => defaults.failure_threshold,
            Some(v) => {
                let n = v.as_u64().ok_or_else(|| {
                    AppError::bad_request(
                        "config.circuit_breaker.failure_threshold must be a positive integer",
                    )
                })?;
                if n == 0 || n > 100 {
                    return Err(AppError::bad_request(
                        "config.circuit_breaker.failure_threshold must be between 1 and 100",
                    ));
                }
                n as u32
            }
        };
        let raw_cooldown = obj
            .get("open_cooldown_ms")
            .or_else(|| obj.get("open_duration_ms"));
        let open_cooldown_ms = match raw_cooldown {
            None | Some(Value::Null) => defaults.open_cooldown_ms,
            Some(v) => {
                let n = v.as_u64().ok_or_else(|| {
                    AppError::bad_request(
                        "config.circuit_breaker.open_cooldown_ms must be a positive integer",
                    )
                })?;
                if !(50..=600_000).contains(&n) {
                    return Err(AppError::bad_request(
                        "config.circuit_breaker.open_cooldown_ms must be between 50 and 600000",
                    ));
                }
                n
            }
        };
        let half_open_max_probes = match obj.get("half_open_max_probes") {
            None | Some(Value::Null) => defaults.half_open_max_probes,
            Some(v) => {
                let n = v.as_u64().ok_or_else(|| {
                    AppError::bad_request(
                        "config.circuit_breaker.half_open_max_probes must be a positive integer",
                    )
                })?;
                if n == 0 || n > 10 {
                    return Err(AppError::bad_request(
                        "config.circuit_breaker.half_open_max_probes must be between 1 and 10",
                    ));
                }
                n as u32
            }
        };
        Ok(Self {
            failure_threshold,
            open_cooldown_ms,
            half_open_max_probes,
        })
    }

    pub(crate) fn open_cooldown(&self) -> Duration {
        Duration::from_millis(self.open_cooldown_ms)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BreakerPhase {
    Closed {
        consecutive_failures: u32,
    },
    Open {
        opened_at: Instant,
        cooldown: Duration,
    },
    HalfOpen {
        generation: u64,
        in_flight_probes: u32,
        succeeded_probes: u32,
        max_probes: u32,
    },
}

#[derive(Debug, Clone)]
struct EndpointCircuitEntry {
    phase: BreakerPhase,
    config: WarmMcpCircuitBreakerConfig,
    total_failures: u64,
    total_successes: u64,
    total_rejected_open: u64,
    total_ignored_client_errors: u64,
    open_transitions: u64,
    last_updated: Instant,
}

impl EndpointCircuitEntry {
    fn new(config: WarmMcpCircuitBreakerConfig, now: Instant) -> Self {
        Self {
            phase: BreakerPhase::Closed {
                consecutive_failures: 0,
            },
            config,
            total_failures: 0,
            total_successes: 0,
            total_rejected_open: 0,
            total_ignored_client_errors: 0,
            open_transitions: 0,
            last_updated: now,
        }
    }

    fn snapshot(&self, endpoint: &str, now: Instant) -> WarmMcpCircuitBreakerEndpointSnapshot {
        let (state, consecutive_failures, half_open_probes_in_flight, retry_after_ms) =
            match self.phase {
                BreakerPhase::Closed {
                    consecutive_failures,
                } => ("closed", consecutive_failures, 0, None),
                BreakerPhase::Open {
                    opened_at,
                    cooldown,
                } => {
                    let elapsed = now.saturating_duration_since(opened_at);
                    if elapsed >= cooldown {
                        ("half_open_ready", self.config.failure_threshold, 0, Some(0))
                    } else {
                        let rem = cooldown
                            .saturating_sub(elapsed)
                            .as_millis()
                            .min(u64::MAX as u128) as u64;
                        ("open", self.config.failure_threshold, 0, Some(rem.max(1)))
                    }
                }
                BreakerPhase::HalfOpen {
                    in_flight_probes, ..
                } => (
                    "half_open",
                    self.config.failure_threshold,
                    in_flight_probes,
                    None,
                ),
            };
        WarmMcpCircuitBreakerEndpointSnapshot {
            endpoint: endpoint.to_string(),
            state: state.to_string(),
            consecutive_failures,
            total_failures: self.total_failures,
            total_successes: self.total_successes,
            total_rejected_open: self.total_rejected_open,
            total_ignored_client_errors: self.total_ignored_client_errors,
            open_transitions: self.open_transitions,
            half_open_probes_in_flight,
            retry_after_ms,
            failure_threshold: self.config.failure_threshold,
            open_cooldown_ms: self.config.open_cooldown_ms,
            half_open_max_probes: self.config.half_open_max_probes,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct WarmMcpCircuitBreakerEndpointSnapshot {
    pub(crate) endpoint: String,
    pub(crate) state: String,
    pub(crate) consecutive_failures: u32,
    pub(crate) total_failures: u64,
    pub(crate) total_successes: u64,
    pub(crate) total_rejected_open: u64,
    pub(crate) total_ignored_client_errors: u64,
    pub(crate) open_transitions: u64,
    pub(crate) half_open_probes_in_flight: u32,
    pub(crate) retry_after_ms: Option<u64>,
    pub(crate) failure_threshold: u32,
    pub(crate) open_cooldown_ms: u64,
    pub(crate) half_open_max_probes: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct WarmMcpCircuitBreakerAggregateCounts {
    pub(crate) total_endpoints: usize,
    pub(crate) closed_count: usize,
    pub(crate) open_count: usize,
    pub(crate) half_open_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct WarmMcpCircuitBreakerSummary {
    pub(crate) tracked_endpoints: usize,
    pub(crate) closed_count: usize,
    pub(crate) open_count: usize,
    pub(crate) half_open_count: usize,
    pub(crate) total_failures: u64,
    pub(crate) total_successes: u64,
    pub(crate) total_rejected_open: u64,
    pub(crate) total_ignored_client_errors: u64,
    pub(crate) open_transitions: u64,
    pub(crate) endpoints: Vec<WarmMcpCircuitBreakerEndpointSnapshot>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CircuitOpenError {
    pub(crate) endpoint: String,
    pub(crate) state: &'static str,
    pub(crate) retry_after_ms: u64,
    pub(crate) failure_threshold: u32,
    pub(crate) open_transitions: u64,
}

impl CircuitOpenError {
    pub(crate) fn into_app_error(self) -> AppError {
        let message = format!(
            "warm MCP circuit breaker is {} for {}; failing fast without downstream call (retry after {}ms)",
            self.state, self.endpoint, self.retry_after_ms
        );
        AppError::service_unavailable(message)
            .with_retryable_pre_execution_outcome(Some(self.retry_after_ms))
            .with_error_code("MCP_CIRCUIT_OPEN")
            .with_structured_details(json!({
                "code": "MCP_CIRCUIT_OPEN",
                "circuit_state": self.state,
                "endpoint": self.endpoint,
                "retry_after_ms": self.retry_after_ms,
                "failure_threshold": self.failure_threshold,
                "open_transitions": self.open_transitions,
                "retryable": true,
                "execution_outcome_known": true,
            }))
    }
}

pub(crate) struct CircuitBreakerPermit {
    registry: Arc<WarmMcpCircuitBreakerRegistry>,
    endpoint: String,
    config: WarmMcpCircuitBreakerConfig,
    half_open_generation: Option<u64>,
    settled: bool,
}

impl CircuitBreakerPermit {
    pub(crate) fn record_success(mut self) {
        self.settled = true;
        self.registry
            .record_success_at(&self.endpoint, self.half_open_generation, Instant::now());
    }

    /// Records an infrastructure/transport/5xx availability failure.
    /// Returns `true` if this failure caused the circuit to transition into `Open`.
    pub(crate) fn record_infrastructure_failure(mut self) -> bool {
        self.settled = true;
        self.registry.record_infrastructure_failure_at(
            &self.endpoint,
            self.config,
            self.half_open_generation,
            Instant::now(),
        )
    }

    /// Records a legitimate 4xx business/validation/auth/conflict/429 response.
    /// Does NOT increment failure counters or trip `Closed -> Open`.
    /// If this call was a `HalfOpen` probe, a clean HTTP 4xx/429 response proves the
    /// downstream server is reachable again, closing the circuit cleanly.
    pub(crate) fn record_non_tripping_outcome(mut self) {
        self.settled = true;
        self.registry.record_non_tripping_outcome_at(
            &self.endpoint,
            self.half_open_generation,
            Instant::now(),
        );
    }

    /// Releases the permit without mutating failure/success counters (e.g., pre-wire abort).
    pub(crate) fn release_without_effect(mut self) {
        self.settled = true;
        self.registry.release_aborted_probe(
            &self.endpoint,
            self.half_open_generation,
            Instant::now(),
        );
    }
}

impl Drop for CircuitBreakerPermit {
    fn drop(&mut self) {
        if !self.settled {
            self.registry.release_aborted_probe(
                &self.endpoint,
                self.half_open_generation,
                Instant::now(),
            );
        }
    }
}

pub(crate) struct WarmMcpCircuitBreakerRegistry {
    entries: Mutex<HashMap<String, EndpointCircuitEntry>>,
    /// Registry-wide monotonic generation counter for `HalfOpen` recovery cycles.
    /// Survives LRU eviction/recreation (>MAX_TRACKED_CIRCUIT_ENDPOINTS) so a late
    /// pre-eviction probe can never collide with a recreated entry's `HalfOpen` cycle.
    next_generation: AtomicU64,
}

impl WarmMcpCircuitBreakerRegistry {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(HashMap::new()),
            next_generation: AtomicU64::new(1),
        })
    }

    fn allocate_generation(&self) -> u64 {
        self.next_generation.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        endpoint: &str,
        config: WarmMcpCircuitBreakerConfig,
    ) -> Result<CircuitBreakerPermit, CircuitOpenError> {
        self.try_acquire_at(endpoint, config, Instant::now())
    }

    pub(crate) fn try_acquire_at(
        self: &Arc<Self>,
        endpoint: &str,
        config: WarmMcpCircuitBreakerConfig,
        now: Instant,
    ) -> Result<CircuitBreakerPermit, CircuitOpenError> {
        let normalized = normalize_endpoint_key(endpoint);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if !entries.contains_key(&normalized)
            && entries.len() >= MAX_TRACKED_CIRCUIT_ENDPOINTS
            && let Some(evict_key) = entries
                .iter()
                .filter(|(_, entry)| {
                    matches!(
                        entry.phase,
                        BreakerPhase::Closed {
                            consecutive_failures: 0
                        }
                    )
                })
                .min_by_key(|(_, entry)| entry.last_updated)
                .map(|(k, _)| k.clone())
                .or_else(|| {
                    entries
                        .iter()
                        .min_by_key(|(_, entry)| entry.last_updated)
                        .map(|(k, _)| k.clone())
                })
        {
            entries.remove(&evict_key);
        }
        let entry = entries
            .entry(normalized.clone())
            .or_insert_with(|| EndpointCircuitEntry::new(config, now));
        entry.config = config;
        entry.last_updated = now;

        match entry.phase {
            BreakerPhase::Closed { .. } => Ok(CircuitBreakerPermit {
                registry: Arc::clone(self),
                endpoint: normalized,
                config,
                half_open_generation: None,
                settled: false,
            }),
            BreakerPhase::Open {
                opened_at,
                cooldown,
            } => {
                let elapsed = now.saturating_duration_since(opened_at);
                if elapsed < cooldown {
                    entry.total_rejected_open = entry.total_rejected_open.saturating_add(1);
                    let remaining_ms = cooldown
                        .saturating_sub(elapsed)
                        .as_millis()
                        .min(u64::MAX as u128) as u64;
                    return Err(CircuitOpenError {
                        endpoint: normalized,
                        state: "open",
                        retry_after_ms: remaining_ms.max(1),
                        failure_threshold: config.failure_threshold,
                        open_transitions: entry.open_transitions,
                    });
                }
                let generation = self.allocate_generation();
                entry.phase = BreakerPhase::HalfOpen {
                    generation,
                    in_flight_probes: 1,
                    succeeded_probes: 0,
                    max_probes: config.half_open_max_probes.max(1),
                };
                Ok(CircuitBreakerPermit {
                    registry: Arc::clone(self),
                    endpoint: normalized,
                    config,
                    half_open_generation: Some(generation),
                    settled: false,
                })
            }
            BreakerPhase::HalfOpen {
                generation,
                ref mut in_flight_probes,
                succeeded_probes,
                max_probes,
            } => {
                if in_flight_probes.saturating_add(succeeded_probes) < max_probes.max(1) {
                    *in_flight_probes = in_flight_probes.saturating_add(1);
                    Ok(CircuitBreakerPermit {
                        registry: Arc::clone(self),
                        endpoint: normalized,
                        config,
                        half_open_generation: Some(generation),
                        settled: false,
                    })
                } else {
                    entry.total_rejected_open = entry.total_rejected_open.saturating_add(1);
                    let retry_after_ms = (config.open_cooldown_ms / 4).clamp(50, 1_000);
                    Err(CircuitOpenError {
                        endpoint: normalized,
                        state: "half_open",
                        retry_after_ms,
                        failure_threshold: config.failure_threshold,
                        open_transitions: entry.open_transitions,
                    })
                }
            }
        }
    }

    fn record_success_at(&self, endpoint: &str, half_open_generation: Option<u64>, now: Instant) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = entries.get_mut(endpoint) else {
            return;
        };
        if let Some(permit_gen) = half_open_generation {
            match entry.phase {
                BreakerPhase::HalfOpen {
                    generation,
                    ref mut in_flight_probes,
                    ref mut succeeded_probes,
                    max_probes,
                } if generation == permit_gen => {
                    entry.total_successes = entry.total_successes.saturating_add(1);
                    entry.last_updated = now;
                    *in_flight_probes = in_flight_probes.saturating_sub(1);
                    *succeeded_probes = succeeded_probes.saturating_add(1);
                    if *succeeded_probes >= max_probes.max(1) {
                        entry.phase = BreakerPhase::Closed {
                            consecutive_failures: 0,
                        };
                    }
                }
                _ => {
                    // Stale HalfOpen probe from an earlier recovery cycle (or after transition):
                    // ignore completely so it cannot mutate a newer cycle's probe counts or state.
                }
            }
            return;
        }
        entry.total_successes = entry.total_successes.saturating_add(1);
        entry.last_updated = now;
        if let BreakerPhase::Closed {
            ref mut consecutive_failures,
        } = entry.phase
        {
            *consecutive_failures = 0;
        }
    }

    fn record_infrastructure_failure_at(
        &self,
        endpoint: &str,
        config: WarmMcpCircuitBreakerConfig,
        half_open_generation: Option<u64>,
        now: Instant,
    ) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(permit_gen) = half_open_generation {
            let Some(entry) = entries.get_mut(endpoint) else {
                return false;
            };
            match entry.phase {
                BreakerPhase::HalfOpen {
                    generation,
                    ref mut in_flight_probes,
                    ..
                } if generation == permit_gen => {
                    entry.config = config;
                    entry.total_failures = entry.total_failures.saturating_add(1);
                    entry.last_updated = now;
                    *in_flight_probes = in_flight_probes.saturating_sub(1);
                    entry.phase = BreakerPhase::Open {
                        opened_at: now,
                        cooldown: config.open_cooldown(),
                    };
                    entry.open_transitions = entry.open_transitions.saturating_add(1);
                    return true;
                }
                _ => {
                    // Ignore stale HalfOpen probe failure from an older recovery cycle.
                    return false;
                }
            }
        }

        let entry = entries
            .entry(endpoint.to_string())
            .or_insert_with(|| EndpointCircuitEntry::new(config, now));
        entry.config = config;
        entry.total_failures = entry.total_failures.saturating_add(1);
        entry.last_updated = now;

        match entry.phase {
            BreakerPhase::Closed {
                ref mut consecutive_failures,
            } => {
                *consecutive_failures = consecutive_failures.saturating_add(1);
                if *consecutive_failures >= config.failure_threshold.max(1) {
                    entry.phase = BreakerPhase::Open {
                        opened_at: now,
                        cooldown: config.open_cooldown(),
                    };
                    entry.open_transitions = entry.open_transitions.saturating_add(1);
                    return true;
                }
                false
            }
            BreakerPhase::HalfOpen { .. } | BreakerPhase::Open { .. } => {
                // Late failure from a pre-open Closed-phase call must not prematurely re-open a newer HalfOpen cycle.
                false
            }
        }
    }

    fn record_non_tripping_outcome_at(
        &self,
        endpoint: &str,
        half_open_generation: Option<u64>,
        now: Instant,
    ) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = entries.get_mut(endpoint) else {
            return;
        };
        if let Some(permit_gen) = half_open_generation {
            if let BreakerPhase::HalfOpen {
                generation,
                ref mut in_flight_probes,
                ref mut succeeded_probes,
                max_probes,
            } = entry.phase
                && generation == permit_gen
            {
                entry.total_ignored_client_errors =
                    entry.total_ignored_client_errors.saturating_add(1);
                entry.last_updated = now;
                *in_flight_probes = in_flight_probes.saturating_sub(1);
                *succeeded_probes = succeeded_probes.saturating_add(1);
                if *succeeded_probes >= max_probes.max(1) {
                    entry.phase = BreakerPhase::Closed {
                        consecutive_failures: 0,
                    };
                }
            }
            return;
        }
        entry.total_ignored_client_errors = entry.total_ignored_client_errors.saturating_add(1);
        entry.last_updated = now;
    }

    fn release_aborted_probe(
        &self,
        endpoint: &str,
        half_open_generation: Option<u64>,
        now: Instant,
    ) {
        let Some(permit_gen) = half_open_generation else {
            return;
        };
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = entries.get_mut(endpoint) else {
            return;
        };
        if let BreakerPhase::HalfOpen {
            generation,
            ref mut in_flight_probes,
            ..
        } = entry.phase
            && generation == permit_gen
        {
            entry.last_updated = now;
            *in_flight_probes = in_flight_probes.saturating_sub(1);
        }
    }

    pub(crate) fn snapshot_for_endpoint(
        &self,
        endpoint: &str,
    ) -> WarmMcpCircuitBreakerEndpointSnapshot {
        self.snapshot_for_endpoint_at(endpoint, Instant::now())
    }

    pub(crate) fn snapshot_for_endpoint_at(
        &self,
        endpoint: &str,
        now: Instant,
    ) -> WarmMcpCircuitBreakerEndpointSnapshot {
        let normalized = normalize_endpoint_key(endpoint);
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = entries.get(&normalized) {
            return entry.snapshot(&normalized, now);
        }
        let defaults = WarmMcpCircuitBreakerConfig::from_env();
        WarmMcpCircuitBreakerEndpointSnapshot {
            endpoint: normalized,
            state: "closed".to_string(),
            consecutive_failures: 0,
            total_failures: 0,
            total_successes: 0,
            total_rejected_open: 0,
            total_ignored_client_errors: 0,
            open_transitions: 0,
            half_open_probes_in_flight: 0,
            retry_after_ms: None,
            failure_threshold: defaults.failure_threshold,
            open_cooldown_ms: defaults.open_cooldown_ms,
            half_open_max_probes: defaults.half_open_max_probes,
        }
    }

    pub(crate) fn summary(&self) -> WarmMcpCircuitBreakerSummary {
        let now = Instant::now();
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut endpoints: Vec<WarmMcpCircuitBreakerEndpointSnapshot> = entries
            .iter()
            .map(|(endpoint, entry)| entry.snapshot(endpoint, now))
            .collect();
        endpoints.sort_by(|a, b| a.endpoint.cmp(&b.endpoint));

        let mut closed_count = 0usize;
        let mut open_count = 0usize;
        let mut half_open_count = 0usize;
        let mut total_failures = 0u64;
        let mut total_successes = 0u64;
        let mut total_rejected_open = 0u64;
        let mut total_ignored_client_errors = 0u64;
        let mut open_transitions = 0u64;

        for ep in &endpoints {
            match ep.state.as_str() {
                "open" => open_count += 1,
                "half_open" | "half_open_ready" => half_open_count += 1,
                _ => closed_count += 1,
            }
            total_failures = total_failures.saturating_add(ep.total_failures);
            total_successes = total_successes.saturating_add(ep.total_successes);
            total_rejected_open = total_rejected_open.saturating_add(ep.total_rejected_open);
            total_ignored_client_errors =
                total_ignored_client_errors.saturating_add(ep.total_ignored_client_errors);
            open_transitions = open_transitions.saturating_add(ep.open_transitions);
        }

        WarmMcpCircuitBreakerSummary {
            tracked_endpoints: endpoints.len(),
            closed_count,
            open_count,
            half_open_count,
            total_failures,
            total_successes,
            total_rejected_open,
            total_ignored_client_errors,
            open_transitions,
            endpoints,
        }
    }

    /// Aggregate-only circuit counts safe for unauthenticated readiness surfaces (`/readyz`):
    /// omits all endpoint URLs, hostnames, and per-endpoint failure/activity counters.
    pub(crate) fn aggregate_counts(&self) -> WarmMcpCircuitBreakerAggregateCounts {
        let now = Instant::now();
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let mut closed_count = 0usize;
        let mut open_count = 0usize;
        let mut half_open_count = 0usize;
        for (endpoint, entry) in entries.iter() {
            match entry.snapshot(endpoint, now).state.as_str() {
                "open" => open_count += 1,
                "half_open" | "half_open_ready" => half_open_count += 1,
                _ => closed_count += 1,
            }
        }
        WarmMcpCircuitBreakerAggregateCounts {
            total_endpoints: entries.len(),
            closed_count,
            open_count,
            half_open_count,
        }
    }

    #[cfg(test)]
    pub(crate) fn reset_endpoint(&self, endpoint: &str) {
        let normalized = normalize_endpoint_key(endpoint);
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.remove(&normalized);
    }
}

fn normalize_endpoint_key(endpoint: &str) -> String {
    endpoint.trim().to_string()
}

pub(crate) fn global_warm_mcp_circuit_breaker() -> &'static Arc<WarmMcpCircuitBreakerRegistry> {
    static BREAKER: OnceLock<Arc<WarmMcpCircuitBreakerRegistry>> = OnceLock::new();
    BREAKER.get_or_init(WarmMcpCircuitBreakerRegistry::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_errors_never_trip_breaker_while_infra_failures_transition_closed_open_half_open_closed()
     {
        let registry = WarmMcpCircuitBreakerRegistry::new();
        let cfg = WarmMcpCircuitBreakerConfig {
            failure_threshold: 3,
            open_cooldown_ms: 200,
            half_open_max_probes: 1,
        };
        let ep = "http://127.0.0.1:49999/mcp";
        let t0 = Instant::now();

        // 10 consecutive 4xx/409/429 business/client errors must NEVER trip the breaker.
        for _ in 0..10 {
            let permit = registry
                .try_acquire_at(ep, cfg, t0)
                .expect("4xx must never open breaker");
            permit.record_non_tripping_outcome();
        }
        let snap = registry.snapshot_for_endpoint_at(ep, t0);
        assert_eq!(snap.state, "closed");
        assert_eq!(snap.consecutive_failures, 0);
        assert_eq!(snap.total_ignored_client_errors, 10);

        // 3 consecutive infrastructure failures trip Closed -> Open.
        for i in 0..3 {
            let permit = registry
                .try_acquire_at(ep, cfg, t0)
                .expect("closed before threshold");
            let tripped = permit.record_infrastructure_failure();
            assert_eq!(tripped, i == 2);
        }
        let open_snap = registry.snapshot_for_endpoint_at(ep, t0);
        assert_eq!(open_snap.state, "open");
        assert_eq!(open_snap.open_transitions, 1);

        // While Open (before cooldown), fail fast immediately with MCP_CIRCUIT_OPEN (NOT OutcomeUnknown).
        let open_err = registry
            .try_acquire_at(ep, cfg, t0 + Duration::from_millis(50))
            .err()
            .expect("must reject while open");
        assert_eq!(open_err.state, "open");
        assert!(open_err.retry_after_ms >= 100 && open_err.retry_after_ms <= 200);
        let app_err = open_err.into_app_error();
        assert_eq!(app_err.error_code.as_deref(), Some("MCP_CIRCUIT_OPEN"));
        assert!(app_err.execution_outcome_known);
        assert!(app_err.execution_retry_safe);

        // After cooldown elapses, transitions to HalfOpen allowing 1 probe.
        let t_probe = t0 + Duration::from_millis(250);
        let probe = registry
            .try_acquire_at(ep, cfg, t_probe)
            .expect("first probe admitted in HalfOpen");
        assert!(probe.half_open_generation.is_some());

        // Second concurrent call while probe is in flight fails fast.
        let busy = registry
            .try_acquire_at(ep, cfg, t_probe)
            .err()
            .expect("second concurrent probe must fail fast");
        assert_eq!(busy.state, "half_open");

        // Probe failure re-opens the circuit cleanly.
        assert!(probe.record_infrastructure_failure());
        let reopened = registry.snapshot_for_endpoint_at(ep, Instant::now());
        assert_eq!(reopened.state, "open");
        assert_eq!(reopened.open_transitions, 2);

        // Wait cooldown again (simulated via future Instant), probe succeeds -> Closed!
        let t_recover = Instant::now() + Duration::from_millis(300);
        let recover_probe = registry
            .try_acquire_at(ep, cfg, t_recover)
            .expect("recovery probe admitted");
        recover_probe.record_success();

        let closed = registry.snapshot_for_endpoint_at(ep, t_recover);
        assert_eq!(closed.state, "closed");
        assert_eq!(closed.consecutive_failures, 0);
        assert_eq!(closed.total_successes, 1);
    }

    #[test]
    fn dropped_half_open_probe_releases_slot_without_deadlock() {
        let registry = WarmMcpCircuitBreakerRegistry::new();
        let cfg = WarmMcpCircuitBreakerConfig {
            failure_threshold: 1,
            open_cooldown_ms: 100,
            half_open_max_probes: 1,
        };
        let ep = "http://127.0.0.1:49998/mcp";
        let t0 = Instant::now();
        let p = registry.try_acquire_at(ep, cfg, t0).expect("initial");
        assert!(p.record_infrastructure_failure());

        let t1 = Instant::now() + Duration::from_millis(150);
        {
            let _cancelled_probe = registry.try_acquire_at(ep, cfg, t1).expect("probe 1");
            // Dropped without settling!
        }
        // Next probe MUST be admitted (no leaked in_flight_probes slot).
        let probe2 = registry
            .try_acquire_at(ep, cfg, t1)
            .expect("probe 2 admitted after cancelled probe dropped");
        probe2.record_success();
        assert_eq!(registry.snapshot_for_endpoint_at(ep, t1).state, "closed");
    }

    #[test]
    fn half_open_stale_probe_from_previous_cycle_cannot_close_or_reopen_newer_cycle() {
        let registry = WarmMcpCircuitBreakerRegistry::new();
        let cfg = WarmMcpCircuitBreakerConfig {
            failure_threshold: 1,
            open_cooldown_ms: 100,
            half_open_max_probes: 2,
        };
        let ep = "http://127.0.0.1:49997/mcp";

        // Trip breaker Closed -> Open.
        let initial = registry
            .try_acquire_at(ep, cfg, Instant::now())
            .expect("initial");
        assert!(initial.record_infrastructure_failure());

        // Recovery cycle 1 (generation 1): acquire probes A and B.
        let t_cycle1 = Instant::now() + Duration::from_millis(150);
        let probe_a = registry
            .try_acquire_at(ep, cfg, t_cycle1)
            .expect("cycle 1 probe A");
        let probe_b = registry
            .try_acquire_at(ep, cfg, t_cycle1)
            .expect("cycle 1 probe B");
        assert_eq!(probe_a.half_open_generation, Some(1));
        assert_eq!(probe_b.half_open_generation, Some(1));

        // Probe A fails -> re-opens circuit while Probe B is still in flight.
        assert!(probe_a.record_infrastructure_failure());
        let reopened = registry.snapshot_for_endpoint_at(ep, Instant::now());
        assert_eq!(reopened.state, "open");
        assert_eq!(reopened.open_transitions, 2);

        // Recovery cycle 2 (generation 2): after cooldown, acquire probes C and D.
        let t_cycle2 = Instant::now() + Duration::from_millis(200);
        let probe_c = registry
            .try_acquire_at(ep, cfg, t_cycle2)
            .expect("cycle 2 probe C");
        let probe_d = registry
            .try_acquire_at(ep, cfg, t_cycle2)
            .expect("cycle 2 probe D");
        assert_eq!(probe_c.half_open_generation, Some(2));
        assert_eq!(probe_d.half_open_generation, Some(2));

        // Stale Probe B (cycle 1) finishes with success -> MUST be ignored in cycle 2!
        probe_b.record_success();
        let snap_after_stale_b = registry.snapshot_for_endpoint_at(ep, t_cycle2);
        assert_eq!(snap_after_stale_b.state, "half_open");
        assert_eq!(
            snap_after_stale_b.half_open_probes_in_flight, 2,
            "stale cycle 1 probe success must NOT decrement cycle 2 in_flight_probes"
        );

        // Probe C (cycle 2) succeeds -> circuit MUST STILL be HalfOpen while Probe D is pending!
        probe_c.record_success();
        let snap_after_c = registry.snapshot_for_endpoint_at(ep, t_cycle2);
        assert_eq!(
            snap_after_c.state, "half_open",
            "cycle 2 must remain HalfOpen until BOTH C and D succeed (stale B must not count)"
        );
        assert_eq!(snap_after_c.half_open_probes_in_flight, 1);

        // Probe D (cycle 2) succeeds -> now both cycle-2 probes succeeded -> Closed!
        probe_d.record_success();
        let snap_closed = registry.snapshot_for_endpoint_at(ep, t_cycle2);
        assert_eq!(snap_closed.state, "closed");
        assert_eq!(snap_closed.consecutive_failures, 0);

        // Also verify stale cycle-3 failure or drop cannot re-open or decrement cycle-4!
        let trip2 = registry
            .try_acquire_at(ep, cfg, Instant::now())
            .expect("trip2");
        assert!(trip2.record_infrastructure_failure());
        let t_cycle3 = Instant::now() + Duration::from_millis(150);
        let c3_fail = registry
            .try_acquire_at(ep, cfg, t_cycle3)
            .expect("cycle 3 probe 1");
        let c3_stale_fail = registry
            .try_acquire_at(ep, cfg, t_cycle3)
            .expect("cycle 3 probe 2");
        assert!(c3_fail.record_infrastructure_failure());

        let t_cycle4 = Instant::now() + Duration::from_millis(200);
        let c4_a = registry
            .try_acquire_at(ep, cfg, t_cycle4)
            .expect("cycle 4 probe A");
        let c4_b = registry
            .try_acquire_at(ep, cfg, t_cycle4)
            .expect("cycle 4 probe B");
        assert_eq!(c4_a.half_open_generation, Some(4));
        assert!(
            !c3_stale_fail.record_infrastructure_failure(),
            "stale cycle 3 probe failure must NOT re-open cycle 4"
        );
        let snap_c4 = registry.snapshot_for_endpoint_at(ep, t_cycle4);
        assert_eq!(snap_c4.state, "half_open");
        assert_eq!(snap_c4.half_open_probes_in_flight, 2);

        c4_a.record_success();
        c4_b.record_success();
        assert_eq!(
            registry.snapshot_for_endpoint_at(ep, t_cycle4).state,
            "closed"
        );
    }

    #[test]
    fn half_open_stale_probe_ignored_after_lru_eviction_and_recreation() {
        let registry = WarmMcpCircuitBreakerRegistry::new();
        let cfg = WarmMcpCircuitBreakerConfig {
            failure_threshold: 1,
            open_cooldown_ms: 100,
            half_open_max_probes: 2,
        };
        let target_ep = "http://127.0.0.1:49996/mcp";
        let base_t = Instant::now();

        // 1. Trip target endpoint, enter HalfOpen cycle 1, acquire probes A and B.
        let p0 = registry
            .try_acquire_at(target_ep, cfg, base_t)
            .expect("initial");
        assert!(p0.record_infrastructure_failure());

        let t_cycle1 = Instant::now() + Duration::from_millis(150);
        let probe_a = registry
            .try_acquire_at(target_ep, cfg, t_cycle1)
            .expect("pre-eviction probe A");
        let probe_b = registry
            .try_acquire_at(target_ep, cfg, t_cycle1)
            .expect("pre-eviction probe B");
        let pre_eviction_gen = probe_b
            .half_open_generation
            .expect("probe B has generation");

        // Probe A fails -> target returns to Open while Probe B is still in flight.
        assert!(probe_a.record_infrastructure_failure());

        // 2. Evict target_ep via LRU capacity overflow (>256 newer endpoints, all tripped so
        //    the oldest Open entry — target_ep — is guaranteed evicted!).
        let t_fill = Instant::now() + Duration::from_millis(10);
        for i in 0..(MAX_TRACKED_CIRCUIT_ENDPOINTS + 5) {
            let other_ep = format!("http://127.0.0.1:{}/mcp", 51000 + i);
            let p = registry
                .try_acquire_at(&other_ep, cfg, t_fill + Duration::from_millis(i as u64))
                .expect("other endpoint acquire");
            let _ = p.record_infrastructure_failure();
        }
        assert_eq!(
            registry
                .snapshot_for_endpoint_at(target_ep, t_fill + Duration::from_secs(5))
                .state,
            "closed",
            "target_ep must have been evicted from LRU table"
        );

        // 3. Recreate target_ep, trip it again, and enter a brand-new HalfOpen cycle (probes C & D).
        let t_recreate = Instant::now() + Duration::from_secs(10);
        let p_new = registry
            .try_acquire_at(target_ep, cfg, t_recreate)
            .expect("recreated target acquire");
        assert!(p_new.record_infrastructure_failure());

        let t_cycle2 = Instant::now() + Duration::from_millis(200);
        let probe_c = registry
            .try_acquire_at(target_ep, cfg, t_cycle2)
            .expect("recreated probe C");
        let probe_d = registry
            .try_acquire_at(target_ep, cfg, t_cycle2)
            .expect("recreated probe D");
        let post_eviction_gen = probe_c
            .half_open_generation
            .expect("probe C has generation");
        assert!(
            post_eviction_gen > pre_eviction_gen,
            "registry-wide AtomicU64 generation must strictly increase across LRU eviction/recreation"
        );

        // 4. Late pre-eviction Probe B finishes with success -> MUST be ignored in recreated cycle!
        probe_b.record_success();
        let snap_after_stale = registry.snapshot_for_endpoint_at(target_ep, t_cycle2);
        assert_eq!(snap_after_stale.state, "half_open");
        assert_eq!(
            snap_after_stale.half_open_probes_in_flight, 2,
            "pre-eviction stale probe must NOT decrement recreated entry in_flight_probes"
        );

        // Probe C succeeds -> circuit MUST STILL be HalfOpen while Probe D is active!
        probe_c.record_success();
        let snap_after_c = registry.snapshot_for_endpoint_at(target_ep, t_cycle2);
        assert_eq!(snap_after_c.state, "half_open");
        assert_eq!(snap_after_c.half_open_probes_in_flight, 1);

        // Probe D succeeds -> closes recreated entry cleanly!
        probe_d.record_success();
        assert_eq!(
            registry.snapshot_for_endpoint_at(target_ep, t_cycle2).state,
            "closed"
        );
    }
}
