"""Pacer configuration: environment-driven (PACER_*), no config files."""
from __future__ import annotations

import os
from dataclasses import dataclass

# Pacer home = the project directory (parent of this package).  Used only to
# resolve the *default* SQLite path so it does not silently depend on CWD
# (found in the P0 review: a relative "pacer.db" landed in whatever directory
# the process happened to start from, often a cloud-synced Desktop folder).
PACER_HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

DEFAULT_DB_PATH = os.path.join(PACER_HOME, "pacer.db")


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, str(default)))


def _env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, str(default)))


def _env_bool(name: str, default: bool) -> bool:
    v = os.environ.get(name)
    if v is None:
        return default
    return v.strip().lower() in ("1", "true", "yes", "on")


def resolve_path(path: str) -> str:
    """Make a configured path absolute (relative paths resolve against CWD)."""
    return path if os.path.isabs(path) else os.path.abspath(path)


@dataclass(frozen=True)
class Config:
    host: str
    port: int
    engine_base: str
    max_in_flight: int
    pace_ms: int
    aging_seconds: float
    max_wait_seconds: float
    kv_high: float
    kv_low: float
    kv_poll_seconds: float
    length_routing: bool
    db_path: str
    log_file: str
    upstream_timeout: float
    # --- P0 hardening knobs (all defaulted; old env configs keep working) ---
    max_body_bytes: int = 8 * 1024 * 1024       # M3: 413 above this
    max_queue_wait_seconds: float = 300.0       # M5: 503 + Retry-After past this
    queue_retry_after_seconds: float = 5.0      # M5: Retry-After value
    stall_seconds: float = 60.0                 # M9: saturated+no-release -> stall
    ready_max_queue_depth: int = 500            # M9: /readyz queue-depth guard
    forward_stall_seconds: float = 5.0          # E122: released->forward watchdog
    # --- P1 hardening knobs (all defaulted; old env configs keep working) ---
    terminal_ttl_seconds: float = 86400.0       # M2: terminal rows kept this long
    # --- E127/S4: cold-prefix awareness (all defaulted; hot path unchanged) ---
    # Detected from the engine's prefix-cache counters.  When prefix reuse
    # collapses the engine turns prefill-bound and extra in-flight requests only
    # grow the engine's *internal* waiting queue (S4: 50 distinct 8K docs ->
    # 24.9% hit rate, engine waiting peak 6, prefill mean x9.9), so the
    # in-flight cap is lowered while the cold state lasts.
    cold_adapt_enabled: bool = True             # PACER_COLD_ADAPT_ENABLED
    cold_hit_threshold: float = 0.60            # PACER_COLD_HIT_THRESHOLD
    cold_hit_recover: float = 0.80              # PACER_COLD_HIT_RECOVER
    cold_max_in_flight: int = 12                # PACER_COLD_MAX_IN_FLIGHT
    cold_window_seconds: float = 60.0           # PACER_COLD_WINDOW_SECONDS
    cold_windows: int = 2                       # PACER_COLD_WINDOWS
    cold_out_tokens_prior: int = 256            # PACER_COLD_OUT_TOKENS_PRIOR
    # --- E129: cold drain-gate (all defaulted; hot path unchanged) ---
    # E128 proved the cold in-flight cap is not what parks requests (cap 16 ->
    # waiting 0.39, cap 12 -> 0.41): the engine parks whatever does not fit one
    # prefill step.  So in cold mode Pacer stops releasing new work while the
    # engine still reports `num_requests_waiting > 0` and resumes on the first
    # poll that reports 0, keeping the original `pace_ms` rhythm, with a
    # per-task maximum hold so a stuck engine cannot stall the queue.
    drain_gate_enabled: bool = True             # PACER_DRAIN_GATE_ENABLED
    drain_max_hold_seconds: float = 30.0        # PACER_DRAIN_MAX_HOLD_SECONDS
    drain_waiting_threshold: int = 0            # PACER_DRAIN_WAITING_THRESHOLD

    @classmethod
    def from_env(cls) -> "Config":
        cfg = cls(
            host=_env("PACER_HOST", "127.0.0.1"),
            port=_env_int("PACER_PORT", 6020),
            engine_base=_env("PACER_ENGINE_BASE", "http://127.0.0.1:6017").rstrip("/"),
            max_in_flight=_env_int("PACER_MAX_IN_FLIGHT", 12),
            pace_ms=_env_int("PACER_PACE_MS", 750),
            aging_seconds=_env_float("PACER_AGING_SECONDS", 60.0),
            max_wait_seconds=_env_float("PACER_MAX_WAIT_SECONDS", 600.0),
            kv_high=_env_float("PACER_KV_HIGH", 0.80),
            kv_low=_env_float("PACER_KV_LOW", 0.70),
            kv_poll_seconds=_env_float("PACER_KV_POLL_SECONDS", 2.0),
            length_routing=_env_bool("PACER_LENGTH_ROUTING", True),
            db_path=resolve_path(_env("PACER_DB_PATH", DEFAULT_DB_PATH)),
            log_file=_env("PACER_LOG_FILE", "logs/pacer.log"),
            upstream_timeout=_env_float("PACER_UPSTREAM_TIMEOUT", 600.0),
            max_body_bytes=_env_int("PACER_MAX_BODY_BYTES", 8 * 1024 * 1024),
            max_queue_wait_seconds=_env_float("PACER_MAX_QUEUE_WAIT_SECONDS", 300.0),
            queue_retry_after_seconds=_env_float(
                "PACER_QUEUE_RETRY_AFTER_SECONDS", 5.0),
            stall_seconds=_env_float("PACER_STALL_SECONDS", 60.0),
            ready_max_queue_depth=_env_int("PACER_READY_MAX_QUEUE_DEPTH", 500),
            forward_stall_seconds=_env_float("PACER_FORWARD_STALL_SECONDS", 5.0),
            terminal_ttl_seconds=_env_float("PACER_TERMINAL_TTL_SECONDS", 86400.0),
            cold_adapt_enabled=_env_bool("PACER_COLD_ADAPT_ENABLED", True),
            cold_hit_threshold=_env_float("PACER_COLD_HIT_THRESHOLD", 0.60),
            cold_hit_recover=_env_float("PACER_COLD_HIT_RECOVER", 0.80),
            cold_max_in_flight=_env_int("PACER_COLD_MAX_IN_FLIGHT", 12),
            cold_window_seconds=_env_float("PACER_COLD_WINDOW_SECONDS", 60.0),
            cold_windows=_env_int("PACER_COLD_WINDOWS", 2),
            cold_out_tokens_prior=_env_int("PACER_COLD_OUT_TOKENS_PRIOR", 256),
            drain_gate_enabled=_env_bool("PACER_DRAIN_GATE_ENABLED", True),
            drain_max_hold_seconds=_env_float(
                "PACER_DRAIN_MAX_HOLD_SECONDS", 30.0),
            drain_waiting_threshold=_env_int(
                "PACER_DRAIN_WAITING_THRESHOLD", 0),
        )
        if cfg.kv_low >= cfg.kv_high:
            raise ValueError(
                f"PACER_KV_LOW ({cfg.kv_low}) must be < PACER_KV_HIGH ({cfg.kv_high})"
            )
        if cfg.max_in_flight < 1:
            raise ValueError("PACER_MAX_IN_FLIGHT must be >= 1")
        if cfg.pace_ms < 0:
            raise ValueError("PACER_PACE_MS must be >= 0")
        if cfg.forward_stall_seconds <= 0:
            raise ValueError("PACER_FORWARD_STALL_SECONDS must be > 0")
        if cfg.terminal_ttl_seconds <= 0:
            raise ValueError("PACER_TERMINAL_TTL_SECONDS must be > 0")
        # E127/S4 cold-prefix knobs
        if not (0.0 < cfg.cold_hit_threshold < cfg.cold_hit_recover <= 1.0):
            raise ValueError(
                "PACER_COLD_HIT_THRESHOLD must satisfy 0 < threshold < "
                f"recover <= 1 (got {cfg.cold_hit_threshold} / {cfg.cold_hit_recover})"
            )
        if cfg.cold_max_in_flight < 1:
            raise ValueError("PACER_COLD_MAX_IN_FLIGHT must be >= 1")
        if cfg.cold_window_seconds <= 0:
            raise ValueError("PACER_COLD_WINDOW_SECONDS must be > 0")
        if cfg.cold_windows < 1:
            raise ValueError("PACER_COLD_WINDOWS must be >= 1")
        if cfg.cold_out_tokens_prior < 1:
            raise ValueError("PACER_COLD_OUT_TOKENS_PRIOR must be >= 1")
        # E129 cold drain-gate knobs
        if cfg.drain_max_hold_seconds <= 0:
            raise ValueError("PACER_DRAIN_MAX_HOLD_SECONDS must be > 0")
        if cfg.drain_waiting_threshold < 0:
            raise ValueError("PACER_DRAIN_WAITING_THRESHOLD must be >= 0")
        return cfg
