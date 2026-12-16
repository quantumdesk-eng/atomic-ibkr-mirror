"""Chapter 3: Zero-dependency Atomic Windows NTFS JSON Mirror & IBKR 1100/1101 State Machine.

MIT Licensed standalone infrastructure primitive. Uses only the Python standard library.
"""

from __future__ import annotations

import json
import os
import random
import tempfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

TRANSIENT_WINERRORS = {5, 32, 33}

UNHEALTHY_GATEWAY_STATES = {
    "DISCONNECTED",
    "DEGRADED_WAN_LOST",
    "RESUBSCRIBE_REQUIRED",
}


def _is_transient_ntfs_lock(exc: BaseException) -> bool:
    if isinstance(exc, PermissionError):
        return True
    if isinstance(exc, OSError) and getattr(exc, "winerror", None) in TRANSIENT_WINERRORS:
        return True
    return False


def cleanup_orphan_temp_files(directory: str | Path, max_age_sec: float = 60.0) -> int:
    """Removes leftover .tmp files older than max_age_sec after hard power loss."""
    folder = Path(directory)
    if not folder.exists():
        return 0
    now = time.time()
    removed = 0
    for item in folder.glob(".*.tmp"):
        try:
            if (now - item.stat().st_mtime) >= max_age_sec:
                item.unlink(missing_ok=True)
                removed += 1
        except OSError:
            continue
    return removed


def atomic_write_json(
    target_path: str | Path,
    payload: dict[str, Any],
    max_retries: int = 25,
    base_backoff_sec: float = 0.004,
) -> None:
    """Atomically writes JSON on Windows NTFS via same-volume temp-write, fsync, and jittered os.replace."""
    target = Path(target_path)
    target.parent.mkdir(parents=True, exist_ok=True)

    serialized = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False).encode("utf-8")

    tmp_name = f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    tmp_path = target.parent / tmp_name

    fd = os.open(str(tmp_path), os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(serialized)
            f.flush()
            os.fsync(f.fileno())
        last_err: BaseException | None = None
        for attempt in range(max_retries):
            try:
                os.replace(str(tmp_path), str(target))
                return
            except OSError as exc:
                if not _is_transient_ntfs_lock(exc) or attempt == max_retries - 1:
                    raise
                last_err = exc
                cap = min(0.150, base_backoff_sec * (1.55 ** attempt))
                time.sleep(random.uniform(base_backoff_sec, cap))
        if last_err:
            raise last_err
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass


def atomic_read_json(
    target_path: str | Path,
    max_retries: int = 25,
    base_backoff_sec: float = 0.004,
) -> dict[str, Any] | None:
    """Reads an atomically mirrored JSON file with symmetric NTFS sharing-violation backoff."""
    target = Path(target_path)
    if not target.exists():
        return None

    for attempt in range(max_retries):
        try:
            raw_bytes = target.read_bytes()
            if not raw_bytes:
                raise ValueError("Transient empty read")
            return json.loads(raw_bytes.decode("utf-8"))
        except FileNotFoundError:
            return None
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            if isinstance(exc, OSError) and not _is_transient_ntfs_lock(exc):
                raise
            if attempt == max_retries - 1:
                raise
            cap = min(0.150, base_backoff_sec * (1.55 ** attempt))
            time.sleep(random.uniform(base_backoff_sec, cap))
    return None


def evaluate_mirror_freshness(
    payload: dict[str, Any] | None,
    max_age_ms: int = 5000,
    allow_simulation: bool = False,
    now_utc: datetime | None = None,
) -> tuple[bool, int, str]:
    """Evaluates end-to-end snapshot age and IBKR gateway health state."""
    if not payload:
        return False, -1, "MIRROR_MISSING_OR_EMPTY"

    gw_status = str(payload.get("gateway_status", "DISCONNECTED")).upper()
    if gw_status == "SIMULATION_OFFLINE" and not allow_simulation:
        return False, 0, "SIMULATION_NOT_ALLOWED"

    if gw_status in UNHEALTHY_GATEWAY_STATES:
        return False, 0, f"GATEWAY_UNHEALTHY:{gw_status}"

    hb_raw = payload.get("heartbeat_utc")
    if not hb_raw or not isinstance(hb_raw, str):
        return False, -1, "HEARTBEAT_FIELD_MISSING"

    try:
        hb_dt = datetime.fromisoformat(hb_raw.replace("Z", "+00:00"))
        if hb_dt.tzinfo is None:
            hb_dt = hb_dt.replace(tzinfo=UTC)
    except ValueError:
        return False, -1, "HEARTBEAT_PARSE_ERROR"

    ref_now = now_utc or datetime.now(UTC)
    age_ms = int((ref_now - hb_dt).total_seconds() * 1000)

    if age_ms > max_age_ms:
        return False, age_ms, f"STALE_HEARTBEAT:{age_ms}ms>{max_age_ms}ms"
    if age_ms < -5000:
        return False, age_ms, f"FUTURE_TIMESTAMP_SKEW:{age_ms}ms"

    return True, max(0, age_ms), "OK"


class IbkrConnectionStateTracker:
    """Tracks IBKR two-hop socket & WAN health across codes 1100, 1101, 1102, and 504."""

    def __init__(self) -> None:
        self.gateway_status: str = "DISCONNECTED"
        self.needs_resubscribe: bool = False
        self.last_error_code: int | None = None
        self.last_error_msg: str | None = None
        self.reconnect_count: int = 0
        self.resubscribe_count: int = 0

    def on_socket_connected(self, is_reconnect: bool = False) -> None:
        self.gateway_status = "CONNECTED_HEALTHY"
        self.needs_resubscribe = False
        if is_reconnect:
            self.reconnect_count += 1

    def on_socket_disconnected(self) -> None:
        self.gateway_status = "DISCONNECTED"
        self.needs_resubscribe = False

    def on_ib_error(self, req_id: int, error_code: int, error_string: str, contract: Any = None) -> None:
        self.last_error_code = int(error_code)
        self.last_error_msg = str(error_string)

        if error_code in (1100, 504):
            self.gateway_status = "DEGRADED_WAN_LOST" if error_code == 1100 else "DISCONNECTED"
        elif error_code == 1101:
            self.needs_resubscribe = True
            self.gateway_status = "RESUBSCRIBE_REQUIRED"
        elif error_code == 1102:
            if not self.needs_resubscribe:
                self.gateway_status = "CONNECTED_HEALTHY"

    def mark_resubscribed(self) -> None:
        self.needs_resubscribe = False
        self.resubscribe_count += 1
        self.gateway_status = "CONNECTED_HEALTHY"


def _run_self_test() -> int:
    with tempfile.TemporaryDirectory() as tmpdir:
        p = Path(tmpdir) / "state_mirror.json"
        tracker = IbkrConnectionStateTracker()
        tracker.on_socket_connected()
        tracker.on_ib_error(-1, 1100, "Connectivity between IB and TWS has been lost.")
        assert tracker.gateway_status == "DEGRADED_WAN_LOST"
        tracker.on_ib_error(-1, 1101, "Connectivity restored - data lost.")
        assert tracker.needs_resubscribe is True
        assert tracker.gateway_status == "RESUBSCRIBE_REQUIRED"

        snap = {
            "heartbeat_utc": datetime.now(UTC).isoformat(),
            "gateway_status": tracker.gateway_status,
        }
        atomic_write_json(p, snap)
        loaded = atomic_read_json(p)
        ok, _, reason = evaluate_mirror_freshness(loaded, max_age_ms=5000)
        assert not ok and "RESUBSCRIBE_REQUIRED" in reason

        tracker.mark_resubscribed()
        snap["gateway_status"] = tracker.gateway_status
        atomic_write_json(p, snap)
        loaded2 = atomic_read_json(p)
        ok2, _, reason2 = evaluate_mirror_freshness(loaded2, max_age_ms=5000)
        assert ok2 and reason2 == "OK"

    print("[OK] atomic_ibkr_mirror standalone self-test passed (write -> read -> freshness -> 1101 state machine).")
    return 0


if __name__ == "__main__":
    raise SystemExit(_run_self_test())
