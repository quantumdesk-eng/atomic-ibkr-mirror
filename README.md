# atomic-ibkr-mirror

🌐 **Language / Sprache:** **English** | **[Deutsch (README_DE.md)](README_DE.md)**

**Zero-dependency Windows NTFS atomic JSON state mirroring (`os.replace` + jitter backoff) and Interactive Brokers (`ib_async` / TWS API) `1100 / 1101 / 1102` connection & freshness state machine for Python 3.11–3.13+.**

---

## Why This Exists: Two Silent Killers of Windows + IBKR Trading Systems

When running multi-process Python trading infrastructure on Windows against **Interactive Brokers (IB Gateway / TWS)**, two production failure modes routinely break monolithic scripts:

### 1. The Windows NTFS Truncation & File-Lock Crash (`[WinError 5]` / `[WinError 32]`)
Naive `with open("state.json", "w") as f: json.dump(...)` calls fail in two ways under concurrent reads:
* **0-Byte Truncation Window:** Opening with `"w"` immediately truncates the existing file to `0` bytes before writing. Any concurrent reader (e.g., an execution engine or web dashboard) hits `JSONDecodeError: Expecting value: line 1 column 1 (char 0)`.
* **NTFS Exclusive Handle Locks:** Unlike POSIX inode replacement, Windows locks open handles strictly. Concurrent readers or Microsoft Defender scans trigger `PermissionError: [WinError 5] Access is denied` or `[WinError 32] Sharing violation`.

`atomic_ibkr_mirror.py` eliminates both via **same-volume temporary file creation -> `flush()` + `os.fsync()` -> handle close -> `os.replace()` swap wrapped in symmetric exponential jitter backoff** across writer and reader, plus automatic orphan `.tmp` cleanup.

### 2. The Midnight IBKR `Error 1101` Trap (`ib.isConnected() == True`, Zero Market Data)
During nightly IBKR server maintenance (~23:45 CET / 17:45 ET), the WAN link between IB Gateway and IBKR upstream farms resets while your **local TCP loopback socket (`127.0.0.1:4002`) never drops**:
* `ib.isConnected()` continues returning `True`.
* IB Gateway emits **`1100`** (*Connectivity lost*), followed by either **`1102`** (*Data maintained*) or **`1101`** (*Connectivity restored - data lost*, wiping all active market-data subscriptions).

`IbkrConnectionStateTracker` hooks directly into `ib.errorEvent`, tracks `CONNECTED_HEALTHY`, `DEGRADED_WAN_LOST`, and `RESUBSCRIBE_REQUIRED`, and integrates directly with `evaluate_mirror_freshness()` so downstream execution processes automatically halt (`is_fresh=False`) until market-data streams are explicitly re-subscribed and verified.

---

## Key Properties

* **100% Python Standard Library:** Zero external dependencies (`json`, `os`, `pathlib`, `random`, `tempfile`, `time`, `datetime`). Copy the single file `atomic_ibkr_mirror.py` into any project.
* **Sub-Millisecond NTFS Metadata Swap:** Same-directory `os.replace()` executes in ~0.15–0.4 ms on modern NVMe SSDs without Redis, Docker, or WSL2 overhead.
* **Built-In Self-Test:** Run `python atomic_ibkr_mirror.py` directly from the terminal to verify atomic write/read, staleness detection, and the `1100 -> 1101 -> resubscribe` state machine.

---

## Quick Start

### 1. Run the Standalone Verification
```powershell
python atomic_ibkr_mirror.py
```

### 2. Producer Example (Read-Only Telemetry Process, `clientId=1`)
```python
from datetime import datetime, timezone
from pathlib import Path
from atomic_ibkr_mirror import IbkrConnectionStateTracker, atomic_write_json

MIRROR_PATH = Path("C:/QuantumDesk/runtime/state_mirror.json")
tracker = IbkrConnectionStateTracker()

# Hook into ib_async errorEvent:
# ib.errorEvent += lambda reqId, errorCode, errorString, contract: tracker.on_ib_error(errorCode, errorString)

snapshot = {
    "heartbeat_utc": datetime.now(timezone.utc).isoformat(),
    "gateway_status": tracker.status,
    "account_summary": {"EUR": 75000.0, "USD": 27125.0},
}
atomic_write_json(MIRROR_PATH, snapshot)
```

### 3. Consumer Example (Execution Process / Circuit Breaker, `clientId=2`)
```python
from pathlib import Path
from atomic_ibkr_mirror import atomic_read_json, evaluate_mirror_freshness

MIRROR_PATH = Path("C:/QuantumDesk/runtime/state_mirror.json")

payload = atomic_read_json(MIRROR_PATH)
is_fresh, age_ms, reason = evaluate_mirror_freshness(payload, max_age_ms=5000)

if not is_fresh:
    print(f"[CIRCUIT BREAKER] HALTED_STALE_TELEMETRY ({reason}, age={age_ms} ms)")
else:
    print(f"[ARMED_READY] Fresh snapshot ({age_ms} ms old)")
```

---

## Full 3-Process Reference Architecture (Book & Complete Starter Repository)

`atomic_ibkr_mirror.py` is the open-source core primitive extracted from **Chapter 3** of ***Quantum Desk Architecture — Volume 1: Foundation & 3-Process Mesh (Python 3.13 & ib_async for Interactive Brokers)***.

If you are building an unattended 24/7 execution system on Windows 11 (laptop or headless Mini-PC) without Docker, Redis, or Node.js bloat, the full engineering guide & 42-file starter repository cover:

* **Windows 11 & IB Gateway 10.53+ (Azul OpenJDK 25) Hardening:** Permanently solving the nightly `java.awt.HeadlessException` RDP auto-restart crash (`tscon.exe` console handoff + `.vmoptions` rules).
* **Strict 3-Process Isolation:** Read-Only Telemetry Daemon (`clientId=1`, RFC-8259 `NaN` sanitization, RTT-compensated broker clock drift, real `$LEDGER` currency pocket separation) + Deterministic Execution Skeleton (`clientId=2`, `< 5,000 ms` stale circuit breaker, transactional SQLite WAL command bus).
* **Zero-NPM Real-Time Web Cockpit & Hardened Telegram Bridge:** Single-file HTML5/JS Command Center (`cockpit.html`) with constant-time Bearer auth & local TLS, plus numeric-whitelisted, startup-offset-flushed Telegram control.
* **24/7 Kernel-Mutex Watchdog Supervisor:** Pure-Python `ctypes` Windows Named Mutex supervision, silent-freeze detection, `.maintenance_stop` deployment contract, and 4 automated Chaos Engineering Drills.

**Download the Free 17-Page Architecture Sample (EN) / 19-Page Sample (DE) or the Full Developer Edition:**
👉 **[https://payhip.com/quantumdesk](https://payhip.com/quantumdesk)**

---

## License

MIT License — see [LICENSE](LICENSE). Provided "AS IS" for software engineering & educational purposes only (not financial or investment advice).
