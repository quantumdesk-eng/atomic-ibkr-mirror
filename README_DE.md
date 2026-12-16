# atomic-ibkr-mirror

🌐 **Sprache / Language:** **[English (README.md)](README.md)** | **Deutsch**

**Abhängigkeitsfreie, atomare Windows-NTFS-JSON-Zustandsspiegelung (`os.replace` + Jitter-Backoff) sowie Interactive Brokers (`ib_async` / TWS API) `1100 / 1101 / 1102` Verbindungs- & Freshness-State-Machine für Python 3.11–3.13+.**

---

## Warum dieses Modul existiert: Zwei stille Killer unter Windows + IBKR

Wer unter Windows eine mehrprozessige Python-Infrastruktur gegen **Interactive Brokers (IB Gateway / TWS)** im 24/7-Betrieb fährt, stößt unweigerlich auf zwei Produktionsfehler, die monolithische Skripte regelmäßig zum Absturz bringen:

### 1. Der Windows-NTFS-Truncation- & File-Lock-Crash (`[WinError 5]` / `[WinError 32]`)
Ein naives `with open("state.json", "w") as f: json.dump(...)` scheitert bei gleichzeitig lesenden Prozessen auf zwei Arten:
* **0-Byte-Truncation-Fenster:** Das Öffnen mit `"w"` kürzt die bestehende Datei sofort auf `0` Bytes, noch bevor neue Daten geschrieben werden. Greift ein paralleler Prozess (z. B. Execution-Engine oder Web-Cockpit) in dieser Mikrosekunde zu, crasht er mit `JSONDecodeError: Expecting value: line 1 column 1 (char 0)`.
* **Exklusive NTFS-Dateisperren:** Anders als beim Inode-Tausch unter Linux/POSIX sperrt Windows offene Datei-Handles strikt. Parallele Lesezugriffe oder ein Echtzeit-Scan von Microsoft Defender lösen sofort `PermissionError: [WinError 5] Zugriff verweigert` oder `[WinError 32]` aus.

`atomic_ibkr_mirror.py` eliminiert beide Fehlerklassen konstruktiv: **Temp-Datei im selben Verzeichnis (gleiches NTFS-Volume) -> `flush()` + `os.fsync()` -> Datei-Handle schließen -> atomarer `os.replace()`-Swap mit symmetrischem exponentiellem Jitter-Backoff** auf Schreib- und Leseseite sowie automatischer Bereinigung verwaister `.tmp`-Dateien.

### 2. Die nächtliche IBKR `Error 1101`-Falle (`ib.isConnected() == True`, aber null Marktdaten)
Während des nächtlichen IBKR-Server-Resets (~23:45 Uhr MEZ) wird kurzzeitig die WAN-Strecke zwischen lokalem IB Gateway und den IBKR-Rechenzentren getrennt, während der **lokale TCP-Loopback-Socket (`127.0.0.1:4002`) keine Sekunde abbricht**:
* `ib.isConnected()` liefert dauerhaft weiter `True` zurück.
* Das IB Gateway sendet **`1100`** (*Connectivity lost*), gefolgt von **`1102`** (*Data maintained*) oder dem kritischen Code **`1101`** (*Connectivity restored - data lost*, wobei sämtliche laufenden Marktdaten-Abonnements verworfen wurden).

`IbkrConnectionStateTracker` klinkt sich direkt in `ib.errorEvent` ein, verwaltet die Zustände `CONNECTED_HEALTHY`, `DEGRADED_WAN_LOST` sowie `RESUBSCRIBE_REQUIRED` und verriegelt über `evaluate_mirror_freshness()` nachgelagerte Ausführungsprozesse automatisch (`is_fresh=False`), bis alle Datenströme explizit neu abonniert und verifiziert wurden.

---

## Kern-Eigenschaften

* **100 % Python Standardbibliothek:** Null externe Abhängigkeiten (`json`, `os`, `pathlib`, `random`, `tempfile`, `time`, `datetime`). Die einzelne Datei `atomic_ibkr_mirror.py` lässt sich direkt in jedes Projekt kopieren.
* **Sub-Millisekunden NTFS-Metadaten-Swap:** `os.replace()` im selben Verzeichnis tauscht den Zustand auf modernen NVMe-SSDs in ~0,15–0,4 ms atomar aus – komplett ohne Redis-, Docker- oder WSL2-Overhead.
* **Integrierter Selbsttest:** Direkt im Terminal per `python atomic_ibkr_mirror.py` ausführbar, um atomares Schreiben/Lesen, Staleness-Erkennung und die `1100 -> 1101 -> resubscribe` State-Machine zu verifizieren.

---

## Schnellstart (Quick Start)

### 1. Standalone-Selbsttest ausführen
```powershell
python atomic_ibkr_mirror.py
```

### 2. Producer-Beispiel (Read-Only Telemetry Daemon, `clientId=1`)
```python
from datetime import datetime, timezone
from pathlib import Path
from atomic_ibkr_mirror import IbkrConnectionStateTracker, atomic_write_json

MIRROR_PATH = Path("C:/QuantumDesk/runtime/state_mirror.json")
tracker = IbkrConnectionStateTracker()

# Anbindung an das ib_async errorEvent:
# ib.errorEvent += lambda reqId, errorCode, errorString, contract: tracker.on_ib_error(errorCode, errorString)

snapshot = {
    "heartbeat_utc": datetime.now(timezone.utc).isoformat(),
    "gateway_status": tracker.status,
    "account_summary": {"EUR": 75000.0, "USD": 27125.0},
}
atomic_write_json(MIRROR_PATH, snapshot)
```

### 3. Consumer-Beispiel (Execution-Prozess / Circuit Breaker, `clientId=2`)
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

## Vollständige 3-Prozess-Referenzarchitektur (Fachbuch & Starter-Repository)

`atomic_ibkr_mirror.py` ist das ausgekoppelte Open-Source-Kernmodul aus **Kapitel 3** von ***Quantum Desk Architecture — Band 1: Fundament & 3-Prozess-Mesh (Fehlertolerante 24/7-Python-Systeme mit ib_async & Windows 11)***.

Für den Aufbau einer unbeaufsichtigten 24/7-Infrastruktur unter Windows 11 (Laptop oder lautloser Headless-Mini-PC) ohne Docker-, Redis- oder Node.js-Ballast decken das vollständige Fachbuch und das 42-teilige Python-3.13-Starter-Repository den gesamten Produktions-Stack ab:

* **Windows 11 & IB Gateway 10.53+ (Azul OpenJDK 25) Härtung:** Dauerhafte Lösung des nächtlichen `java.awt.HeadlessException`-Absturzes nach RDP-Trennung (`tscon.exe` Konsolen-Übergabe + `.vmoptions`-Regeln).
* **Strikte 3-Prozess-Isolation:** Read-Only Telemetry Daemon (`clientId=1`, RFC-8259 `NaN`-Hygiene, RTT-kompensierte Broker-Zeitdrift, reale `$LEDGER`-Währungstaschen) + deterministisches Execution-Skeleton (`clientId=2`, harter `< 5.000 ms` Stale-Circuit-Breaker, transaktionaler SQLite-WAL-Befehlsbus).
* **Zero-NPM Echtzeit-Web-Cockpit & Gehärtete Telegram-Bridge:** Single-File-HTML5/JS-Steuerstand (`cockpit.html`) mit Constant-Time-Bearer-Auth & lokalem TLS sowie doppelt abgesicherter Telegram-Fernsteuerung.
* **24/7 Kernel-Mutex Watchdog-Supervisor:** Reiner Python-`ctypes` Windows-Named-Mutex-Wächter, Silent-Freeze-Erkennung trotz offenem TCP-Port, `.maintenance_stop`-Wartungsvertrag und 4 automatisierte Chaos-Engineering-Drills.

**Kostenlose 19-seitige Architektur-Leseprobe (DE) / 17-seitige Leseprobe (EN) & Developer Edition:**
👉 **[https://payhip.com/quantumdesk](https://payhip.com/quantumdesk)**

---

## Lizenz

MIT-Lizenz — siehe [LICENSE](LICENSE). Bereitstellung „AS IS“ (wie besehen) ausschließlich für technische Aus- und Weiterbildungszwecke im Bereich Software-Architektur (keine Anlageberatung oder Finanzdienstleistung).
