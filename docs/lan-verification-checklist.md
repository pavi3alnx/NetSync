# NetSync — Physical Five-Laptop LAN Verification Checklist

**Current Verification Status**: `PENDING — REQUIRES FIVE PHYSICAL LAPTOPS`

> Automated unit, security, GUI controller, and same-machine non-loopback integration tests run via Maven (`mvn -B clean verify` and `mvn -B test -Plan-integration`). Physical multi-laptop cross-device verification must be executed manually by the project owner and team members using five physical laptops on a trusted private network. Do not mark items `PASS` until actually observed on physical hardware.

---

## 1. Environment Metadata

| Field | Value |
|---|---|
| **Verification Date** | `_YYYY-MM-DD_` |
| **Network Type** | `_Private Wi-Fi / Dedicated Router / Ethernet Switch / Hotspot_` |
| **Server Laptop (Laptop 1)** | `_Hostname / Model / OS / Java Version_` |
| **Client Laptop 1 (Alice)** | `_Same as Server Laptop / Separate Host_` |
| **Client Laptop 2 (Bob)** | `_Model / OS / Java Version_` |
| **Client Laptop 3 (Carol)** | `_Model / OS / Java Version_` |
| **Client Laptop 4 (David)** | `_Model / OS / Java Version_` |
| **Client Laptop 5 (Eve)** | `_Model / OS / Java Version_` |
| **Server LAN IPv4 Address** | `_e.g. 192.168.x.x_` |
| **Configured TCP / UDP Ports** | `_e.g. TCP 5050 / UDP 5051_` |

---

## 2. Physical LAN Test Matrix

Record `PASS`, `FAIL`, or `NOT TESTED` with concrete observed evidence and any issues.

| # | Test Scenario | Expected Result | Actual Result | Status (`PASS`/`FAIL`/`NOT TESTED`) | Evidence / Notes |
|---|---|---|---|---|---|
| 1 | **Server LAN Startup & Interface Selection** | Server GUI lists active physical Wi-Fi/Ethernet IPv4, requires explicit interface + acknowledgements, starts in `LAN` mode, displays actual IP/ports, and Copy Connection Info works. | | | |
| 2 | **Invalid Credentials & Loopback Policy Guard** | Entering wrong password fails cleanly and clears field; Local Mode rejects remote LAN IP before login; unacknowledged LAN Mode is blocked. | | | |
| 3 | **Five Authenticated Sessions** | `alice`, `bob`, `carol`, `david`, and `eve` connect from their laptops using the server's LAN IPv4 and appear in Server Dashboard with unique client UUIDs. | | | |
| 4 | **Duplicate Username Rejection** | Attempting second login for an already signed-in username (`alice`) is rejected without disrupting the active session. | | | |
| 5 | **All Five Users Visible & Presence Refresh** | All 5 users appear in peers sidebar (`ONLINE`); clicking **Refresh** issues live `PRESENCE_QUERY` cleanly. | | | |
| 6 | **Sustained UDP Heartbeat Presence** | All 5 clients remain `ONLINE` well beyond 20+ seconds (past the 15-second expiry window), proving live UDP heartbeats reach the server over LAN. | | | |
| 7 | **Cross-Laptop Private Chat** | Bidirectional messages between `bob` (Laptop 2) and `carol` (Laptop 3), and `alice` (Laptop 1) and `eve` (Laptop 5) show `Queued` and deliver promptly. | | | |
| 8 | **Third-Party Message Isolation** | Messages between `bob` and `carol` do not appear on `alice`, `david`, or `eve`. | | | |
| 9 | **Cross-Laptop File Transfer & Independent SHA-256** | Send non-sensitive file (>32 KiB, spanning multiple 16 KiB chunks) from Laptop 2 to Laptop 4; recipient accepts, progress reaches 100%, and `Get-FileHash -Algorithm SHA256` on source and exported file match identically. | | | |
| 10 | **File Offer Rejection** | Recipient clicks **Reject** on incoming offer; sender sees `REJECTED` and no `.part`/`.bin` file is written on receiver. | | | |
| 11 | **File Transfer Cancellation** | Sender or receiver cancels an active/pending transfer; both sides show `CANCELLED` and temporary `.part` files are cleaned up. | | | |
| 12 | **File Transfer Offer Timeout** | Leaving an incoming offer unanswered past 30 seconds transitions it to `FAILED` cleanly; subsequent fresh offer succeeds. | | | |
| 13 | **Safe Save As & Overwrite Refusal** | Receiver clicks **Save As...**; verified copy exports with original filename, `.bin` remains preserved, and exporting to an existing filename is refused without overwriting. | | | |
| 14 | **Logout & Reconnect (New Session Identity)** | `david` logs out cleanly (`Log Out`), returns to login screen with cleared history, logs back in, and receives a new `clientId` UUID. | | | |
| 15 | **TCP Disconnect & Recovery** | Closing/disconnecting one client transitions its session out of active sessions; reconnecting restores communication. | | | |
| 16 | **UDP-Only Expiry (Controlled Test Only)** | *(Only if tested with controlled UDP block while keeping TCP connected)* After 15s without UDP heartbeats, user transitions to advisory `OFFLINE` while TCP chat still works; restoring UDP restores `ONLINE`. Record `NOT TESTED` if not safely testable. | | | |
| 17 | **Temporary Network Interruption** | Briefly toggle Wi-Fi off/on on one client laptop; client reports disconnect cleanly and reconnects once Wi-Fi returns. | | | |
| 18 | **Server Restart & Port Release** | Stop server from GUI and click Start/Restart on same LAN IP and ports `5050`/`5051`; ports rebind without error and clients reconnect. | | | |
| 19 | **Responsive Server Dashboard & GUI Notifications** | At minimum window size, TCP/UDP endpoints, uptime, wrapped security warnings, interface labels, and `Remove` buttons remain readable; `Save As` error Dismiss button and auto-dismiss work cleanly. | | | |
| 20 | **Clean GUI Shutdown & Firewall Rule Cleanup** | All client/server windows close cleanly with no leftover `java`/`javaw` NetSync processes and temporary demonstration firewall rules are removed. | | | |

---

## 3. Observed Issues & Follow-Up Actions

| Issue # | Severity | Description | Resolution / Workaround |
|---|---|---|---|
| | | | |

---

## 4. Team Sign-Off

| Role | Name / Identifier | Laptop | Signature / Confirmation | Date |
|---|---|---|---|---|
| Server Operator & Client 1 (`alice`) | | Laptop 1 | | |
| Client 2 (`bob`) | | Laptop 2 | | |
| Client 3 (`carol`) | | Laptop 3 | | |
| Client 4 (`david`) | | Laptop 4 | | |
| Client 5 (`eve`) | | Laptop 5 | | |
