# NetSync — LAN Deployment & Five-Laptop Demonstration Guide

This guide explains how to configure, launch, and troubleshoot NetSync in **LAN Mode** across five physical laptops on a single trusted private Wi-Fi or Ethernet network.

> [!CAUTION]
> **Security Warning**: NetSync LAN Mode is an unencrypted demonstration mode. Credentials, messages, authentication tokens, and transferred files may be exposed to network observers. Use disposable accounts and non-sensitive files on a trusted private network only. Do not expose this server to the Internet.

Password hashing (PBKDF2) and SHA-256 file integrity checks do **not** provide transport encryption. There is no TLS/DTLS confidentiality in this version.

---

## 1. Prerequisites

- **Five physical laptops** (Windows 11/10, Linux, or macOS) connected to the same trusted private Wi-Fi or Ethernet network.
- **Java**: JDK 21 (`java -version`).
- **Maven**: Apache Maven 3.9+ (`mvn -version`) for building the runtime package.
- **Disposable credentials**: Throwaway demo usernames and passwords created only for the demonstration.
- **Non-sensitive test files**: Files up to 10 MiB (`ProtocolLimits.MAX_FILE_BYTES`).
- **Power / Sleep**: Disable sleep/hibernation on the server laptop during the demonstration so TCP/UDP sockets remain responsive.

### One-Time Build on Each Laptop

From the repository root:

- **Windows (double-click)**: `Build-NetSync.bat`
- **Command line (all platforms)**:
  ```bash
  mvn -B clean package -DskipTests
  ```

---

## 2. Target Five-Laptop Topology

| Laptop | Role | Account | Connection Target |
|---|---|---|---|
| **Laptop 1** | Central NetSync Server Admin GUI **+** Client 1 | `alice` | Selected Server LAN IPv4 (e.g. `192.168.1.100`) |
| **Laptop 2** | Remote NetSync Client 2 | `bob` | Same Server LAN IPv4 (e.g. `192.168.1.100`) |
| **Laptop 3** | Remote NetSync Client 3 | `carol` | Same Server LAN IPv4 (e.g. `192.168.1.100`) |
| **Laptop 4** | Remote NetSync Client 4 | `david` | Same Server LAN IPv4 (e.g. `192.168.1.100`) |
| **Laptop 5** | Remote NetSync Client 5 | `eve` | Same Server LAN IPv4 (e.g. `192.168.1.100`) |

> **Important**: `192.168.1.100` is an illustrative private IPv4 example. Replace it with the actual active Wi-Fi or Ethernet IPv4 address discovered on Laptop 1.
> All five clients—including `alice` running on the server laptop—must connect using the server's selected LAN IPv4 address when the server is running in LAN Mode.

---

## 3. Server Laptop Setup (Laptop 1)

### Step 1: Identify the Active Network Interface
1. Connect Laptop 1 to the trusted private Wi-Fi or Ethernet network.
2. Run `ipconfig` (Windows) or `ip addr` (Linux/macOS) to inspect the active Wi-Fi or Ethernet IPv4 address.
3. Confirm the network is private and devices are on the same subnet (e.g. `192.168.1.x`).

### Step 2: Launch and Start the Server GUI
1. Double-click `Start-NetSync-Server.bat` (or run `java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.gui.NetSyncServerGuiLauncher`).
2. Select **LAN Mode (Private IPv4)**.
3. Click **Refresh** and explicitly select the active Wi-Fi or Ethernet IPv4 interface (physical adapters are ordered before virtual/VPN adapters; avoid WSL, Hyper-V, or VPN adapters).
4. Set **TCP Port** (`5050` default) and **UDP Presence Port** (`5051` default).
5. Provision the five disposable demo accounts: `alice`, `bob`, `carol`, `david`, `eve`.
6. Read the security warning and check both:
   - **Acknowledge local/demo unencrypted operation (`--insecure-demo`)**
   - **Acknowledge unencrypted LAN operation on trusted private network (`--lan`)**
7. Click **Start Server**.
8. Verify status shows **RUNNING** and the actual bound IPv4 address and ports are displayed.
9. Click **Copy Connection Info** to copy the non-sensitive connection summary for team members (never share passwords over public channels).

### Alternative: Server CLI Launch

```cmd
java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.app.NetSyncServerApplication --insecure-demo --lan --bind 192.168.1.100 --users alice,bob,carol,david,eve --port 5050 --udp-port 5051
```

---

## 4. Windows Firewall Configuration (Server Laptop Only)

Inbound traffic on the server's selected TCP and UDP ports must be permitted on the **Private** network profile. **Do not disable Windows Firewall**, **do not open Public profile rules**, and **do not modify institution-managed firewall policies without authorization**.

> Note: These commands were not executed during automated build verification and must be run manually by an administrator on the server laptop when preparing the physical demonstration.

1. Verify the active network profile is `Private`:
   ```powershell
   Get-NetConnectionProfile
   ```
   *(If the network shows `Public` on your own private router/hotspot, switch that specific trusted connection to `Private` in Windows Settings before adding rules.)*

2. Add narrowly scoped inbound rules matching your actual server IPv4 and ports (`192.168.1.100`, `5050`, `5051` are illustrative):
   ```powershell
   $serverIp = "192.168.1.100"

   New-NetFirewallRule `
       -DisplayName "NetSync LAN Demo TCP 5050" `
       -Direction Inbound `
       -Protocol TCP `
       -LocalAddress $serverIp `
       -LocalPort 5050 `
       -RemoteAddress LocalSubnet `
       -Action Allow `
       -Profile Private

   New-NetFirewallRule `
       -DisplayName "NetSync LAN Demo UDP 5051" `
       -Direction Inbound `
       -Protocol UDP `
       -LocalAddress $serverIp `
       -LocalPort 5051 `
       -RemoteAddress LocalSubnet `
       -Action Allow `
       -Profile Private
   ```
   - `LocalSubnet` is a routing scope, not proof that every device on the network is trustworthy; use only on a private network you control.
   - Where practical, further restrict rules using `-Program "<path-to-jdk-21>\bin\javaw.exe"` (or `java.exe` for CLI) or explicit `-RemoteAddress` client IPs.

3. **Cleanup after the demonstration** (remove only the NetSync rules):
   ```powershell
   Remove-NetFirewallRule -DisplayName "NetSync LAN Demo TCP 5050"
   Remove-NetFirewallRule -DisplayName "NetSync LAN Demo UDP 5051"
   ```

---

## 5. Client Laptops Setup (Laptops 1–5)

### GUI Client Launch
1. Double-click `Start-NetSync-Client.bat` (or run `java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.gui.NetSyncClientGuiLauncher`).
2. Select **LAN Mode (Private IPv4)**.
3. Enter the server's LAN IPv4 address (e.g. `192.168.1.100`), TCP port (`5050`), and UDP port (`5051`).
4. Enter your assigned disposable username and password.
5. Check **Acknowledge unencrypted LAN operation on trusted private network**.
6. Click **Connect & Sign In**.

### Alternative: Client CLI Launch

```cmd
java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.client.NetSyncClient --insecure-demo --lan
```
Inside the CLI prompt:
```text
/connect-lan 192.168.1.100 5050 5051 --ack-unencrypted
/login bob
```

---

## 6. Connectivity Diagnostics & Troubleshooting

### PowerShell TCP Check (From a Client Laptop)

```powershell
Test-NetConnection -ComputerName 192.168.1.100 -Port 5050
```

Understand what this test proves and does **not** prove:
- **TCP success** (`TcpTestSucceeded : True`) proves TCP port 5050 is reachable; it does **not** prove UDP port 5051 heartbeats can reach the server.
- **Ping failure** (`ICMP`) alone does **not** prove TCP failure (Windows often drops ICMP echo while allowing scoped TCP).
- **Initial `ONLINE` badge** upon login only shows TCP session registration; sustained presence across >15 seconds (and heartbeat activity) proves UDP heartbeats are arriving.

### Common Issues

| Symptom | Likely Cause | Resolution |
|---|---|---|
| Connection timed out | Windows Firewall blocking TCP, wrong IP, different subnet, or Wi-Fi AP/Client Isolation | Check `Get-NetConnectionProfile`, add scoped Private rules, verify same subnet, or switch to a router/hotspot without AP isolation (note: some phone hotspots isolate peers). |
| Connected, login works, user turns `OFFLINE` after 15s | Firewall blocking inbound UDP `5051`, or client entered wrong UDP port | Ensure inbound UDP rule matches server UDP port and client UDP port matches server UDP port. |
| Server shows virtual IP (`172.x` WSL / Hyper-V / VPN) | Wrong adapter chosen or VPN active | Disconnect VPN if unused and select the physical Wi-Fi or Ethernet interface in Server GUI. |
| Server bind fails (`BindException` or interface error) | Port `5050`/`5051` occupied, or DHCP IP changed after reconnect | Close duplicate server processes, click **Refresh** in Server GUI, select the updated IP, or pick free ports. |
| `Demo login requires a loopback TCP connection` or policy error | Client stayed in Local Mode while entering a LAN IP | Explicitly select **LAN Mode (Private IPv4)** and check the unencrypted LAN acknowledgement. |
| All clients disconnect unexpectedly | Server laptop entered sleep or lost Wi-Fi | Disable sleep on Laptop 1, reconnect Wi-Fi, restart Server, and reconnect clients. |

---

## 7. Automated Verification Commands

- **Portable deterministic suite** (Windows & Linux CI, excludes environment-dependent non-loopback tests):
  ```bash
  mvn -B clean verify
  ```
- **Environment-dependent non-loopback integration suite** (requires an active RFC 1918 private IPv4 interface on the host):
  ```bash
  mvn -B test -Plan-integration
  ```
  *Note: Same-machine non-loopback socket testing verifies local LAN interface binding and real TCP/UDP frames, but does not replace physical multi-laptop testing.*
