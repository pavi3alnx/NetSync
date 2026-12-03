# NetSync
Java NIO-based real-time communication system with TCP chat, UDP presence, authentication, and consent-based SHA-256 verified file sharing.

> [!WARNING]
> **Demonstration Security Notice**: Both **Local Mode** (default `127.0.0.1`) and **LAN Mode** (explicitly opted-in private IPv4) use **unencrypted TCP and UDP** without TLS/DTLS. Use disposable credentials and non-sensitive files only. Never expose NetSync to the public Internet.

## Modes of Operation

- **Local Mode (Default)**: Binds TCP (`5050`) and UDP (`5051`) strictly to `127.0.0.1`. Ideal for single-machine development and testing.
- **LAN Mode (Explicit Opt-In)**: Allows up to multiple laptops on a single **trusted private Wi-Fi or Ethernet network** (RFC 1918 private IPv4 only) to connect to one central NetSync server. Requires explicit selection of a local network interface and acknowledgement of unencrypted LAN operation.

## Prerequisites & Build

- **Java**: JDK 21
- **Maven**: Apache Maven 3.9+

1. Build once to package the JAR and JavaFX runtime libraries (`target/lib/`):
   - Windows: double-click `Build-NetSync.bat`
   - CLI: `mvn -B clean package -DskipTests`
2. Launch the server dashboard: double-click `Start-NetSync-Server.bat`
3. Launch one or more client windows: double-click `Start-NetSync-Client.bat`

## CLI Usage

- **Server (Local Mode)**:
  ```cmd
  java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.app.NetSyncServerApplication --insecure-demo --users alice,bob,carol --port 5050 --udp-port 5051
  ```
- **Server (LAN Mode — illustrative IP `192.168.1.100`)**:
  ```cmd
  java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.app.NetSyncServerApplication --insecure-demo --lan --bind 192.168.1.100 --users alice,bob,carol,david,eve --port 5050 --udp-port 5051
  ```
- **Client (Local Mode)**:
  ```cmd
  java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.client.NetSyncClient
  ```
  Connect in prompt: `/connect`
- **Client (LAN Mode — illustrative IP `192.168.1.100`)**:
  ```cmd
  java -cp "target\netsync-1.0.0-SNAPSHOT.jar;target\lib\*" com.netsync.client.NetSyncClient --insecure-demo --lan
  ```
  Connect in prompt: `/connect-lan 192.168.1.100 5050 5051 --ack-unencrypted`

## Automated Verification

- Full portable test suite: `mvn -B clean verify`
- Non-loopback host-interface integration suite (requires an active RFC 1918 private IPv4 adapter): `mvn -B test -Plan-integration`

## Documentation

- [JavaFX GUI Demonstration Guide](docs/gui-demo.md) — Single-machine GUI walkthrough and acceptance checklist.
- [LAN Deployment & Five-Laptop Guide](docs/lan-deployment-guide.md) — Multi-laptop LAN setup, Windows Firewall scoping, and diagnostics.
- [Physical Five-Laptop Verification Checklist](docs/lan-verification-checklist.md) — Manual test matrix (`PENDING — REQUIRES FIVE PHYSICAL LAPTOPS`).
