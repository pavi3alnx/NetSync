package com.netsync.app;

import com.netsync.common.*;
import com.netsync.gui.ClientModels;
import com.netsync.gui.ClientSessionController;
import com.netsync.gui.ServerDashboardController;
import com.netsync.gui.ServerModels;
import com.netsync.presence.HeartbeatSender;
import com.netsync.security.CredentialStore;
import com.netsync.server.NioServer;
import com.netsync.transfer.TransferChecksum;
import com.netsync.transfer.TransferWorkerPool;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Environment-dependent real non-loopback LAN integration suite.
 * <p>
 * Executed explicitly via {@code mvn -B test -Plan-integration} when the host machine has an
 * active RFC 1918 private IPv4 network interface. Same-machine non-loopback testing verifies
 * real LAN socket binding, UDP/TCP traffic, and rollback, while physical multi-laptop testing
 * remains a separate manual verification gate.
 */
@Tag("lan-nonloopback")
@Timeout(45)
class LanNonLoopbackIntegrationTest {

    @TempDir
    Path tempDir;

    private static String requireActiveLanIpv4() throws Exception {
        List<NetworkInterfaceDiscovery.DiscoveredInterface> discovered =
                NetworkInterfaceDiscovery.system().discoverLanInterfaces();
        assertFalse(discovered.isEmpty(),
                "An active RFC 1918 private IPv4 interface is required for -Plan-integration verification");
        return discovered.getFirst().ipv4Address();
    }

    @Test
    void endToEndLanWorkflowAcrossThreeClientsOnRealPrivateIpv4Interface() throws Exception {
        String lanIp = requireActiveLanIpv4();
        Path clientsRoot = tempDir.resolve("clients");
        byte[] payload = new byte[40_000];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) ((i * 29 + 3) & 0xFF);
        }
        Path sourceFile = tempDir.resolve("lan-transfer-sample.bin");
        Files.write(sourceFile, payload);
        String expectedSha = TransferChecksum.computeFileDigestHex(sourceFile);

        try (ServerDashboardController server = new ServerDashboardController(Runnable::run);
             ClientSessionController alice = new ClientSessionController(Runnable::run, clientsRoot);
             ClientSessionController bob = new ClientSessionController(Runnable::run, clientsRoot);
             ClientSessionController carol = new ClientSessionController(Runnable::run, clientsRoot)) {

            ServerModels.ServerSnapshot started = server.startServer(
                    NetworkMode.LAN, lanIp, true, true, 0, 0, List.of(
                            new ServerDashboardController.AccountInput("alice", "alice-lan-pw".toCharArray()),
                            new ServerDashboardController.AccountInput("bob", "bob-lan-pw".toCharArray()),
                            new ServerDashboardController.AccountInput("carol", "carol-lan-pw".toCharArray())
                    )).get(15, TimeUnit.SECONDS);

            assertEquals(ServerModels.ServerState.RUNNING, started.state());
            assertEquals(NetworkMode.LAN, started.networkMode());
            assertEquals(lanIp, started.bindAddress());
            int tcpPort = started.tcpPort();
            int udpPort = started.udpPort();
            assertTrue(tcpPort > 0);
            assertTrue(udpPort > 0);

            // Invalid credentials rejected over LAN
            var badLogin = alice.connectAndLogin(
                    NetworkMode.LAN, true, lanIp, tcpPort, udpPort, "alice", "wrong-pw".toCharArray());
            assertThrows(ExecutionException.class, () -> badLogin.get(10, TimeUnit.SECONDS));
            await(() -> alice.transport().state() == com.netsync.client.TcpClient.State.DISCONNECTED, 5_000);

            // Authenticate three clients
            SessionView aliceSession = alice.connectAndLogin(
                    NetworkMode.LAN, true, lanIp, tcpPort, udpPort, "alice", "alice-lan-pw".toCharArray())
                    .get(15, TimeUnit.SECONDS);
            SessionView bobSession = bob.connectAndLogin(
                    NetworkMode.LAN, true, lanIp, tcpPort, udpPort, "bob", "bob-lan-pw".toCharArray())
                    .get(15, TimeUnit.SECONDS);
            SessionView carolSession = carol.connectAndLogin(
                    NetworkMode.LAN, true, lanIp, tcpPort, udpPort, "carol", "carol-lan-pw".toCharArray())
                    .get(15, TimeUnit.SECONDS);

            assertEquals(lanIp, alice.transport().connectedEndpoint().orElseThrow().peerAddress().getHostAddress());
            assertEquals(lanIp, bob.transport().connectedEndpoint().orElseThrow().peerAddress().getHostAddress());

            // Duplicate username rejection over LAN
            try (ClientSessionController dupAlice = new ClientSessionController(Runnable::run, clientsRoot)) {
                var dupAttempt = dupAlice.connectAndLogin(
                        NetworkMode.LAN, true, lanIp, tcpPort, udpPort, "alice", "alice-lan-pw".toCharArray());
                assertThrows(ExecutionException.class, () -> dupAttempt.get(10, TimeUnit.SECONDS));
            }

            // Real UDP heartbeats + presence
            await(() -> alice.isSendingHeartbeats() && bob.isSendingHeartbeats() && carol.isSendingHeartbeats(), 10_000);
            alice.refreshUsers();
            await(() -> alice.usersSnapshot().stream().anyMatch(u -> u.clientId().equals(bobSession.clientId())
                    && u.state() == PresenceState.ONLINE)
                    && alice.usersSnapshot().stream().anyMatch(u -> u.clientId().equals(carolSession.clientId())
                    && u.state() == PresenceState.ONLINE), 10_000);

            // Bidirectional private chat + Carol isolation
            UUID req1 = alice.sendChatMessage(bobSession.clientId(), "LAN hello Bob");
            await(() -> alice.conversationSnapshot(bobSession.clientId()).stream()
                    .anyMatch(m -> req1.equals(m.requestId()) && m.status() == ClientModels.DeliveryStatus.QUEUED), 10_000);
            await(() -> bob.conversationSnapshot(aliceSession.clientId()).stream()
                    .anyMatch(m -> !m.outgoing() && "LAN hello Bob".equals(m.text())), 10_000);

            bob.sendChatMessage(aliceSession.clientId(), "LAN reply Alice");
            await(() -> alice.conversationSnapshot(bobSession.clientId()).stream()
                    .anyMatch(m -> !m.outgoing() && "LAN reply Alice".equals(m.text())), 10_000);
            assertTrue(carol.conversationSnapshot(aliceSession.clientId()).isEmpty());
            assertTrue(carol.conversationSnapshot(bobSession.clientId()).isEmpty());

            // Reject flow over LAN
            alice.sendFile(bobSession.clientId(), sourceFile);
            await(() -> bob.transfersSnapshot().stream()
                    .anyMatch(t -> t.status() == ClientModels.TransferStatus.OFFERED), 10_000);
            UUID rejectId = bob.transfersSnapshot().stream()
                    .filter(t -> t.status() == ClientModels.TransferStatus.OFFERED)
                    .findFirst().orElseThrow().transferId();
            bob.rejectFileOffer(rejectId);
            await(() -> alice.transfersSnapshot().stream()
                    .anyMatch(t -> rejectId.equals(t.transferId()) && t.status() == ClientModels.TransferStatus.REJECTED), 10_000);

            // Accept + SHA-256 verification over LAN
            alice.sendFile(bobSession.clientId(), sourceFile);
            await(() -> bob.transfersSnapshot().stream()
                    .anyMatch(t -> t.status() == ClientModels.TransferStatus.OFFERED && !rejectId.equals(t.transferId())), 10_000);
            UUID acceptId = bob.transfersSnapshot().stream()
                    .filter(t -> t.status() == ClientModels.TransferStatus.OFFERED && !rejectId.equals(t.transferId()))
                    .findFirst().orElseThrow().transferId();
            bob.acceptFileOffer(acceptId);
            await(() -> bob.transfersSnapshot().stream()
                    .anyMatch(t -> acceptId.equals(t.transferId()) && t.status() == ClientModels.TransferStatus.COMPLETED), 15_000);
            ClientModels.TransferItem received = bob.transfersSnapshot().stream()
                    .filter(t -> acceptId.equals(t.transferId())).findFirst().orElseThrow();
            assertTrue(received.sha256Verified());
            assertEquals(expectedSha, received.sha256());
            assertArrayEquals(payload, Files.readAllBytes(received.localFile()));

            // Pending-offer cancellation over LAN
            alice.sendFile(carolSession.clientId(), sourceFile);
            await(() -> carol.transfersSnapshot().stream()
                    .anyMatch(t -> t.status() == ClientModels.TransferStatus.OFFERED), 10_000);
            UUID cancelId = carol.transfersSnapshot().stream()
                    .filter(t -> t.status() == ClientModels.TransferStatus.OFFERED)
                    .findFirst().orElseThrow().transferId();
            alice.cancelFileTransfer(cancelId);
            await(() -> alice.transfersSnapshot().stream()
                    .anyMatch(t -> cancelId.equals(t.transferId()) && t.status() == ClientModels.TransferStatus.CANCELLED), 10_000);
            assertFalse(Files.exists(clientsRoot.resolve(carolSession.clientId().toString()).resolve(cancelId + ".part")));

            // Logout and reconnect with fresh identity
            alice.logout().get(10, TimeUnit.SECONDS);
            await(() -> alice.phase() == ClientModels.ConnectionPhase.DISCONNECTED, 5_000);
            SessionView aliceReconnected = alice.connectAndLogin(
                    NetworkMode.LAN, true, lanIp, tcpPort, udpPort, "alice", "alice-lan-pw".toCharArray())
                    .get(15, TimeUnit.SECONDS);
            assertNotEquals(aliceSession.clientId(), aliceReconnected.clientId());

            // Server shutdown & restart on exact same LAN IP + ports
            server.stopServer().get(15, TimeUnit.SECONDS);
            ServerModels.ServerSnapshot restarted = server.startServer(
                    NetworkMode.LAN, lanIp, true, true, tcpPort, udpPort, List.of(
                            new ServerDashboardController.AccountInput("alice", "alice-lan-pw".toCharArray())
                    )).get(15, TimeUnit.SECONDS);
            assertEquals(ServerModels.ServerState.RUNNING, restarted.state());
            assertEquals(lanIp, restarted.bindAddress());
            assertEquals(tcpPort, restarted.tcpPort());
            assertEquals(udpPort, restarted.udpPort());
        }
    }

    @Test
    void realLanUdpHeartbeatDeliveryExpiryAndRecoveryKeepTcpValid() throws Exception {
        String lanIp = requireActiveLanIpv4();
        DemoServerConfig config = new DemoServerConfig(true, 0, List.of("alice"), 0, NetworkMode.LAN, lanIp, true);
        CredentialStore credentials = DemoAccounts.provision(config, u -> ("disposable-" + u).toCharArray());
        AtomicLong clock = new AtomicLong();

        try (NetSyncServerApplication app = new NetSyncServerApplication(
                config, credentials, NioServer::new, TransferWorkerPool::new, clock::get)) {
            app.start();
            assertEquals(lanIp, app.tcpLocalAddress().getAddress().getHostAddress());
            assertEquals(lanIp, app.udpLocalAddress().getAddress().getHostAddress());

            try (com.netsync.client.TcpClient tcp = new com.netsync.client.TcpClient()) {
                com.netsync.client.CommandRegistry cmds = new com.netsync.client.CommandRegistry();
                com.netsync.client.ClientAuthenticationAdapter auth = new com.netsync.client.ClientAuthenticationAdapter(
                        tcp, cmds, s -> {}, () -> "disposable-alice".toCharArray());
                tcp.connect(lanIp, app.port(), app.udpPort(), ClientConnectionPolicy.lan(true));
                auth.login("alice");
                await(() -> auth.presenceCredentials().isPresent(), 5_000);
                var creds = auth.presenceCredentials().orElseThrow();

                InetSocketAddress udpTarget = new InetSocketAddress(
                        tcp.connectedEndpoint().orElseThrow().peerAddress(), app.udpPort());
                try (HeartbeatSender sender = new HeartbeatSender(
                        udpTarget, ClientConnectionPolicy.lan(true),
                        creds.session().clientId(), creds.presenceToken(), () -> true)) {
                    sender.start();
                    await(() -> app.decodedHeartbeatsForTest() >= 1, 5_000);
                    assertEquals(PresenceState.ONLINE,
                            app.presenceState(creds.session().clientId()).orElse(null));
                    sender.stop();

                    // Advance virtual presence clock past 15s while TCP stays connected -> advisory OFFLINE
                    clock.addAndGet(TimeUnit.SECONDS.toNanos(16));
                    await(() -> app.presenceState(creds.session().clientId()).orElse(null) == PresenceState.OFFLINE, 5_000);
                    assertTrue(tcp.isConnected());

                    // Stale/duplicate sequence 1 must be rejected and keep presence OFFLINE
                    try (HeartbeatSender staleSeq = new HeartbeatSender(
                            udpTarget, ClientConnectionPolicy.lan(true),
                            creds.session().clientId(), creds.presenceToken(), () -> true)) {
                        staleSeq.start();
                        await(() -> app.decodedHeartbeatsForTest() >= 2, 5_000);
                        staleSeq.stop();
                    }
                    assertEquals(PresenceState.OFFLINE,
                            app.presenceState(creds.session().clientId()).orElse(null));

                    // Resuming the session's sender sends sequence 2 -> recovers to ONLINE
                    sender.start();
                    await(() -> app.decodedHeartbeatsForTest() >= 3
                            && app.presenceState(creds.session().clientId()).orElse(null) == PresenceState.ONLINE, 5_000);
                    sender.stop();
                }
                auth.close();
            }
        }
    }

    @Test
    void lanBindConflictsRollBackCleanlyAndReleasePorts() throws Exception {
        String lanIp = requireActiveLanIpv4();
        try (ServerSocket occupiedTcp = new ServerSocket();
             DatagramSocket occupiedUdp = new DatagramSocket(null);
             ServerDashboardController controller = new ServerDashboardController(Runnable::run)) {
            occupiedTcp.bind(new InetSocketAddress(lanIp, 0));
            occupiedUdp.bind(new InetSocketAddress(lanIp, 0));

            var tcpConflict = controller.startServer(NetworkMode.LAN, lanIp, true, true,
                    occupiedTcp.getLocalPort(), 0,
                    List.of(new ServerDashboardController.AccountInput("alice", "pw".toCharArray())));
            assertThrows(ExecutionException.class, () -> tcpConflict.get(15, TimeUnit.SECONDS));

            var udpConflict = controller.startServer(NetworkMode.LAN, lanIp, true, true,
                    0, occupiedUdp.getLocalPort(),
                    List.of(new ServerDashboardController.AccountInput("alice", "pw".toCharArray())));
            assertThrows(ExecutionException.class, () -> udpConflict.get(15, TimeUnit.SECONDS));

            ServerModels.ServerSnapshot recovered = controller.startServer(NetworkMode.LAN, lanIp, true, true,
                    0, 0,
                    List.of(new ServerDashboardController.AccountInput("alice", "pw".toCharArray())))
                    .get(15, TimeUnit.SECONDS);
            assertEquals(ServerModels.ServerState.RUNNING, recovered.state());
            assertEquals(lanIp, recovered.bindAddress());
        }
    }

    private static void await(BooleanSupplier cond, long timeoutMillis) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (!cond.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(cond.getAsBoolean(), "Condition did not become true within " + timeoutMillis + " ms");
    }
}
