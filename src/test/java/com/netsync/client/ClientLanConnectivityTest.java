package com.netsync.client;

import com.netsync.common.*;
import com.netsync.gui.ClientModels;
import com.netsync.gui.ClientSessionController;
import com.netsync.presence.HeartbeatSender;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ClientLanConnectivityTest {
    private static final FrameCodec CODEC = new FrameCodec(new MessageCodec());
    private static final HeartbeatCodec HEARTBEAT_CODEC = new HeartbeatCodec();
    private static final String TOKEN_1 = Base64.getEncoder().encodeToString(new byte[32]);
    private static final String TOKEN_2 = Base64.getEncoder().encodeToString(new byte[]{1, 2, 3, 4, 5, 6, 7, 8,
            9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32});

    @TempDir
    Path tempDir;

    @Test
    void rejectsUnauthorizedRemoteConnectionBeforePasswordPromptOrCredentials() throws Exception {
        AtomicInteger prompts = new AtomicInteger();
        try (TcpClient client = new TcpClient()) {
            CommandRegistry commands = new CommandRegistry();
            ClientAuthenticationAdapter auth = new ClientAuthenticationAdapter(
                    client, commands, s -> {}, () -> {
                prompts.incrementAndGet();
                return "secret-pw".toCharArray();
            });
            // Local mode rejects private IPv4 before socket connect
            assertThrows(IllegalArgumentException.class,
                    () -> client.connect("192.168.1.100", 5050, ClientConnectionPolicy.local()));
            // Unacknowledged LAN policy throws before connect
            assertThrows(IllegalArgumentException.class,
                    () -> client.connect("192.168.1.100", 5050, ClientConnectionPolicy.lan(false)));
            assertEquals(0, prompts.get());
            auth.close();
        }

        try (ClientSessionController gui = new ClientSessionController(Runnable::run, tempDir)) {
            // Attempting remote IPv4 in LOCAL mode fails synchronously without opening socket
            var localToRemote = gui.connectAndLogin(NetworkMode.LOCAL, false, "192.168.1.100", 5050, 5051,
                    "alice", "pw".toCharArray());
            assertThrows(ExecutionException.class, () -> localToRemote.get(5, TimeUnit.SECONDS));

            // Attempting LAN mode without explicit acknowledgement fails synchronously
            var unackedLan = gui.connectAndLogin(NetworkMode.LAN, false, "192.168.1.100", 5050, 5051,
                    "alice", "pw".toCharArray());
            assertThrows(ExecutionException.class, () -> unackedLan.get(5, TimeUnit.SECONDS));
            assertEquals(ClientModels.ConnectionPhase.DISCONNECTED, gui.phase());
        }
    }

    @Test
    void cliRejectsRemoteConnectWithoutExplicitLanOptInAndEnforcesSyntax() throws Exception {
        StringBuffer out = new StringBuffer();
        java.io.Writer syncWriter = new java.io.Writer() {
            @Override public void write(char[] cbuf, int off, int len) { out.append(cbuf, off, len); }
            @Override public void flush() {}
            @Override public void close() {}
        };
        try (TcpClient transport = new TcpClient();
             NetSyncClient cli = new NetSyncClient(transport, new PrintWriter(syncWriter, true))) {
            cli.execute("/connect 192.168.1.100 5050 5051");
            await(() -> out.toString().contains("/connect-lan"));
            assertFalse(transport.isConnected());

            cli.execute("/connect-lan 192.168.1.100");
            await(() -> out.toString().contains("--ack-unencrypted"));
            assertFalse(transport.isConnected());

            cli.execute("/connect-lan 8.8.8.8 5050 5051 --ack-unencrypted");
            await(() -> out.toString().contains("RFC 1918"));
            assertFalse(transport.isConnected());
        }
    }

    @Test
    void endpointCaptureClearsOnDisconnectAndDoesNotSendOldTokenToNewGeneration() throws Exception {
        try (ServerSocket server1 = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             ServerSocket server2 = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"));
             DatagramSocket udp1 = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
             DatagramSocket udp2 = new DatagramSocket(new InetSocketAddress("127.0.0.1", 0));
             TcpClient client = new TcpClient()) {
            udp1.setSoTimeout(3000);
            udp2.setSoTimeout(3000);

            CommandRegistry commands = new CommandRegistry();
            ClientAuthenticationAdapter auth = new ClientAuthenticationAdapter(
                    client, commands, s -> {}, () -> "disposable-pw".toCharArray());
            ClientPresenceAdapter presence = new ClientPresenceAdapter(
                    client, auth, commands, udp1.getLocalPort());

            // Connect generation 1
            client.connect("localhost", server1.getLocalPort(), udp1.getLocalPort(), ClientConnectionPolicy.local());
            try (Socket peer1 = server1.accept()) {
                UUID gen1 = client.connectionId().orElseThrow();
                TcpClient.ConnectedEndpoint ep1 = client.connectedEndpoint().orElseThrow();
                assertEquals(InetAddress.getByName("127.0.0.1"), ep1.peerAddress());
                assertEquals(udp1.getLocalPort(), ep1.udpPort());
                assertEquals(Optional.of(ep1), client.endpointForGeneration(gen1));

                auth.login("alice");
                MessageEnvelope req1 = receive(peer1);
                UUID aliceId1 = UUID.randomUUID();
                send(peer1, new MessageEnvelope(1, MessageType.LOGIN_RESPONSE, UUID.randomUUID(), req1.messageId(),
                        new MessageBody.LoginResponse(aliceId1, "alice", TOKEN_1, 5, 15)));

                Heartbeat hb1 = receiveHeartbeat(udp1);
                assertEquals(aliceId1, hb1.clientId());
                assertEquals(TOKEN_1, hb1.presenceToken());

                // Disconnect clears endpoint and stops heartbeat sender
                client.disconnect();
                assertTrue(client.connectedEndpoint().isEmpty());
                assertTrue(client.endpointForGeneration(gen1).isEmpty());
                await(() -> !presence.isSendingHeartbeats());

                // Reconnect generation 2 with different UDP port and fresh identity
                client.connect("127.0.0.1", server2.getLocalPort(), udp2.getLocalPort(), ClientConnectionPolicy.local());
                try (Socket peer2 = server2.accept()) {
                    UUID gen2 = client.connectionId().orElseThrow();
                    assertNotEquals(gen1, gen2);
                    assertTrue(client.endpointForGeneration(gen1).isEmpty());

                    auth.login("bob");
                    MessageEnvelope req2 = receive(peer2);
                    UUID bobId2 = UUID.randomUUID();
                    send(peer2, new MessageEnvelope(1, MessageType.LOGIN_RESPONSE, UUID.randomUUID(), req2.messageId(),
                            new MessageBody.LoginResponse(bobId2, "bob", TOKEN_2, 5, 15)));

                    Heartbeat hb2 = receiveHeartbeat(udp2);
                    assertEquals(bobId2, hb2.clientId());
                    assertEquals(TOKEN_2, hb2.presenceToken());
                    assertEquals(1, hb2.sequence());

                    // Ensure server 1's UDP socket did not receive token 2
                    udp1.setSoTimeout(150);
                    assertThrows(java.net.SocketTimeoutException.class, () -> receiveHeartbeat(udp1));
                }
            }
            presence.close();
            auth.close();
        }
    }

    @Test
    void heartbeatSenderAcceptsPolicyValidatedLanDestinationAndRejectsInvalidDestinations() throws Exception {
        UUID clientId = UUID.randomUUID();
        InetSocketAddress privateDest = new InetSocketAddress(InetAddress.getByName("192.168.1.100"), 5051);
        HeartbeatSender lanSender = new HeartbeatSender(
                privateDest, ClientConnectionPolicy.lan(true), clientId, TOKEN_1, () -> true);
        lanSender.close();

        assertThrows(IllegalArgumentException.class, () -> new HeartbeatSender(
                new InetSocketAddress(InetAddress.getByName("192.0.2.1"), 5051),
                ClientConnectionPolicy.lan(true), clientId, TOKEN_1, () -> true));
        assertThrows(IllegalArgumentException.class, () -> new HeartbeatSender(
                new InetSocketAddress(InetAddress.getByName("0.0.0.0"), 5051),
                ClientConnectionPolicy.lan(true), clientId, TOKEN_1, () -> true));
        assertThrows(IllegalArgumentException.class, () -> new HeartbeatSender(
                new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 5051),
                ClientConnectionPolicy.lan(true), clientId, TOKEN_1, () -> true));
        assertThrows(IllegalArgumentException.class, () -> new HeartbeatSender(
                privateDest, ClientConnectionPolicy.local(), clientId, TOKEN_1, () -> true));
    }

    private static void send(Socket socket, MessageEnvelope message) throws Exception {
        ByteBuffer buffer = CODEC.encode(message);
        socket.getOutputStream().write(buffer.array(), buffer.position(), buffer.remaining());
    }

    private static MessageEnvelope receive(Socket socket) throws Exception {
        socket.setSoTimeout(3000);
        DataInputStream in = new DataInputStream(socket.getInputStream());
        int size = CODEC.decodeLength(ByteBuffer.wrap(in.readNBytes(4)));
        return (MessageEnvelope) CODEC.decodePayload(ByteBuffer.wrap(in.readNBytes(size)));
    }

    private static Heartbeat receiveHeartbeat(DatagramSocket socket) throws Exception {
        byte[] buf = new byte[ProtocolLimits.MAX_HEARTBEAT_BYTES];
        DatagramPacket packet = new DatagramPacket(buf, buf.length);
        socket.receive(packet);
        byte[] data = new byte[packet.getLength()];
        System.arraycopy(packet.getData(), packet.getOffset(), data, 0, packet.getLength());
        return HEARTBEAT_CODEC.decode(data).orElseThrow();
    }

    private static void await(BooleanSupplier cond) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!cond.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(cond.getAsBoolean());
    }
}
