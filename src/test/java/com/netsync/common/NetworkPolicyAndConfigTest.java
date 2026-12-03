package com.netsync.common;

import com.netsync.app.DemoServerConfig;
import com.netsync.gui.ServerModels;
import org.junit.jupiter.api.Test;

import java.net.InetAddress;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class NetworkPolicyAndConfigTest {

    @Test
    void defaultsToLocalModeAndPreservesBackwardCompatibleConstructors() {
        DemoServerConfig threeArg = new DemoServerConfig(true, 5050, List.of("alice", "bob"));
        assertEquals(NetworkMode.LOCAL, threeArg.networkMode());
        assertEquals("127.0.0.1", threeArg.bindAddress());
        assertEquals(5050, threeArg.port());
        assertEquals(5051, threeArg.udpPort());
        assertFalse(threeArg.lanAcknowledged());

        DemoServerConfig fourArg = new DemoServerConfig(true, 0, List.of("alice"), 0);
        assertEquals(NetworkMode.LOCAL, fourArg.networkMode());
        assertEquals("127.0.0.1", fourArg.bindAddress());
        assertEquals(0, fourArg.port());
        assertEquals(0, fourArg.udpPort());
    }

    @Test
    void parsesValidExplicitLanCliConfiguration() {
        DemoServerConfig cfg = DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--bind", "192.168.1.100",
                "--users", "alice,bob,carol,david,eve", "--port", "5050", "--udp-port", "5051"
        });
        assertEquals(NetworkMode.LAN, cfg.networkMode());
        assertEquals("192.168.1.100", cfg.bindAddress());
        assertTrue(cfg.insecureDemo());
        assertTrue(cfg.lanAcknowledged());
        assertEquals(5050, cfg.port());
        assertEquals(5051, cfg.udpPort());
        assertEquals(List.of("alice", "bob", "carol", "david", "eve"), cfg.users());

        // Ephemeral ports supported in LAN mode for tests
        DemoServerConfig ephemeral = DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--bind", "10.0.0.15", "--users", "alice", "--port", "0", "--udp-port", "0"
        });
        assertEquals(0, ephemeral.port());
        assertEquals(0, ephemeral.udpPort());
        assertEquals("10.0.0.15", ephemeral.bindAddress());
    }

    @Test
    void acceptsAllRfc1918PrivateRangesAndRejectsNonPrivateOrInvalidAddresses() {
        for (String valid : List.of("10.0.0.1", "10.255.255.254", "172.16.0.1", "172.31.255.254", "192.168.0.1", "192.168.255.254")) {
            ServerNetworkConfig cfg = ServerNetworkConfig.lan(valid, 5050, 5051, true, true);
            assertEquals(valid, cfg.bindAddress());
        }

        for (String invalid : List.of(
                "", "   ", "0.0.0.0", "127.0.0.1", "127.0.1.1",
                "169.254.1.10", "224.0.0.1", "239.255.255.250", "255.255.255.255",
                "8.8.8.8", "1.1.1.1", "192.0.2.1", "172.15.255.254", "172.32.0.1", "192.169.1.1", "11.0.0.1",
                "999.1.1.1", "192.168.1", "192.168.1.1.1", "010.0.0.1", "192.168.1.1/24",
                "::1", "fe80::1", "fd00::1", "localhost", "example.com")) {
            assertThrows(IllegalArgumentException.class,
                    () -> ServerNetworkConfig.lan(invalid, 5050, 5051, true, true),
                    "Expected rejection for bind address: " + invalid);
        }
    }

    @Test
    void rejectsMissingOptInAcknowledgementAndConflictingCliArguments() {
        // LAN without acknowledgement
        assertThrows(IllegalArgumentException.class,
                () -> ServerNetworkConfig.lan("192.168.1.100", 5050, 5051, true, false));
        assertThrows(IllegalArgumentException.class,
                () -> ServerNetworkConfig.lan("192.168.1.100", 5050, 5051, false, true));
        assertThrows(IllegalArgumentException.class,
                () -> new DemoServerConfig(true, 5050, List.of("alice"), 5051, NetworkMode.LAN, "192.168.1.100", false));

        // --lan without --insecure-demo
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--lan", "--bind", "192.168.1.100", "--users", "alice"
        }));
        // --lan without --bind
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--users", "alice"
        }));
        // Non-loopback --bind without --lan
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--bind", "192.168.1.100", "--users", "alice"
        }));
        // Missing --bind argument, duplicate --lan, invalid ports
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--users", "alice", "--bind"
        }));
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--lan", "--bind", "192.168.1.100", "--users", "alice"
        }));
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--bind", "192.168.1.100", "--users", "alice", "--port", "-1"
        }));
        assertThrows(IllegalArgumentException.class, () -> DemoServerConfig.parse(new String[]{
                "--insecure-demo", "--lan", "--bind", "192.168.1.100", "--users", "alice", "--udp-port", "65536"
        }));
    }

    @Test
    void clientConnectionPolicyEnforcesModeAndAddressBoundaries() throws Exception {
        ClientConnectionPolicy local = ClientConnectionPolicy.local();
        assertEquals(InetAddress.getByName("127.0.0.1"), local.resolveAndValidate("127.0.0.1"));
        assertEquals(InetAddress.getByName("127.0.0.1"), local.resolveAndValidate("localhost"));
        assertThrows(IllegalArgumentException.class, () -> local.resolveAndValidate("192.168.1.100"));
        assertThrows(IllegalArgumentException.class, () -> local.resolveAndValidate("8.8.8.8"));
        assertThrows(IllegalArgumentException.class, () -> local.resolveAndValidate("::1"));

        assertThrows(IllegalArgumentException.class, () -> ClientConnectionPolicy.lan(false));
        ClientConnectionPolicy lan = ClientConnectionPolicy.lan(true);
        assertEquals(InetAddress.getByName("192.168.1.100"), lan.resolveAndValidate("192.168.1.100"));
        assertEquals(InetAddress.getByName("10.10.0.5"), lan.resolveAndValidate("10.10.0.5"));
        assertEquals(InetAddress.getByName("172.20.10.2"), lan.resolveAndValidate("172.20.10.2"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("127.0.0.1"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("0.0.0.0"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("169.254.5.5"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("224.0.0.1"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("255.255.255.255"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("8.8.8.8"));
        assertThrows(IllegalArgumentException.class, () -> lan.resolveAndValidate("fe80::1"));
    }

    @Test
    void formatsNonSensitiveConnectionInfoWithoutCredentialsOrTokens() {
        ServerModels.ServerSnapshot snap = new ServerModels.ServerSnapshot(
                ServerModels.ServerState.RUNNING,
                NetworkMode.LAN,
                "192.168.1.50",
                5050,
                5051,
                5,
                42L,
                List.of(),
                0,
                "Running");
        String text = ServerModels.formatConnectionInfo(snap);
        assertTrue(text.contains("NetSync LAN Server"));
        assertTrue(text.contains("Host: 192.168.1.50"));
        assertTrue(text.contains("TCP Port: 5050"));
        assertTrue(text.contains("UDP Port: 5051"));
        assertTrue(text.contains("LAN — unencrypted trusted-network demo"));
    }
}
