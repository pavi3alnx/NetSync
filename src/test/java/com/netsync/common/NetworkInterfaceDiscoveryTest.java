package com.netsync.common;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetAddress;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class NetworkInterfaceDiscoveryTest {

    private static final byte[] PHYSICAL_MAC_1 = new byte[]{0x34, 0x17, (byte) 0xEB, 0x01, 0x02, 0x03};
    private static final byte[] PHYSICAL_MAC_2 = new byte[]{0x48, 0x2A, (byte) 0xE3, 0x10, 0x20, 0x30};
    private static final byte[] HYPERV_MAC = new byte[]{0x00, 0x15, 0x5D, 0x12, 0x34, 0x56};
    private static final byte[] LOCALLY_ADMIN_MAC = new byte[]{0x02, 0x42, (byte) 0xAC, 0x11, 0x00, 0x02};

    @Test
    void filtersOutInactiveLoopbackLinkLocalPublicAndIpv6Addresses() throws Exception {
        List<NetworkInterfaceDiscovery.InterfaceSnapshot> snapshots = List.of(
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "lo", "Loopback Pseudo-Interface", true, true, false, false, null,
                        List.of(InetAddress.getByName("127.0.0.1"), InetAddress.getByName("::1"))),
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "eth0", "Realtek PCIe GbE Family Controller", false, false, false, false, PHYSICAL_MAC_1,
                        List.of(InetAddress.getByName("192.168.1.20"))),
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "wlan0", "Intel Wi-Fi 6 AX201", true, false, false, false, PHYSICAL_MAC_2,
                        List.of(
                                InetAddress.getByName("169.254.12.34"),
                                InetAddress.getByName("8.8.8.8"),
                                InetAddress.getByName("fe80::1"),
                                InetAddress.getByName("0.0.0.0"),
                                InetAddress.getByName("224.0.0.1"),
                                InetAddress.getByName("192.168.1.105"),
                                InetAddress.getByName("10.10.2.15"))));

        NetworkInterfaceDiscovery discovery = NetworkInterfaceDiscovery.fromProvider(() -> snapshots);
        List<NetworkInterfaceDiscovery.DiscoveredInterface> discovered = discovery.discoverLanInterfaces();

        assertEquals(2, discovered.size());
        assertEquals("10.10.2.15", discovered.get(0).ipv4Address());
        assertEquals("192.168.1.105", discovered.get(1).ipv4Address());
        assertEquals(NetworkInterfaceDiscovery.AdapterCategory.WIFI, discovered.get(0).category());
        assertFalse(discovered.get(0).likelyVirtualOrVpn());
    }

    @Test
    void prioritizesPhysicalEthernetAndWifiAheadOfVirtualAndVpnAdaptersDeterministically() throws Exception {
        List<NetworkInterfaceDiscovery.InterfaceSnapshot> snapshots = List.of(
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "eth99", "vEthernet (WSL (Hyper-V firewall))", true, false, false, false, HYPERV_MAC,
                        List.of(InetAddress.getByName("172.25.80.1"))),
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "tun0", "WireGuard Tunnel", true, false, true, false, null,
                        List.of(InetAddress.getByName("10.8.0.2"))),
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "docker0", "Docker Bridge", true, false, false, false, LOCALLY_ADMIN_MAC,
                        List.of(InetAddress.getByName("172.17.0.1"))),
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "wlan0", "Wi-Fi", true, false, false, false, PHYSICAL_MAC_2,
                        List.of(InetAddress.getByName("192.168.1.50"))),
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "eth0", "Ethernet", true, false, false, false, PHYSICAL_MAC_1,
                        List.of(InetAddress.getByName("192.168.1.40"))));

        NetworkInterfaceDiscovery discovery = NetworkInterfaceDiscovery.fromProvider(() -> snapshots);
        List<NetworkInterfaceDiscovery.DiscoveredInterface> result = discovery.discoverLanInterfaces();

        assertEquals(5, result.size());
        assertEquals("192.168.1.40", result.get(0).ipv4Address());
        assertEquals(NetworkInterfaceDiscovery.AdapterCategory.ETHERNET, result.get(0).category());
        assertFalse(result.get(0).likelyVirtualOrVpn());

        assertEquals("192.168.1.50", result.get(1).ipv4Address());
        assertEquals(NetworkInterfaceDiscovery.AdapterCategory.WIFI, result.get(1).category());
        assertFalse(result.get(1).likelyVirtualOrVpn());

        for (int i = 2; i < result.size(); i++) {
            assertTrue(result.get(i).likelyVirtualOrVpn(), "Expected virtual/VPN flag for " + result.get(i).displayName());
            assertEquals(NetworkInterfaceDiscovery.AdapterCategory.VIRTUAL_OR_VPN, result.get(i).category());
        }
    }

    @Test
    void handlesEmptyListsDiscoveryFailuresAndSelectionInvalidation() throws Exception {
        NetworkInterfaceDiscovery empty = NetworkInterfaceDiscovery.fromProvider(List::of);
        assertTrue(empty.discoverLanInterfaces().isEmpty());
        assertThrows(IllegalArgumentException.class,
                () -> empty.requireActiveLocalIpv4(InetAddress.getByName("192.168.1.50")));

        NetworkInterfaceDiscovery failing = NetworkInterfaceDiscovery.fromProvider(() -> {
            throw new IOException("Adapter enumeration error");
        });
        assertThrows(IOException.class, failing::discoverLanInterfaces);

        // Simulate adapter IP disappearing before bind
        List<NetworkInterfaceDiscovery.InterfaceSnapshot> mutable = new java.util.ArrayList<>(List.of(
                new NetworkInterfaceDiscovery.InterfaceSnapshot(
                        "wlan0", "Wi-Fi", true, false, false, false, PHYSICAL_MAC_2,
                        List.of(InetAddress.getByName("192.168.1.50")))));
        NetworkInterfaceDiscovery dynamic = NetworkInterfaceDiscovery.fromProvider(() -> List.copyOf(mutable));
        assertEquals("192.168.1.50",
                dynamic.requireActiveLocalIpv4(InetAddress.getByName("192.168.1.50")).ipv4Address());

        mutable.clear();
        assertThrows(IllegalArgumentException.class,
                () -> dynamic.requireActiveLocalIpv4(InetAddress.getByName("192.168.1.50")));
    }
}
