package com.netsync.common;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Enumeration;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Deterministic, testable discovery of active local RFC 1918 private IPv4 interfaces suitable for LAN Mode.
 * <p>
 * Never performs subnet scans or remote discovery, and never automatically picks the first interface;
 * callers must present discovered interfaces for explicit operator selection and revalidate immediately
 * before socket binding.
 */
public final class NetworkInterfaceDiscovery {

    public enum AdapterCategory {
        ETHERNET(0, "Ethernet"),
        WIFI(1, "Wi-Fi"),
        OTHER_PHYSICAL(2, "Physical"),
        VIRTUAL_OR_VPN(3, "Virtual/VPN");

        private final int sortOrder;
        private final String label;

        AdapterCategory(int sortOrder, String label) {
            this.sortOrder = sortOrder;
            this.label = label;
        }

        public int sortOrder() { return sortOrder; }
        public String label() { return label; }
    }

    /** Immutable snapshot of a local network interface for pure filtering and ordering tests. */
    public record InterfaceSnapshot(
            String name,
            String displayName,
            boolean up,
            boolean loopback,
            boolean pointToPoint,
            boolean virtual,
            byte[] hardwareAddress,
            List<InetAddress> addresses
    ) {
        public InterfaceSnapshot {
            name = name == null ? "" : name;
            displayName = displayName == null ? name : displayName;
            hardwareAddress = hardwareAddress == null ? null : hardwareAddress.clone();
            addresses = addresses == null ? List.of() : List.copyOf(addresses);
        }

        @Override
        public byte[] hardwareAddress() {
            return hardwareAddress == null ? null : hardwareAddress.clone();
        }
    }

    /** Eligible private IPv4 endpoint discovered on an active local interface. */
    public record DiscoveredInterface(
            String name,
            String displayName,
            String ipv4Address,
            Inet4Address address,
            AdapterCategory category,
            boolean likelyVirtualOrVpn
    ) {
        public DiscoveredInterface {
            Objects.requireNonNull(name);
            Objects.requireNonNull(displayName);
            Objects.requireNonNull(ipv4Address);
            Objects.requireNonNull(address);
            Objects.requireNonNull(category);
        }

        /** Human-readable label for GUI selection lists. */
        public String displayLabel() {
            String desc = displayName.isBlank() ? name : displayName;
            return ipv4Address + " — " + desc + " [" + category.label() + "]";
        }
    }

    @FunctionalInterface
    public interface SnapshotProvider {
        List<InterfaceSnapshot> snapshots() throws IOException;
    }

    private final SnapshotProvider provider;

    private NetworkInterfaceDiscovery(SnapshotProvider provider) {
        this.provider = Objects.requireNonNull(provider, "provider");
    }

    /** System-backed discovery using Java's {@link NetworkInterface} API. */
    public static NetworkInterfaceDiscovery system() {
        return new NetworkInterfaceDiscovery(NetworkInterfaceDiscovery::readSystemSnapshots);
    }

    /** Test seam backed by synthetic interface snapshots. */
    public static NetworkInterfaceDiscovery fromProvider(SnapshotProvider provider) {
        return new NetworkInterfaceDiscovery(provider);
    }

    /**
     * Discovers all active, non-loopback, RFC 1918 private IPv4 addresses on this machine,
     * sorted deterministically with physical Ethernet/Wi-Fi adapters prioritized ahead of
     * likely virtual or VPN interfaces.
     */
    public List<DiscoveredInterface> discoverLanInterfaces() throws IOException {
        List<InterfaceSnapshot> snapshots = provider.snapshots();
        if (snapshots == null || snapshots.isEmpty()) {
            return List.of();
        }
        List<DiscoveredInterface> discovered = new ArrayList<>();
        for (InterfaceSnapshot iface : snapshots) {
            if (iface == null || !iface.up() || iface.loopback()) {
                continue;
            }
            if (isUnsupportedInterfaceName(iface.name(), iface.displayName())) {
                continue;
            }
            boolean likelyVirtual = isLikelyVirtualOrVpn(iface);
            AdapterCategory category = classify(iface, likelyVirtual);
            for (InetAddress addr : iface.addresses()) {
                if (addr instanceof Inet4Address ipv4 && NetworkAddressPolicy.isPrivateIpv4(ipv4)) {
                    discovered.add(new DiscoveredInterface(
                            iface.name(),
                            iface.displayName(),
                            ipv4.getHostAddress(),
                            ipv4,
                            category,
                            likelyVirtual));
                }
            }
        }
        discovered.sort(Comparator
                .comparingInt((DiscoveredInterface d) -> d.category().sortOrder())
                .thenComparing(DiscoveredInterface::displayName, String.CASE_INSENSITIVE_ORDER)
                .thenComparing(DiscoveredInterface::name, String.CASE_INSENSITIVE_ORDER)
                .thenComparing(DiscoveredInterface::ipv4Address));
        return List.copyOf(discovered);
    }

    /**
     * Revalidates immediately before binding that {@code address} is currently assigned to an active
     * eligible local network interface.
     */
    public DiscoveredInterface requireActiveLocalIpv4(InetAddress address) throws IOException {
        Objects.requireNonNull(address, "Bind address is required");
        if (!(address instanceof Inet4Address ipv4) || !NetworkAddressPolicy.isPrivateIpv4(ipv4)) {
            throw new IllegalArgumentException(
                    "LAN bind address must be an RFC 1918 private IPv4 address");
        }
        String target = ipv4.getHostAddress();
        for (DiscoveredInterface candidate : discoverLanInterfaces()) {
            if (candidate.ipv4Address().equals(target)) {
                return candidate;
            }
        }
        throw new IllegalArgumentException(
                "Selected LAN bind address " + target + " is not assigned to any active local IPv4 interface");
    }

    private static List<InterfaceSnapshot> readSystemSnapshots() throws IOException {
        try {
            Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
            if (interfaces == null) {
                return List.of();
            }
            List<InterfaceSnapshot> result = new ArrayList<>();
            for (NetworkInterface iface : Collections.list(interfaces)) {
                boolean up;
                boolean loopback;
                boolean p2p;
                byte[] mac;
                try {
                    up = iface.isUp();
                    loopback = iface.isLoopback();
                    p2p = iface.isPointToPoint();
                    mac = iface.getHardwareAddress();
                } catch (SocketException ignored) {
                    continue;
                }
                List<InetAddress> addrs = Collections.list(iface.getInetAddresses());
                result.add(new InterfaceSnapshot(
                        iface.getName(),
                        iface.getDisplayName(),
                        up,
                        loopback,
                        p2p,
                        iface.isVirtual(),
                        mac,
                        addrs));
            }
            return result;
        } catch (SocketException e) {
            throw new IOException("Unable to inspect local network interfaces", e);
        }
    }

    private static boolean isUnsupportedInterfaceName(String name, String displayName) {
        String combined = (name + " " + displayName).toLowerCase(Locale.ROOT);
        return combined.contains("teredo")
                || combined.contains("isatap")
                || combined.contains("6to4")
                || combined.contains("bluetooth");
    }

    private static boolean isLikelyVirtualOrVpn(InterfaceSnapshot iface) {
        if (iface.virtual() || iface.pointToPoint()) {
            return true;
        }
        byte[] mac = iface.hardwareAddress();
        if (mac == null || mac.length == 0 || isAllZeroMac(mac)) {
            return true;
        }
        if (isKnownVirtualMac(mac)) {
            return true;
        }
        String combined = (iface.name() + " " + iface.displayName()).toLowerCase(Locale.ROOT);
        return combined.contains("vethernet")
                || combined.contains("hyper-v")
                || combined.contains("wsl")
                || combined.contains("vmware")
                || combined.contains("virtualbox")
                || combined.contains("vbox")
                || combined.contains("virtual")
                || combined.contains("docker")
                || combined.contains("podman")
                || combined.contains("tailscale")
                || combined.contains("zerotier")
                || combined.contains("wireguard")
                || combined.contains("openvpn")
                || combined.contains("vpn")
                || combined.contains("hamachi")
                || combined.contains("radmin")
                || combined.contains("km-test")
                || combined.contains("loopback")
                || matchesTokenPrefix(iface.name().toLowerCase(Locale.ROOT), "tun", "tap", "wg", "utun", "docker", "veth", "br-");
    }

    private static boolean isAllZeroMac(byte[] mac) {
        for (byte b : mac) {
            if (b != 0) {
                return false;
            }
        }
        return true;
    }

    private static boolean isKnownVirtualMac(byte[] mac) {
        if (mac.length < 3) {
            return false;
        }
        int b0 = mac[0] & 0xFF;
        int b1 = mac[1] & 0xFF;
        int b2 = mac[2] & 0xFF;
        // Locally administered bit (IEEE 802) commonly used by Hyper-V / Docker / container bridges
        if ((b0 & 0x02) != 0) {
            return true;
        }
        // Hyper-V (00:15:5D), VMware (00:05:69, 00:0C:29, 00:50:56), VirtualBox (08:00:27), QEMU (52:54:00)
        return (b0 == 0x00 && b1 == 0x15 && b2 == 0x5D)
                || (b0 == 0x00 && b1 == 0x05 && b2 == 0x69)
                || (b0 == 0x00 && b1 == 0x0C && b2 == 0x29)
                || (b0 == 0x00 && b1 == 0x50 && b2 == 0x56)
                || (b0 == 0x08 && b1 == 0x00 && b2 == 0x27)
                || (b0 == 0x52 && b1 == 0x54 && b2 == 0x00);
    }

    private static boolean matchesTokenPrefix(String name, String... prefixes) {
        for (String prefix : prefixes) {
            if (name.startsWith(prefix)) {
                return true;
            }
        }
        return false;
    }

    private static AdapterCategory classify(InterfaceSnapshot iface, boolean likelyVirtual) {
        if (likelyVirtual) {
            return AdapterCategory.VIRTUAL_OR_VPN;
        }
        String combined = (iface.name() + " " + iface.displayName()).toLowerCase(Locale.ROOT);
        if (combined.contains("wi-fi")
                || combined.contains("wifi")
                || combined.contains("wlan")
                || combined.contains("wireless")
                || combined.contains("802.11")) {
            return AdapterCategory.WIFI;
        }
        if (combined.contains("ethernet")
                || combined.contains("gigabit")
                || combined.contains("pcie")
                || matchesTokenPrefix(iface.name().toLowerCase(Locale.ROOT), "eth", "en")) {
            return AdapterCategory.ETHERNET;
        }
        return AdapterCategory.OTHER_PHYSICAL;
    }
}
