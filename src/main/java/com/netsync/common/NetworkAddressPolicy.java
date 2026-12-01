package com.netsync.common;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Shared IPv4 address validation and security warning policy for Local and LAN demonstration modes.
 * <p>
 * Local Mode restricts all endpoints to loopback IPv4 addresses. LAN Mode requires explicit opt-in
 * and restricts endpoints to RFC 1918 private IPv4 ranges ({@code 10.0.0.0/8},
 * {@code 172.16.0.0/12}, {@code 192.168.0.0/16}), rejecting wildcard, multicast, broadcast,
 * link-local, public, and IPv6 addresses.
 */
public final class NetworkAddressPolicy {
    public static final String LOCAL_WARNING =
            "INSECURE DEMO: loopback only; use disposable credentials. "
                    + "No transport confidentiality; unsuitable for untrusted networks or deployment.";

    public static final String LAN_WARNING =
            "NetSync LAN Mode is an unencrypted demonstration mode. Credentials, messages, "
                    + "authentication tokens, and transferred files may be exposed to network observers. "
                    + "Use disposable accounts and non-sensitive files on a trusted private network only. "
                    + "Do not expose this server to the Internet.";

    private NetworkAddressPolicy() {}

    /** Returns the operator warning banner corresponding to the requested networking mode. */
    public static String warningFor(NetworkMode mode) {
        Objects.requireNonNull(mode, "Network mode is required");
        return mode == NetworkMode.LAN ? LAN_WARNING : LOCAL_WARNING;
    }

    /**
     * Strictly parses a dotted-quad IPv4 literal without performing DNS resolution.
     * Rejects IPv6 literals, hostnames, leading zeros, out-of-range octets, and whitespace.
     */
    public static Inet4Address parseIpv4Literal(String addressText) {
        if (addressText == null || addressText.isBlank()) {
            throw new IllegalArgumentException("IPv4 address must not be blank");
        }
        String trimmed = addressText.trim();
        if (!trimmed.equals(addressText) || trimmed.indexOf(':') >= 0) {
            throw new IllegalArgumentException("Unsupported address format; enter a valid IPv4 address");
        }
        String[] parts = trimmed.split("\\.", -1);
        if (parts.length != 4) {
            throw new IllegalArgumentException("Invalid IPv4 address syntax");
        }
        byte[] octets = new byte[4];
        for (int i = 0; i < 4; i++) {
            String part = parts[i];
            if (part.isEmpty() || part.length() > 3) {
                throw new IllegalArgumentException("Invalid IPv4 address syntax");
            }
            if (part.length() > 1 && part.charAt(0) == '0') {
                throw new IllegalArgumentException("Invalid IPv4 address syntax");
            }
            int value = 0;
            for (int j = 0; j < part.length(); j++) {
                char c = part.charAt(j);
                if (c < '0' || c > '9') {
                    throw new IllegalArgumentException("Invalid IPv4 address syntax");
                }
                value = value * 10 + (c - '0');
            }
            if (value > 255) {
                throw new IllegalArgumentException("Invalid IPv4 octet value");
            }
            octets[i] = (byte) value;
        }
        try {
            InetAddress addr = InetAddress.getByAddress(octets);
            if (!(addr instanceof Inet4Address ipv4)) {
                throw new IllegalArgumentException("Unsupported address family; IPv4 address required");
            }
            return ipv4;
        } catch (UnknownHostException impossible) {
            throw new IllegalArgumentException("Invalid IPv4 address", impossible);
        }
    }

    /** Returns true if the input consists solely of ASCII digits and dots (an IP literal candidate). */
    public static boolean isIpv4LiteralCandidate(String text) {
        if (text == null || text.isEmpty()) {
            return false;
        }
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if ((c < '0' || c > '9') && c != '.') {
                return false;
            }
        }
        return true;
    }

    /** Returns true iff {@code address} is an RFC 1918 private IPv4 address (excluding loopback, wildcard, link-local, multicast). */
    public static boolean isPrivateIpv4(InetAddress address) {
        if (!(address instanceof Inet4Address)) {
            return false;
        }
        if (address.isLoopbackAddress()
                || address.isAnyLocalAddress()
                || address.isLinkLocalAddress()
                || address.isMulticastAddress()) {
            return false;
        }
        byte[] b = address.getAddress();
        int b0 = b[0] & 0xFF;
        int b1 = b[1] & 0xFF;
        if (b0 == 10) {
            return true;
        }
        if (b0 == 172 && b1 >= 16 && b1 <= 31) {
            return true;
        }
        return b0 == 192 && b1 == 168;
    }

    /** Returns true iff {@code address} is a valid IPv4 loopback address. */
    public static boolean isLoopbackIpv4(InetAddress address) {
        return address instanceof Inet4Address && address.isLoopbackAddress();
    }

    /** Validates a server bind IPv4 address according to the selected {@link NetworkMode}. */
    public static Inet4Address validateServerBindAddress(NetworkMode mode, String bindAddress) {
        Objects.requireNonNull(mode, "Network mode is required");
        if (mode == NetworkMode.LOCAL) {
            String effective = (bindAddress == null || bindAddress.isBlank())
                    ? ProtocolLimits.BIND_ADDRESS
                    : bindAddress.trim();
            Inet4Address addr = parseIpv4Literal(effective);
            if (addr.isAnyLocalAddress()) {
                throw new IllegalArgumentException("Wildcard bind addresses (0.0.0.0) are not allowed");
            }
            if (!isLoopbackIpv4(addr)) {
                throw new IllegalArgumentException("Non-loopback bind address requires explicit LAN mode (--lan)");
            }
            return addr;
        }

        if (bindAddress == null || bindAddress.isBlank()) {
            throw new IllegalArgumentException("LAN mode requires an explicit private IPv4 bind address");
        }
        Inet4Address addr = parseIpv4Literal(bindAddress.trim());
        validateLanAddress(addr, "bind");
        return addr;
    }

    /** Validates an already-resolved address against the specified client or server mode. */
    public static Inet4Address validateAddressForMode(NetworkMode mode, InetAddress address, String role) {
        Objects.requireNonNull(mode, "Network mode is required");
        if (address == null) {
            throw new IllegalArgumentException("Network address is required");
        }
        if (!(address instanceof Inet4Address ipv4)) {
            throw new IllegalArgumentException("Unsupported address family; IPv4 address required");
        }
        if (ipv4.isAnyLocalAddress()) {
            throw new IllegalArgumentException("Wildcard addresses (0.0.0.0) are not allowed");
        }
        if (ipv4.isMulticastAddress()) {
            throw new IllegalArgumentException("Multicast addresses are not allowed");
        }
        if (mode == NetworkMode.LOCAL) {
            if (!ipv4.isLoopbackAddress()) {
                throw new IllegalArgumentException(
                        "Local Mode requires a loopback address; select LAN Mode for private network " + role);
            }
            return ipv4;
        }
        validateLanAddress(ipv4, role);
        return ipv4;
    }

    /**
     * Resolves and validates a client target host (IPv4 literal or hostname) once so TCP and UDP
     * use the exact same validated peer IPv4 address.
     */
    public static Inet4Address resolveClientTarget(NetworkMode mode, String host) throws UnknownHostException {
        Objects.requireNonNull(mode, "Network mode is required");
        if (host == null || host.isBlank()) {
            throw new IllegalArgumentException("Server host is required");
        }
        String trimmed = host.trim();
        if (trimmed.indexOf(':') >= 0) {
            throw new IllegalArgumentException("IPv6 addresses are not supported; enter an IPv4 address");
        }
        if (isIpv4LiteralCandidate(trimmed)) {
            Inet4Address literal = parseIpv4Literal(trimmed);
            return validateAddressForMode(mode, literal, "connections");
        }
        if (mode == NetworkMode.LAN && !trimmed.equalsIgnoreCase("localhost")) {
            // Hostnames are allowed only if they resolve to policy-compliant IPv4 addresses,
            // though direct RFC 1918 IPv4 literals are strongly preferred.
        }
        InetAddress[] resolved = InetAddress.getAllByName(trimmed);
        List<Inet4Address> ipv4Candidates = new ArrayList<>();
        for (InetAddress addr : resolved) {
            if (addr instanceof Inet4Address ipv4) {
                ipv4Candidates.add(ipv4);
            }
        }
        if (ipv4Candidates.isEmpty()) {
            throw new IllegalArgumentException("Unsupported address family; host did not resolve to an IPv4 address");
        }
        for (Inet4Address candidate : ipv4Candidates) {
            validateAddressForMode(mode, candidate, "connections");
        }
        return ipv4Candidates.getFirst();
    }

    private static void validateLanAddress(Inet4Address addr, String role) {
        if (addr.isAnyLocalAddress()) {
            throw new IllegalArgumentException("Wildcard addresses (0.0.0.0) are not allowed for LAN " + role);
        }
        if (addr.isLoopbackAddress()) {
            throw new IllegalArgumentException("Loopback addresses (127.0.0.0/8) are not valid LAN " + role + " addresses");
        }
        if (addr.isLinkLocalAddress()) {
            throw new IllegalArgumentException("Link-local addresses (169.254.0.0/16) are not valid LAN " + role + " addresses");
        }
        if (addr.isMulticastAddress()) {
            throw new IllegalArgumentException("Multicast addresses are not allowed for LAN " + role);
        }
        if (isBroadcastLiteral(addr)) {
            throw new IllegalArgumentException("Broadcast addresses are not allowed for LAN " + role);
        }
        if (!isPrivateIpv4(addr)) {
            throw new IllegalArgumentException(
                    "LAN Mode allows only RFC 1918 private IPv4 addresses (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16)");
        }
    }

    private static boolean isBroadcastLiteral(Inet4Address addr) {
        byte[] b = addr.getAddress();
        return (b[0] & 0xFF) == 255 && (b[1] & 0xFF) == 255
                && (b[2] & 0xFF) == 255 && (b[3] & 0xFF) == 255;
    }
}
