package com.netsync.common;

import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.util.Objects;

/**
 * Immutable, validated networking configuration shared across CLI, GUI, TCP, and UDP server components.
 */
public record ServerNetworkConfig(
        NetworkMode mode,
        String bindAddress,
        int tcpPort,
        int udpPort,
        boolean insecureDemoAcknowledged,
        boolean lanAcknowledged
) {
    public ServerNetworkConfig {
        Objects.requireNonNull(mode, "Network mode is required");
        if (!insecureDemoAcknowledged) {
            throw new IllegalArgumentException("Explicit --insecure-demo enablement is required");
        }
        if (tcpPort < 0 || tcpPort > 65535) {
            throw new IllegalArgumentException("TCP port must be from 0 to 65535");
        }
        if (udpPort < 0 || udpPort > 65535) {
            throw new IllegalArgumentException("UDP port must be from 0 to 65535");
        }
        if (mode == NetworkMode.LAN && !lanAcknowledged) {
            throw new IllegalArgumentException("Explicit acknowledgement of unencrypted LAN operation is required");
        }
        Inet4Address validated = NetworkAddressPolicy.validateServerBindAddress(mode, bindAddress);
        bindAddress = validated.getHostAddress();
    }

    public static ServerNetworkConfig local(int tcpPort, int udpPort, boolean insecureDemoAcknowledged) {
        return new ServerNetworkConfig(
                NetworkMode.LOCAL,
                ProtocolLimits.BIND_ADDRESS,
                tcpPort,
                udpPort,
                insecureDemoAcknowledged,
                false);
    }

    public static ServerNetworkConfig lan(
            String bindAddress,
            int tcpPort,
            int udpPort,
            boolean insecureDemoAcknowledged,
            boolean lanAcknowledged) {
        return new ServerNetworkConfig(
                NetworkMode.LAN,
                bindAddress,
                tcpPort,
                udpPort,
                insecureDemoAcknowledged,
                lanAcknowledged);
    }

    public Inet4Address inetAddress() {
        return NetworkAddressPolicy.validateServerBindAddress(mode, bindAddress);
    }

    public InetSocketAddress tcpSocketAddress() {
        return new InetSocketAddress(inetAddress(), tcpPort);
    }

    public InetSocketAddress udpSocketAddress() {
        return new InetSocketAddress(inetAddress(), udpPort);
    }
}
