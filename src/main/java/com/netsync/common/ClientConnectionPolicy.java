package com.netsync.common;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Objects;

/**
 * Immutable client connection policy binding explicit networking mode and unencrypted LAN acknowledgement
 * to a single connection configuration and generation.
 */
public record ClientConnectionPolicy(NetworkMode mode, boolean lanAcknowledged) {
    public ClientConnectionPolicy {
        Objects.requireNonNull(mode, "Network mode is required");
        if (mode == NetworkMode.LAN && !lanAcknowledged) {
            throw new IllegalArgumentException(
                    "Explicit acknowledgement of unencrypted LAN operation is required for LAN connections");
        }
    }

    public static ClientConnectionPolicy local() {
        return new ClientConnectionPolicy(NetworkMode.LOCAL, false);
    }

    public static ClientConnectionPolicy lan(boolean lanAcknowledged) {
        return new ClientConnectionPolicy(NetworkMode.LAN, lanAcknowledged);
    }

    public Inet4Address resolveAndValidate(String host) throws UnknownHostException {
        return NetworkAddressPolicy.resolveClientTarget(mode, host);
    }

    public Inet4Address validateConnectedAddress(InetAddress peerAddress) {
        return NetworkAddressPolicy.validateAddressForMode(mode, peerAddress, "connections");
    }
}
