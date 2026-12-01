package com.netsync.gui;

import com.netsync.common.NetworkMode;
import com.netsync.common.PresenceState;
import com.netsync.common.ProtocolLimits;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Immutable UI view models for the NetSync graphical server dashboard. */
public final class ServerModels {
    private ServerModels() {}

    public enum ServerState {
        STOPPED,
        STARTING,
        RUNNING,
        STOPPING,
        FAILED
    }

    public record MonitoredSession(UUID clientId, String username, UUID connectionId, PresenceState presenceState) {}

    public record ActivityLogEntry(Instant timestamp, String level, String message) {}

    public record ServerSnapshot(
            ServerState state,
            NetworkMode networkMode,
            String bindAddress,
            int tcpPort,
            int udpPort,
            int configuredAccountCount,
            long uptimeSeconds,
            List<MonitoredSession> sessions,
            int activeTransferCount,
            String statusMessage
    ) {
        public ServerSnapshot {
            networkMode = networkMode == null ? NetworkMode.LOCAL : networkMode;
            sessions = List.copyOf(sessions);
        }

        public ServerSnapshot(
                ServerState state,
                String bindAddress,
                int tcpPort,
                int udpPort,
                int configuredAccountCount,
                long uptimeSeconds,
                List<MonitoredSession> sessions,
                int activeTransferCount,
                String statusMessage) {
            this(state, NetworkMode.LOCAL, bindAddress, tcpPort, udpPort,
                    configuredAccountCount, uptimeSeconds, sessions, activeTransferCount, statusMessage);
        }

        public static ServerSnapshot stopped(int tcpPort, int udpPort, int accountCount, String message) {
            return new ServerSnapshot(ServerState.STOPPED, NetworkMode.LOCAL, ProtocolLimits.BIND_ADDRESS,
                    tcpPort, udpPort, accountCount, 0L, List.of(), 0, message);
        }
    }

    /** Formats non-sensitive runtime connection details for clipboard sharing. */
    public static String formatConnectionInfo(ServerSnapshot snapshot) {
        if (snapshot == null) {
            return "";
        }
        String modeHeader = snapshot.networkMode() == NetworkMode.LAN
                ? "NetSync LAN Server"
                : "NetSync Local Server";
        String modeDetail = snapshot.networkMode() == NetworkMode.LAN
                ? "LAN — unencrypted trusted-network demo"
                : "LOCAL — loopback-only unencrypted demo";
        return modeHeader + System.lineSeparator()
                + "Host: " + snapshot.bindAddress() + System.lineSeparator()
                + "TCP Port: " + snapshot.tcpPort() + System.lineSeparator()
                + "UDP Port: " + snapshot.udpPort() + System.lineSeparator()
                + "Mode: " + modeDetail;
    }
}
