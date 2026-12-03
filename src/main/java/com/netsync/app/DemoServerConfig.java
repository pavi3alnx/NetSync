package com.netsync.app;

import com.netsync.common.NetworkMode;
import com.netsync.common.ProtocolLimits;
import com.netsync.common.ServerNetworkConfig;
import java.util.*;

/** Explicit disposable authentication demo configuration (Local or LAN mode); never contains passwords. */
public record DemoServerConfig(
        boolean insecureDemo,
        int port,
        List<String> users,
        int udpPort,
        NetworkMode networkMode,
        String bindAddress,
        boolean lanAcknowledged
) {
    public DemoServerConfig(boolean insecureDemo, int port, List<String> users) {
        this(insecureDemo, port, users, ProtocolLimits.UDP_PORT, NetworkMode.LOCAL, ProtocolLimits.BIND_ADDRESS, false);
    }

    public DemoServerConfig(boolean insecureDemo, int port, List<String> users, int udpPort) {
        this(insecureDemo, port, users, udpPort, NetworkMode.LOCAL, ProtocolLimits.BIND_ADDRESS, false);
    }

    public DemoServerConfig {
        Objects.requireNonNull(networkMode, "Network mode is required");
        ServerNetworkConfig validated = new ServerNetworkConfig(
                networkMode, bindAddress, port, udpPort, insecureDemo, lanAcknowledged);
        bindAddress = validated.bindAddress();
        if (users == null || users.isEmpty() || users.size() > ProtocolLimits.MAX_CONNECTIONS)
            throw new IllegalArgumentException("Provide between 1 and 100 disposable demo usernames");
        Set<String> unique = new HashSet<>();
        for (String user : users) {
            if (user == null || !user.matches("[A-Za-z0-9_]{1,32}") || !unique.add(user))
                throw new IllegalArgumentException("Demo usernames must be valid and unique");
        }
        users = List.copyOf(users);
    }

    public ServerNetworkConfig networkConfig() {
        return new ServerNetworkConfig(networkMode, bindAddress, port, udpPort, insecureDemo, lanAcknowledged);
    }

    public static DemoServerConfig parse(String[] args) {
        Objects.requireNonNull(args);
        boolean demo = false;
        boolean lan = false;
        String bindAddress = null;
        int port = ProtocolLimits.TCP_PORT;
        int udpPort = ProtocolLimits.UDP_PORT;
        List<String> users = List.of();
        Set<String> options = new HashSet<>();
        for (int i = 0; i < args.length; i++) {
            String option = args[i];
            if (!Set.of("--insecure-demo", "--lan", "--bind", "--port", "--udp-port", "--users").contains(option)
                    || !options.add(option))
                throw new IllegalArgumentException("Unknown or repeated option");
            switch (option) {
                case "--insecure-demo" -> demo = true;
                case "--lan" -> lan = true;
                case "--bind" -> {
                    if (++i == args.length) throw new IllegalArgumentException("Missing bind address");
                    bindAddress = args[i];
                }
                case "--port" -> {
                    if (++i == args.length) throw new IllegalArgumentException("Missing port");
                    try { port = Integer.parseInt(args[i]); }
                    catch (NumberFormatException e) { throw new IllegalArgumentException("Invalid port"); }
                }
                case "--users" -> {
                    if (++i == args.length) throw new IllegalArgumentException("Missing demo usernames");
                    users = Arrays.asList(args[i].split(",", -1));
                }
                case "--udp-port" -> {
                    if (++i == args.length) throw new IllegalArgumentException("Missing UDP port");
                    try { udpPort = Integer.parseInt(args[i]); }
                    catch (NumberFormatException e) { throw new IllegalArgumentException("Invalid UDP port"); }
                }
                default -> throw new AssertionError();
            }
        }
        NetworkMode mode = lan ? NetworkMode.LAN : NetworkMode.LOCAL;
        String effectiveBind = (mode == NetworkMode.LOCAL && bindAddress == null)
                ? ProtocolLimits.BIND_ADDRESS
                : bindAddress;
        return new DemoServerConfig(demo, port, users, udpPort, mode, effectiveBind, lan);
    }
}
