package com.netsync.common;

/**
 * Explicit networking mode for NetSync server and client transports.
 * {@link #LOCAL} is always the default and restricts communication to loopback.
 */
public enum NetworkMode {
    LOCAL,
    LAN
}
