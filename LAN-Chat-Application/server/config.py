"""
Configuration settings and network discovery helpers for the LAN Chat Server.
"""

from __future__ import annotations

import socket

# Bind to all available network interfaces by default so both localhost
# (127.0.0.1) and other computers on the LAN can connect to this server.
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000
DISCOVERY_PORT = 5001
DISCOVERY_PROBE = b"LANCHAT_DISCOVER"

ROOM_NAME = "LAN Group Chat"
MAX_CLIENTS = 50
ACCEPT_TIMEOUT_SECONDS = 0.5
HANDSHAKE_TIMEOUT_SECONDS = 5.0


def get_lan_ip() -> str:
    """
    Detect the primary local LAN IPv4 address of this machine.

    Uses a non-transmitting UDP socket connect to inspect the OS routing table,
    falling back to hostname lookup or 127.0.0.1 if offline.
    """
    probe_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        probe_socket.connect(("8.8.8.8", 80))
        ip_addr = probe_socket.getsockname()[0]
        if ip_addr and not ip_addr.startswith("127."):
            return ip_addr
    except OSError:
        pass
    finally:
        probe_socket.close()

    try:
        hostname_ip = socket.gethostbyname(socket.gethostname())
        if hostname_ip and not hostname_ip.startswith("127."):
            return hostname_ip
    except OSError:
        pass

    return "127.0.0.1"
