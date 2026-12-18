"""
Multi-threaded TCP Chat Server and Server Management Dashboard.

Run with GUI management dashboard (default):
    python server/server.py

Run in headless CLI mode:
    python server/server.py --cli --host 0.0.0.0 --port 5000
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import queue
import socket
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

# Allow direct execution via `python server/server.py` from project root
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.protocol import (  # noqa: E402
    FILE_CHUNK_SIZE,
    MAX_FILE_SIZE,
    MAX_PAYLOAD_SIZE,
    MSG_CHAT_MESSAGE,
    MSG_DISCONNECT,
    MSG_FILE_ABORT,
    MSG_FILE_CHUNK,
    MSG_FILE_END,
    MSG_FILE_OFFER,
    MSG_HISTORY,
    MSG_JOIN_REQUEST,
    MSG_PRIVATE_MESSAGE,
    MSG_SYSTEM_NOTICE,
    MSG_TYPING,
    MSG_VOICE_MESSAGE,
    ProtocolError,
    RecoverableProtocolError,
    current_timestamp,
    format_file_size,
    make_chat_message,
    make_disconnect,
    make_error,
    make_file_abort,
    make_file_chunk,
    make_file_end,
    make_file_offer,
    make_history,
    make_join_response,
    make_private_message,
    make_system_notice,
    make_typing,
    make_user_list,
    make_voice_message,
    recv_packet,
    send_packet,
    sanitize_filename,
    validate_host_port,
    validate_message_text,
    validate_sha256,
    validate_username,
    validate_voice_payload,
)
from server.config import (  # noqa: E402
    ACCEPT_TIMEOUT_SECONDS,
    DEFAULT_HOST,
    DEFAULT_PORT,
    DISCOVERY_PORT,
    DISCOVERY_PROBE,
    HANDSHAKE_TIMEOUT_SECONDS,
    MAX_CLIENTS,
    ROOM_NAME,
    get_lan_ip,
)


@dataclass
class ActiveFileTransfer:
    """Tracks one in-progress chunked file upload from a client."""

    transfer_id: str
    filename: str
    declared_size: int
    recipient_key: str | None
    recipient_username: str | None
    bytes_received: int = 0
    expected_index: int = 0


@dataclass
class ClientSession:
    """Represents one connected chat client."""

    username: str
    sock: socket.socket
    address: tuple[str, int]
    send_lock: threading.Lock
    last_voice_sent_at: float = 0.0
    active_upload: ActiveFileTransfer | None = None


class ChatServer:
    """
    Centralized TCP Chat Server handling concurrent clients with multithreading.
    """

    def __init__(
        self,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        room_name: str = ROOM_NAME,
        max_clients: int = MAX_CLIENTS,
        on_log: Callable[[str], None] | None = None,
        on_clients_changed: Callable[[list[str]], None] | None = None,
        on_status_changed: Callable[[bool], None] | None = None,
        history_dir: Path | str | None = None,
        history_max_bytes: int = 5 * 1024 * 1024,
        history_max_files: int = 3,
        history_replay_limit: int = 50,
        discovery_port: int | None = DISCOVERY_PORT,
    ) -> None:
        self.host = host
        self.port = port
        self.room_name = room_name
        self.max_clients = max_clients
        self.discovery_port = discovery_port

        self._on_log = on_log
        self._on_clients_changed = on_clients_changed
        self._on_status_changed = on_status_changed

        self._server_socket: socket.socket | None = None
        self._discovery_socket: socket.socket | None = None
        self._running = threading.Event()
        self._accept_thread: threading.Thread | None = None
        self._discovery_thread: threading.Thread | None = None

        self._clients_lock = threading.Lock()
        # Keyed by lowercase username for case-insensitive uniqueness
        self._clients: dict[str, ClientSession] = {}
        self._client_threads: set[threading.Thread] = set()

        self.history_dir = Path(history_dir) if history_dir is not None else (_PROJECT_ROOT / "logs")
        self.history_file = self.history_dir / "chat_history.jsonl"
        self.history_max_bytes = history_max_bytes
        self.history_max_files = history_max_files
        self.history_replay_limit = history_replay_limit
        self._history_lock = threading.Lock()

    @property
    def is_running(self) -> bool:
        return self._running.is_set()

    @property
    def bound_port(self) -> int:
        if self._server_socket is not None:
            try:
                return int(self._server_socket.getsockname()[1])
            except OSError:
                pass
        return self.port

    @property
    def bound_discovery_port(self) -> int | None:
        if self._discovery_socket is not None:
            try:
                return int(self._discovery_socket.getsockname()[1])
            except OSError:
                pass
        return self.discovery_port

    def get_online_users(self) -> list[str]:
        """Return a sorted list of currently connected usernames."""
        with self._clients_lock:
            return sorted((c.username for c in self._clients.values()), key=str.lower)

    def get_client_count(self) -> int:
        with self._clients_lock:
            return len(self._clients)

    def _get_session_by_username(self, username: str) -> ClientSession | None:
        if not isinstance(username, str):
            return None
        key = username.strip().lower()
        if not key:
            return None
        with self._clients_lock:
            return self._clients.get(key)

    # ------------------------------------------------------------------
    # Server-side Chat History Logging & Replay (Phase 5)
    # ------------------------------------------------------------------

    def _rotate_history_if_needed(self) -> None:
        """Rotate chat_history.jsonl when it exceeds history_max_bytes (caller holds _history_lock)."""
        if not self.history_file.exists():
            return
        try:
            if self.history_file.stat().st_size < self.history_max_bytes:
                return
        except OSError:
            return

        oldest = self.history_dir / f"chat_history.{self.history_max_files}.jsonl"
        if oldest.exists():
            try:
                oldest.unlink()
            except OSError:
                pass

        for idx in range(self.history_max_files - 1, 0, -1):
            src = self.history_dir / f"chat_history.{idx}.jsonl"
            dst = self.history_dir / f"chat_history.{idx + 1}.jsonl"
            if src.exists():
                try:
                    src.replace(dst)
                except OSError:
                    pass

        first_archive = self.history_dir / "chat_history.1.jsonl"
        try:
            self.history_file.replace(first_archive)
        except OSError:
            pass

    def _append_history(self, entry: dict) -> None:
        """Append one JSON line to chat_history.jsonl safely under _history_lock."""
        line = json.dumps(entry, ensure_ascii=False) + "\n"
        with self._history_lock:
            if not self.is_running:
                return
            self.history_dir.mkdir(parents=True, exist_ok=True)
            self._rotate_history_if_needed()
            with self.history_file.open("a", encoding="utf-8") as f:
                f.write(line)

    def get_recent_history(self, limit: int | None = None) -> list[dict]:
        """Read up to the last `limit` history entries from disk."""
        cap = limit if limit is not None else self.history_replay_limit
        with self._history_lock:
            if not self.history_file.exists():
                return []
            recent: deque[dict] = deque(maxlen=cap if cap > 0 else None)
            try:
                with self.history_file.open("r", encoding="utf-8") as f:
                    for raw_line in f:
                        raw_line = raw_line.strip()
                        if not raw_line:
                            continue
                        try:
                            obj = json.loads(raw_line)
                            if isinstance(obj, dict):
                                recent.append(obj)
                        except json.JSONDecodeError:
                            continue
            except OSError:
                return []
        return list(recent)

    def clear_history(self) -> None:
        """Delete the active and rotated chat history log files safely."""
        with self._history_lock:
            if self.history_file.exists():
                try:
                    self.history_file.unlink()
                except OSError:
                    pass
            for idx in range(1, self.history_max_files + 1):
                archive = self.history_dir / f"chat_history.{idx}.jsonl"
                if archive.exists():
                    try:
                        archive.unlink()
                    except OSError:
                        pass
        self._log("Chat history cleared by administrator.")

    def _build_bounded_history_packet(self) -> dict | None:
        """Build a MSG_HISTORY packet trimmed to fit within MAX_PAYLOAD_SIZE."""
        items = self.get_recent_history(self.history_replay_limit)
        if not items:
            return None
        while items:
            pkt = make_history(items)
            encoded = json.dumps(pkt, ensure_ascii=False).encode("utf-8")
            if len(encoded) <= MAX_PAYLOAD_SIZE:
                return pkt
            items.pop(0)
        return None

    def _log(self, message: str) -> None:
        formatted = f"[{current_timestamp()}] {message}"
        if self._on_log:
            self._on_log(formatted)

    def _notify_clients_changed(self) -> None:
        if self._on_clients_changed:
            self._on_clients_changed(self.get_online_users())

    def start(self) -> None:
        """Bind the TCP socket and start accepting client connections."""
        if self.is_running:
            return

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        try:
            sock.bind((self.host, self.port))
            sock.listen(self.max_clients)
            sock.settimeout(ACCEPT_TIMEOUT_SECONDS)
        except OSError as exc:
            sock.close()
            raise OSError(f"Failed to start server on {self.host}:{self.port} ({exc})") from exc

        self._server_socket = sock
        self.port = self.bound_port
        self._running.set()

        self._accept_thread = threading.Thread(
            target=self._accept_loop,
            name="ServerAcceptThread",
            daemon=True,
        )
        self._accept_thread.start()

        self._start_discovery_listener()

        lan_ip = get_lan_ip()
        self._log(
            f"Server started on {self.host}:{self.port} "
            f"(LAN IP: {lan_ip}:{self.port}, Localhost: 127.0.0.1:{self.port})"
        )
        if self._on_status_changed:
            self._on_status_changed(True)

    def _start_discovery_listener(self) -> None:
        """
        Start a UDP broadcast listener for automatic LAN server discovery.

        Why UDP broadcast instead of TCP here:
        - Before joining, a client does not know the server's IP address yet and
          has no established connection, so a TCP handshake is not possible.
        - A single connectionless UDP broadcast reaches every host on the subnet
          and occasional packet loss is acceptable because the user can retry or
          type the IP manually.
        - Once the server IP and port are discovered, all chat messages, voice
          clips, and file chunks switch to TCP for reliable, ordered delivery.
        """
        if self.discovery_port is None:
            return

        udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            udp_sock.bind(("", self.discovery_port))
            udp_sock.settimeout(ACCEPT_TIMEOUT_SECONDS)
        except OSError as exc:
            udp_sock.close()
            self._log(
                f"Warning: UDP discovery port {self.discovery_port} is busy ({exc}). "
                "Clients can still connect manually by IP."
            )
            return

        self._discovery_socket = udp_sock
        self._discovery_thread = threading.Thread(
            target=self._discovery_loop,
            name="ServerDiscoveryThread",
            daemon=True,
        )
        self._discovery_thread.start()
        self._log(f"UDP discovery listener active on port {self.bound_discovery_port}.")

    def _discovery_loop(self) -> None:
        """Reply to UDP discovery probes with server metadata (no IP in payload)."""
        server_name = socket.gethostname() or "LAN Chat Server"
        while self.is_running and self._discovery_socket is not None:
            try:
                data, sender_addr = self._discovery_socket.recvfrom(1024)
            except socket.timeout:
                continue
            except OSError:
                break

            if data.strip() == DISCOVERY_PROBE:
                reply = json.dumps(
                    {
                        "server_name": server_name,
                        "room_name": self.room_name,
                        "port": self.bound_port,
                        "user_count": self.get_client_count(),
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
                try:
                    self._discovery_socket.sendto(reply, sender_addr)
                except OSError:
                    pass

    def stop(self) -> None:
        """Notify all clients, close connections, and stop the server cleanly."""
        if not self.is_running and self._server_socket is None:
            return

        self._running.clear()

        # Notify connected clients before closing sockets
        shutdown_notice = make_system_notice(
            "Server has been stopped by the administrator.",
            event="shutdown",
        )
        disconnect_pkt = make_disconnect("Server stopped.")
        with self._clients_lock:
            sessions = list(self._clients.values())
            self._clients.clear()

        for session in sessions:
            self._safe_send(session, shutdown_notice)
            self._safe_send(session, disconnect_pkt)
            try:
                session.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                session.sock.close()
            except OSError:
                pass

        if self._server_socket is not None:
            try:
                self._server_socket.close()
            except OSError:
                pass
            self._server_socket = None

        if self._accept_thread and self._accept_thread.is_alive():
            self._accept_thread.join(timeout=2.0)
        self._accept_thread = None

        if self._discovery_socket is not None:
            try:
                self._discovery_socket.close()
            except OSError:
                pass
            self._discovery_socket = None

        if self._discovery_thread and self._discovery_thread.is_alive():
            self._discovery_thread.join(timeout=1.5)
        self._discovery_thread = None

        with self._clients_lock:
            threads = list(self._client_threads)
        for t in threads:
            if t.is_alive() and t is not threading.current_thread():
                t.join(timeout=1.0)

        self._notify_clients_changed()
        self._log("Server stopped cleanly.")
        if self._on_status_changed:
            self._on_status_changed(False)

    def _accept_loop(self) -> None:
        """Continuously accept incoming client TCP connections."""
        while self.is_running and self._server_socket is not None:
            try:
                client_sock, client_addr = self._server_socket.accept()
            except socket.timeout:
                continue
            except OSError:
                break

            worker = threading.Thread(
                target=self._handle_client,
                args=(client_sock, client_addr),
                name=f"ClientHandler-{client_addr[0]}:{client_addr[1]}",
                daemon=True,
            )
            with self._clients_lock:
                self._client_threads.add(worker)
            worker.start()

    def _safe_send(self, session: ClientSession, payload: dict) -> bool:
        """Send a packet to a single client safely, returning False on failure."""
        with session.send_lock:
            try:
                send_packet(session.sock, payload)
                return True
            except OSError:
                return False

    def _broadcast(self, payload: dict, exclude_key: str | None = None) -> None:
        """Broadcast a packet to all connected clients, pruning dead sockets."""
        with self._clients_lock:
            targets = [
                (key, session)
                for key, session in self._clients.items()
                if key != exclude_key
            ]

        dead_keys: list[str] = []
        for key, session in targets:
            if not self._safe_send(session, payload):
                dead_keys.append(key)

        for key in dead_keys:
            self._remove_client_by_key(key, reason="connection lost")

    def _remove_client_by_key(self, user_key: str, reason: str = "disconnected") -> None:
        """Idempotently remove a client session and notify remaining users."""
        removed: ClientSession | None = None
        with self._clients_lock:
            removed = self._clients.pop(user_key, None)
            remaining_users = sorted(
                (c.username for c in self._clients.values()),
                key=str.lower,
            )

        if removed is None:
            return

        abandoned_upload = removed.active_upload
        removed.active_upload = None

        try:
            removed.sock.close()
        except OSError:
            pass

        self._log(
            f"Client '{removed.username}' ({removed.address[0]}:{removed.address[1]}) "
            f"{reason}. Active users: {len(remaining_users)}"
        )
        self._notify_clients_changed()

        if self.is_running:
            if abandoned_upload is not None:
                self._relay_file_packet(
                    sender_key=user_key,
                    recipient_key=abandoned_upload.recipient_key,
                    payload=make_file_abort(
                        abandoned_upload.transfer_id,
                        f"{removed.username} disconnected mid-transfer.",
                    ),
                )
            leave_notice = make_system_notice(
                f"{removed.username} left the chat.",
                event="leave",
            )
            self._append_history(
                {
                    "timestamp": leave_notice["timestamp"],
                    "type": MSG_SYSTEM_NOTICE,
                    "sender": "System",
                    "text": leave_notice["text"],
                }
            )
            self._broadcast(leave_notice)
            self._broadcast(make_user_list(remaining_users))

    def _handle_client(self, client_sock: socket.socket, client_addr: tuple[str, int]) -> None:
        """Handle registration handshake and incoming messages for one client."""
        user_key: str | None = None
        disconnect_reason = "disconnected"

        try:
            client_sock.settimeout(HANDSHAKE_TIMEOUT_SECONDS)
            try:
                handshake = recv_packet(client_sock)
            except (EOFError, ProtocolError, socket.timeout, OSError):
                self._log(f"Connection from {client_addr[0]}:{client_addr[1]} failed handshake.")
                return

            if handshake.get("type") != MSG_JOIN_REQUEST:
                try:
                    send_packet(
                        client_sock,
                        make_join_response(False, "Expected join request packet."),
                    )
                except OSError:
                    pass
                return

            is_valid, result = validate_username(handshake.get("username", ""))
            if not is_valid:
                try:
                    send_packet(client_sock, make_join_response(False, result))
                except OSError:
                    pass
                self._log(
                    f"Rejected connection from {client_addr[0]}:{client_addr[1]}: {result}"
                )
                return

            username = result
            candidate_key = username.lower()

            with self._clients_lock:
                if len(self._clients) >= self.max_clients:
                    try:
                        send_packet(
                            client_sock,
                            make_join_response(False, "Server is full. Try again later."),
                        )
                    except OSError:
                        pass
                    self._log(f"Rejected '{username}': server capacity reached.")
                    return

                if candidate_key in self._clients:
                    try:
                        send_packet(
                            client_sock,
                            make_join_response(
                                False,
                                f"Username '{username}' is already in use. Choose another.",
                            ),
                        )
                    except OSError:
                        pass
                    self._log(
                        f"Rejected duplicate username '{username}' from "
                        f"{client_addr[0]}:{client_addr[1]}."
                    )
                    return

                session = ClientSession(
                    username=username,
                    sock=client_sock,
                    address=client_addr,
                    send_lock=threading.Lock(),
                )
                self._clients[candidate_key] = session
                user_key = candidate_key
                online_users = sorted(
                    (c.username for c in self._clients.values()),
                    key=str.lower,
                )

            # Clear handshake timeout for long-lived chat session
            client_sock.settimeout(None)
            try:
                client_sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            except OSError:
                pass

            if not self._safe_send(
                session,
                make_join_response(
                    True,
                    reason="Connected successfully.",
                    users=online_users,
                    room_name=self.room_name,
                ),
            ):
                return

            # Replay recent group history once to the newly joined client
            history_pkt = self._build_bounded_history_packet()
            if history_pkt is not None:
                self._safe_send(session, history_pkt)

            self._log(
                f"Client '{username}' connected from {client_addr[0]}:{client_addr[1]}. "
                f"Active users: {len(online_users)}"
            )
            self._notify_clients_changed()

            # Notify existing users about the newcomer and sync everyone's user list
            join_notice = make_system_notice(f"{username} joined the chat.", event="join")
            self._append_history(
                {
                    "timestamp": join_notice["timestamp"],
                    "type": MSG_SYSTEM_NOTICE,
                    "sender": "System",
                    "text": join_notice["text"],
                }
            )
            self._broadcast(
                join_notice,
                exclude_key=user_key,
            )
            self._broadcast(make_user_list(online_users))

            # Receive loop for messages from this client
            while self.is_running:
                try:
                    packet = recv_packet(client_sock)
                except RecoverableProtocolError as exc:
                    self._safe_send(session, make_error(str(exc)))
                    continue

                msg_type = packet.get("type")

                if msg_type == MSG_CHAT_MESSAGE:
                    valid_msg, clean_text = validate_message_text(packet.get("text", ""))
                    if not valid_msg:
                        self._safe_send(session, make_error(clean_text))
                        continue

                    ts = current_timestamp()
                    broadcast_pkt = make_chat_message(
                        sender=username,
                        text=clean_text,
                        timestamp=ts,
                    )
                    self._append_history(
                        {
                            "timestamp": ts,
                            "type": MSG_CHAT_MESSAGE,
                            "sender": username,
                            "text": clean_text,
                        }
                    )
                    self._broadcast(broadcast_pkt)

                elif msg_type == MSG_PRIVATE_MESSAGE:
                    self._handle_private_message(session, user_key, packet)

                elif msg_type == MSG_TYPING:
                    self._handle_typing(session, user_key, packet)

                elif msg_type == MSG_VOICE_MESSAGE:
                    self._handle_voice_message(session, user_key, packet)

                elif msg_type == MSG_FILE_OFFER:
                    self._handle_file_offer(session, user_key, packet)

                elif msg_type == MSG_FILE_CHUNK:
                    self._handle_file_chunk(session, user_key, packet)

                elif msg_type == MSG_FILE_END:
                    self._handle_file_end(session, user_key, packet)

                elif msg_type == MSG_FILE_ABORT:
                    self._handle_file_abort(session, user_key, packet)

                elif msg_type == MSG_DISCONNECT:
                    disconnect_reason = "disconnected gracefully"
                    break

                else:
                    self._safe_send(
                        session,
                        make_error("Unsupported message type received."),
                    )

        except EOFError:
            disconnect_reason = "disconnected"
        except ProtocolError as exc:
            disconnect_reason = f"protocol error ({exc})"
        except OSError:
            disconnect_reason = "connection reset unexpectedly"
        finally:
            if user_key is not None:
                self._remove_client_by_key(user_key, reason=disconnect_reason)
            else:
                try:
                    client_sock.close()
                except OSError:
                    pass
            with self._clients_lock:
                self._client_threads.discard(threading.current_thread())

    def _handle_private_message(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        """Validate and route a private message to recipient + sender echo."""
        raw_recipient = packet.get("recipient", "")
        if not isinstance(raw_recipient, str) or not raw_recipient.strip():
            self._safe_send(sender_session, make_error("Private message requires a recipient."))
            return

        clean_recipient = raw_recipient.strip()
        if clean_recipient.lower() == sender_key:
            self._safe_send(sender_session, make_error("Cannot send a private message to yourself."))
            return

        valid_msg, clean_text = validate_message_text(packet.get("text", ""))
        if not valid_msg:
            self._safe_send(sender_session, make_error(clean_text))
            return

        recipient_session = self._get_session_by_username(clean_recipient)
        if recipient_session is None:
            self._safe_send(
                sender_session,
                make_error(f"User '{clean_recipient}' is offline or not found."),
            )
            return

        dm_pkt = make_private_message(
            sender=sender_session.username,
            recipient=recipient_session.username,
            text=clean_text,
            timestamp=current_timestamp(),
        )
        if not self._safe_send(recipient_session, dm_pkt):
            self._remove_client_by_key(recipient_session.username.lower(), reason="connection lost")
            self._safe_send(
                sender_session,
                make_error(f"User '{recipient_session.username}' is no longer connected."),
            )
            return

        self._safe_send(sender_session, dm_pkt)
        self._log(f"{sender_session.username} -> {recipient_session.username} (private)")

    def _handle_typing(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        """Relay typing indicator without storing or logging."""
        raw_recipient = packet.get("recipient")
        if isinstance(raw_recipient, str) and raw_recipient.strip():
            recipient_session = self._get_session_by_username(raw_recipient.strip())
            if recipient_session is not None and recipient_session.username.lower() != sender_key:
                self._safe_send(
                    recipient_session,
                    make_typing(
                        sender=sender_session.username,
                        recipient=recipient_session.username,
                    ),
                )
            return

        self._broadcast(
            make_typing(sender=sender_session.username),
            exclude_key=sender_key,
        )

    def _handle_voice_message(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        """Validate, rate-limit, and route a voice message without logging audio data."""
        now = time.monotonic()
        if now - sender_session.last_voice_sent_at < 1.0:
            self._safe_send(
                sender_session,
                make_error("Rate limit: please wait at least 1 second between voice messages."),
            )
            return

        ok, err, parsed = validate_voice_payload(
            packet.get("audio"),
            packet.get("duration"),
            packet.get("sample_rate"),
        )
        if not ok or parsed is None:
            self._safe_send(sender_session, make_error(err))
            return

        wav_bytes, clean_duration, clean_rate = parsed
        audio_b64 = packet["audio"]
        kb_size = max(1, round(len(wav_bytes) / 1024))

        raw_recipient = packet.get("recipient")
        if isinstance(raw_recipient, str) and raw_recipient.strip():
            clean_recipient = raw_recipient.strip()
            if clean_recipient.lower() == sender_key:
                self._safe_send(
                    sender_session,
                    make_error("Cannot send a private voice message to yourself."),
                )
                return

            recipient_session = self._get_session_by_username(clean_recipient)
            if recipient_session is None:
                self._safe_send(
                    sender_session,
                    make_error(f"User '{clean_recipient}' is offline or not found."),
                )
                return

            sender_session.last_voice_sent_at = now
            voice_pkt = make_voice_message(
                sender=sender_session.username,
                audio=audio_b64,
                duration=clean_duration,
                sample_rate=clean_rate,
                timestamp=current_timestamp(),
                recipient=recipient_session.username,
            )
            if not self._safe_send(recipient_session, voice_pkt):
                self._remove_client_by_key(recipient_session.username.lower(), reason="connection lost")
                self._safe_send(
                    sender_session,
                    make_error(f"User '{recipient_session.username}' is no longer connected."),
                )
                return
            self._safe_send(sender_session, voice_pkt)
            self._log(
                f"{sender_session.username} -> {recipient_session.username} "
                f"sent a voice message ({clean_duration:.1f}s, {kb_size} KB) (private)"
            )
            return

        sender_session.last_voice_sent_at = now
        ts = current_timestamp()
        voice_pkt = make_voice_message(
            sender=sender_session.username,
            audio=audio_b64,
            duration=clean_duration,
            sample_rate=clean_rate,
            timestamp=ts,
        )
        self._append_history(
            {
                "timestamp": ts,
                "type": MSG_VOICE_MESSAGE,
                "sender": sender_session.username,
                "size": len(wav_bytes),
                "text": f"[Voice message: {clean_duration:.1f}s, {kb_size} KB]",
            }
        )
        self._broadcast(voice_pkt)
        self._log(
            f"{sender_session.username} sent a voice message ({clean_duration:.1f}s, {kb_size} KB)"
        )

    def _relay_file_packet(
        self,
        sender_key: str,
        recipient_key: str | None,
        payload: dict,
    ) -> bool:
        """Relay a file transfer packet to either a private recipient or all other users."""
        if recipient_key is not None:
            target = self._get_session_by_username(recipient_key)
            if target is None:
                return False
            if not self._safe_send(target, payload):
                self._remove_client_by_key(recipient_key, reason="connection lost")
                return False
            return True

        self._broadcast(payload, exclude_key=sender_key)
        return True

    def _abort_active_upload(
        self,
        sender_session: ClientSession,
        sender_key: str,
        reason: str,
    ) -> None:
        active = sender_session.active_upload
        sender_session.active_upload = None
        if active is not None:
            self._relay_file_packet(
                sender_key=sender_key,
                recipient_key=active.recipient_key,
                payload=make_file_abort(active.transfer_id, reason),
            )
        self._safe_send(sender_session, make_error(reason))

    def _handle_file_offer(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        """Validate a new file offer and relay it without writing to disk."""
        if sender_session.active_upload is not None:
            self._safe_send(
                sender_session,
                make_error("You already have an active file transfer in progress."),
            )
            return

        transfer_id = packet.get("transfer_id")
        if not isinstance(transfer_id, str) or not transfer_id.strip() or len(transfer_id) > 64:
            self._safe_send(sender_session, make_error("Invalid file transfer ID."))
            return
        transfer_id = transfer_id.strip()

        ok_name, clean_name = sanitize_filename(packet.get("filename"))
        if not ok_name:
            self._safe_send(sender_session, make_error(clean_name))
            return

        size = packet.get("size")
        if not isinstance(size, int) or isinstance(size, bool) or size < 0 or size > MAX_FILE_SIZE:
            self._safe_send(
                sender_session,
                make_error(f"File size must be between 0 and {format_file_size(MAX_FILE_SIZE)}."),
            )
            return

        sha256 = packet.get("sha256")
        if not validate_sha256(sha256):
            self._safe_send(sender_session, make_error("Invalid file SHA-256 checksum."))
            return

        recipient_key: str | None = None
        recipient_username: str | None = None
        raw_recipient = packet.get("recipient")
        if isinstance(raw_recipient, str) and raw_recipient.strip():
            clean_recipient = raw_recipient.strip()
            if clean_recipient.lower() == sender_key:
                self._safe_send(
                    sender_session,
                    make_error("Cannot send a private file to yourself."),
                )
                return
            recipient_session = self._get_session_by_username(clean_recipient)
            if recipient_session is None:
                self._safe_send(
                    sender_session,
                    make_error(f"User '{clean_recipient}' is offline or not found."),
                )
                return
            recipient_key = recipient_session.username.lower()
            recipient_username = recipient_session.username

        sender_session.active_upload = ActiveFileTransfer(
            transfer_id=transfer_id,
            filename=clean_name,
            declared_size=size,
            recipient_key=recipient_key,
            recipient_username=recipient_username,
        )

        offer_pkt = make_file_offer(
            transfer_id=transfer_id,
            sender=sender_session.username,
            filename=clean_name,
            size=size,
            sha256=sha256,
            recipient=recipient_username,
            timestamp=current_timestamp(),
        )
        if not self._relay_file_packet(sender_key, recipient_key, offer_pkt):
            sender_session.active_upload = None
            self._safe_send(
                sender_session,
                make_error(f"User '{recipient_username}' is no longer connected."),
            )

    def _handle_file_chunk(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        """Validate chunk size/order against declared size and relay to destination."""
        active = sender_session.active_upload
        transfer_id = packet.get("transfer_id")
        if active is None or transfer_id != active.transfer_id:
            self._safe_send(sender_session, make_error("No matching active file transfer."))
            return

        index = packet.get("index")
        if not isinstance(index, int) or isinstance(index, bool) or index != active.expected_index:
            self._abort_active_upload(sender_session, sender_key, "Invalid file chunk sequence.")
            return

        data_b64 = packet.get("data")
        if not isinstance(data_b64, str):
            self._abort_active_upload(sender_session, sender_key, "Invalid file chunk payload.")
            return

        try:
            raw_chunk = base64.b64decode(data_b64.encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError):
            self._abort_active_upload(sender_session, sender_key, "Invalid base64 file chunk.")
            return

        if len(raw_chunk) > FILE_CHUNK_SIZE:
            self._abort_active_upload(
                sender_session, sender_key, "File chunk exceeds 32 KB chunk limit."
            )
            return

        if active.bytes_received + len(raw_chunk) > active.declared_size:
            self._abort_active_upload(
                sender_session,
                sender_key,
                "File upload aborted: sender exceeded declared file size.",
            )
            return

        active.bytes_received += len(raw_chunk)
        active.expected_index += 1

        chunk_pkt = make_file_chunk(active.transfer_id, index, data_b64)
        if not self._relay_file_packet(sender_key, active.recipient_key, chunk_pkt):
            sender_session.active_upload = None
            self._safe_send(sender_session, make_error("File recipient disconnected."))

    def _handle_file_end(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        """Finalize an upload after verifying total bytes match declared size."""
        active = sender_session.active_upload
        transfer_id = packet.get("transfer_id")
        if active is None or transfer_id != active.transfer_id:
            self._safe_send(sender_session, make_error("No matching active file transfer."))
            return

        if active.bytes_received != active.declared_size:
            self._abort_active_upload(
                sender_session,
                sender_key,
                "File upload incomplete: byte count mismatch.",
            )
            return

        sender_session.active_upload = None
        self._relay_file_packet(sender_key, active.recipient_key, make_file_end(active.transfer_id))

        human_size = format_file_size(active.declared_size)
        if active.recipient_username:
            self._log(
                f"{sender_session.username} -> {active.recipient_username} "
                f"sent file '{active.filename}' ({human_size}) (private)"
            )
        else:
            self._append_history(
                {
                    "timestamp": current_timestamp(),
                    "type": MSG_FILE_OFFER,
                    "sender": sender_session.username,
                    "size": active.declared_size,
                    "text": f"[Shared file: {active.filename} ({human_size})]",
                }
            )
            self._log(
                f"{sender_session.username} sent file '{active.filename}' ({human_size})"
            )

    def _handle_file_abort(
        self,
        sender_session: ClientSession,
        sender_key: str,
        packet: dict,
    ) -> None:
        active = sender_session.active_upload
        transfer_id = packet.get("transfer_id")
        if active is None or transfer_id != active.transfer_id:
            return
        reason = str(packet.get("reason") or "Transfer cancelled by sender.")
        sender_session.active_upload = None
        self._relay_file_packet(
            sender_key, active.recipient_key, make_file_abort(active.transfer_id, reason)
        )


class ServerDashboardGUI:
    """
    Tkinter Server Management Dashboard fulfilling FR-06:
    start/stop server, view IP & port, connected client count, online users,
    and live connection logs.
    """

    BG_PAGE = "#F4F7FB"
    BG_CARD = "#FFFFFF"
    PRIMARY = "#2563EB"
    PRIMARY_HOVER = "#1D4ED8"
    DANGER = "#EF4444"
    DANGER_HOVER = "#DC2626"
    SUCCESS = "#10B981"
    TEXT_DARK = "#1E293B"
    TEXT_MUTED = "#64748B"
    BORDER = "#DCE5F2"
    SOFT_BLUE = "#EFF6FF"

    def __init__(self, initial_host: str = DEFAULT_HOST, initial_port: int = DEFAULT_PORT) -> None:
        import tkinter as tk
        from tkinter import messagebox, scrolledtext

        self.tk = tk
        self.messagebox = messagebox

        self.root = tk.Tk()
        self.root.title("LAN Chat Server — Management Console")
        self.root.geometry("820x580")
        self.root.minsize(720, 500)
        self.root.configure(bg=self.BG_PAGE)

        # Load optional window icon if present
        icon_path = _PROJECT_ROOT / "assets" / "icons" / "app_icon.png"
        if icon_path.exists():
            try:
                self._icon_img = tk.PhotoImage(file=str(icon_path))
                self.root.iconphoto(True, self._icon_img)
            except tk.TclError:
                pass

        self._ui_queue: queue.Queue[tuple[str, object]] = queue.Queue()
        self._server = ChatServer(
            host=initial_host,
            port=initial_port,
            on_log=lambda line: self._ui_queue.put(("log", line)),
            on_clients_changed=lambda users: self._ui_queue.put(("clients", users)),
            on_status_changed=lambda running: self._ui_queue.put(("status", running)),
        )

        self.host_var = tk.StringVar(value=initial_host)
        self.port_var = tk.StringVar(value=str(initial_port))
        self.lan_ip_var = tk.StringVar(value=get_lan_ip())
        self.status_var = tk.StringVar(value="Stopped")
        self.count_var = tk.StringVar(value="0 Connected")

        self._build_ui(scrolledtext)
        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self._poll_ui_queue()

    def _build_ui(self, scrolledtext_mod) -> None:
        tk = self.tk

        # Header bar
        header = tk.Frame(self.root, bg=self.PRIMARY, height=64)
        header.pack(fill=tk.X)
        header.pack_propagate(False)

        tk.Label(
            header,
            text="LAN Chat Server",
            bg=self.PRIMARY,
            fg="#FFFFFF",
            font=("Segoe UI", 16, "bold"),
        ).pack(side=tk.LEFT, padx=20)

        self.status_badge = tk.Label(
            header,
            textvariable=self.status_var,
            bg="#DBEAFE",
            fg="#1E3A8A",
            font=("Segoe UI", 10, "bold"),
            padx=12,
            pady=4,
        )
        self.status_badge.pack(side=tk.RIGHT, padx=20)

        # Main container
        body = tk.Frame(self.root, bg=self.BG_PAGE, padx=18, pady=16)
        body.pack(fill=tk.BOTH, expand=True)

        # Controls + Network Info card
        top_card = tk.Frame(
            body,
            bg=self.BG_CARD,
            highlightbackground=self.BORDER,
            highlightthickness=1,
            padx=16,
            pady=14,
        )
        top_card.pack(fill=tk.X, pady=(0, 14))

        controls_row = tk.Frame(top_card, bg=self.BG_CARD)
        controls_row.pack(fill=tk.X)

        tk.Label(
            controls_row, text="Bind IP:", bg=self.BG_CARD, fg=self.TEXT_DARK,
            font=("Segoe UI", 10, "bold"),
        ).pack(side=tk.LEFT)
        self.host_entry = tk.Entry(
            controls_row, textvariable=self.host_var, width=15,
            font=("Segoe UI", 10), relief=tk.SOLID, bd=1,
        )
        self.host_entry.pack(side=tk.LEFT, padx=(6, 16), ipady=3)

        tk.Label(
            controls_row, text="Port:", bg=self.BG_CARD, fg=self.TEXT_DARK,
            font=("Segoe UI", 10, "bold"),
        ).pack(side=tk.LEFT)
        self.port_entry = tk.Entry(
            controls_row, textvariable=self.port_var, width=8,
            font=("Segoe UI", 10), relief=tk.SOLID, bd=1,
        )
        self.port_entry.pack(side=tk.LEFT, padx=(6, 16), ipady=3)

        self.start_btn = tk.Button(
            controls_row,
            text="Start Server",
            command=self._start_server,
            bg=self.PRIMARY,
            fg="#FFFFFF",
            activebackground=self.PRIMARY_HOVER,
            activeforeground="#FFFFFF",
            relief=tk.FLAT,
            font=("Segoe UI", 10, "bold"),
            padx=16,
            pady=5,
            cursor="hand2",
        )
        self.start_btn.pack(side=tk.LEFT, padx=(0, 8))

        self.stop_btn = tk.Button(
            controls_row,
            text="Stop Server",
            command=self._stop_server,
            bg=self.DANGER,
            fg="#FFFFFF",
            activebackground=self.DANGER_HOVER,
            activeforeground="#FFFFFF",
            relief=tk.FLAT,
            font=("Segoe UI", 10, "bold"),
            padx=16,
            pady=5,
            cursor="hand2",
            state=tk.DISABLED,
        )
        self.stop_btn.pack(side=tk.LEFT)

        info_row = tk.Frame(top_card, bg=self.SOFT_BLUE, padx=12, pady=8)
        info_row.pack(fill=tk.X, pady=(12, 0))

        self.network_info_label = tk.Label(
            info_row,
            text="",
            bg=self.SOFT_BLUE,
            fg=self.TEXT_DARK,
            font=("Segoe UI", 9),
            anchor=tk.W,
        )
        self.network_info_label.pack(side=tk.LEFT, fill=tk.X, expand=True)

        tk.Label(
            info_row,
            textvariable=self.count_var,
            bg=self.SOFT_BLUE,
            fg=self.PRIMARY,
            font=("Segoe UI", 10, "bold"),
        ).pack(side=tk.RIGHT)

        self._refresh_network_banner()

        # Lower split: left online users, right logs
        split = tk.Frame(body, bg=self.BG_PAGE)
        split.pack(fill=tk.BOTH, expand=True)

        left_panel = tk.Frame(
            split,
            bg=self.BG_CARD,
            width=220,
            highlightbackground=self.BORDER,
            highlightthickness=1,
            padx=12,
            pady=12,
        )
        left_panel.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 14))
        left_panel.pack_propagate(False)

        tk.Label(
            left_panel,
            text="Connected Clients",
            bg=self.BG_CARD,
            fg=self.TEXT_DARK,
            font=("Segoe UI", 11, "bold"),
        ).pack(anchor=tk.W, pady=(0, 8))

        self.users_listbox = tk.Listbox(
            left_panel,
            bg=self.BG_PAGE,
            fg=self.TEXT_DARK,
            relief=tk.FLAT,
            font=("Segoe UI", 10),
            activestyle="none",
            selectbackground="#DBEAFE",
            selectforeground=self.TEXT_DARK,
        )
        self.users_listbox.pack(fill=tk.BOTH, expand=True)

        right_panel = tk.Frame(
            split,
            bg=self.BG_CARD,
            highlightbackground=self.BORDER,
            highlightthickness=1,
            padx=12,
            pady=12,
        )
        right_panel.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        logs_hdr = tk.Frame(right_panel, bg=self.BG_CARD)
        logs_hdr.pack(fill=tk.X, pady=(0, 8))

        tk.Label(
            logs_hdr,
            text="Connection & Activity Logs",
            bg=self.BG_CARD,
            fg=self.TEXT_DARK,
            font=("Segoe UI", 11, "bold"),
        ).pack(side=tk.LEFT)

        tk.Button(
            logs_hdr,
            text="Clear History",
            command=self._clear_history_dialog,
            bg="#FEE2E2",
            fg="#B91C1C",
            activebackground="#FECACA",
            activeforeground="#B91C1C",
            relief=tk.FLAT,
            font=("Segoe UI", 8, "bold"),
            padx=10,
            pady=3,
            cursor="hand2",
        ).pack(side=tk.RIGHT)

        tk.Button(
            logs_hdr,
            text="View History",
            command=lambda: self._open_history_viewer(scrolledtext_mod),
            bg=self.SOFT_BLUE,
            fg=self.PRIMARY,
            activebackground="#DBEAFE",
            activeforeground=self.PRIMARY,
            relief=tk.FLAT,
            font=("Segoe UI", 8, "bold"),
            padx=10,
            pady=3,
            cursor="hand2",
        ).pack(side=tk.RIGHT, padx=(0, 8))

        self.log_text = scrolledtext_mod.ScrolledText(
            right_panel,
            state=tk.DISABLED,
            wrap=tk.WORD,
            bg="#F8FAFC",
            fg=self.TEXT_DARK,
            font=("Consolas", 9),
            relief=tk.FLAT,
            padx=8,
            pady=8,
        )
        self.log_text.pack(fill=tk.BOTH, expand=True)
        self._append_log(f"[{current_timestamp()}] Ready. Click 'Start Server' to begin listening.")

    def _refresh_network_banner(self) -> None:
        lan_ip = get_lan_ip()
        self.lan_ip_var.set(lan_ip)
        port_text = self.port_var.get().strip() or str(DEFAULT_PORT)
        self.network_info_label.configure(
            text=f"LAN Address for other PCs: {lan_ip}:{port_text}   |   Local Testing: 127.0.0.1:{port_text}"
        )

    def _append_log(self, line: str) -> None:
        tk = self.tk
        self.log_text.configure(state=tk.NORMAL)
        self.log_text.insert(tk.END, line + "\n")
        self.log_text.see(tk.END)
        self.log_text.configure(state=tk.DISABLED)

    def _start_server(self) -> None:
        ok, err, parsed = validate_host_port(self.host_var.get(), self.port_var.get())
        if not ok or parsed is None:
            self.messagebox.showerror("Invalid Server Configuration", err)
            return

        host, port = parsed
        self._server.host = host
        self._server.port = port
        try:
            self._server.start()
            self._refresh_network_banner()
        except OSError as exc:
            self.messagebox.showerror("Server Start Error", str(exc))

    def _stop_server(self) -> None:
        self._server.stop()

    def _open_history_viewer(self, scrolledtext_mod) -> None:
        tk = self.tk
        win = tk.Toplevel(self.root)
        win.title("Chat History Log")
        win.geometry("680x440")
        win.configure(bg=self.BG_PAGE)

        tk.Label(
            win,
            text=f"Log file: {self._server.history_file}",
            bg=self.BG_PAGE,
            fg=self.TEXT_MUTED,
            font=("Segoe UI", 8),
            anchor=tk.W,
            padx=14,
            pady=8,
        ).pack(fill=tk.X)

        text_box = scrolledtext_mod.ScrolledText(
            win,
            wrap=tk.WORD,
            bg="#FFFFFF",
            fg=self.TEXT_DARK,
            font=("Consolas", 9),
            padx=10,
            pady=10,
        )
        text_box.pack(fill=tk.BOTH, expand=True, padx=14, pady=(0, 14))

        entries = self._server.get_recent_history(limit=0)
        if not entries:
            text_box.insert(tk.END, "No group chat history recorded yet.\n")
        else:
            for item in entries:
                ts = item.get("timestamp", "")
                sender = item.get("sender", "System")
                msg_text = item.get("text", "")
                text_box.insert(tk.END, f"[{ts}] {sender}: {msg_text}\n")
        text_box.configure(state=tk.DISABLED)

    def _clear_history_dialog(self) -> None:
        if self.messagebox.askyesno(
            "Clear Chat History",
            "Delete all saved group chat history logs from disk?",
            parent=self.root,
        ):
            self._server.clear_history()

    def _poll_ui_queue(self) -> None:
        tk = self.tk
        try:
            while True:
                kind, payload = self._ui_queue.get_nowait()
                if kind == "log":
                    self._append_log(str(payload))
                elif kind == "clients":
                    users = list(payload) if isinstance(payload, list) else []
                    self.users_listbox.delete(0, tk.END)
                    for user in users:
                        self.users_listbox.insert(tk.END, f"●  {user}")
                    self.count_var.set(f"{len(users)} Connected")
                elif kind == "status":
                    running = bool(payload)
                    if running:
                        self.status_var.set(f"Running on Port {self._server.bound_port}")
                        self.status_badge.configure(bg="#DCFCE7", fg="#166534")
                        self.start_btn.configure(state=tk.DISABLED)
                        self.stop_btn.configure(state=tk.NORMAL)
                        self.host_entry.configure(state=tk.DISABLED)
                        self.port_entry.configure(state=tk.DISABLED)
                    else:
                        self.status_var.set("Stopped")
                        self.status_badge.configure(bg="#DBEAFE", fg="#1E3A8A")
                        self.start_btn.configure(state=tk.NORMAL)
                        self.stop_btn.configure(state=tk.DISABLED)
                        self.host_entry.configure(state=tk.NORMAL)
                        self.port_entry.configure(state=tk.NORMAL)
        except queue.Empty:
            pass

        self.root.after(75, self._poll_ui_queue)

    def _on_close(self) -> None:
        if self._server.is_running:
            self._server.stop()
        self.root.destroy()

    def run(self) -> None:
        self.root.mainloop()


def run_cli_server(host: str, port: int) -> None:
    """Run the chat server in headless terminal mode until Ctrl+C."""
    server = ChatServer(
        host=host,
        port=port,
        on_log=lambda line: print(line, flush=True),
    )
    server.start()
    print("Press Ctrl+C to stop the server.", flush=True)
    try:
        while server.is_running:
            threading.Event().wait(0.5)
    except KeyboardInterrupt:
        print("\nShutting down server...", flush=True)
    finally:
        server.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="LAN Chat Application Server")
    parser.add_argument("--cli", action="store_true", help="Run in headless CLI mode without GUI")
    parser.add_argument("--host", default=DEFAULT_HOST, help=f"Bind IP address (default: {DEFAULT_HOST})")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"TCP port (default: {DEFAULT_PORT})")
    args = parser.parse_args()

    ok, err, parsed = validate_host_port(args.host, args.port)
    if not ok or parsed is None:
        print(f"Configuration error: {err}", file=sys.stderr)
        sys.exit(1)

    host, port = parsed
    if args.cli:
        run_cli_server(host, port)
    else:
        gui = ServerDashboardGUI(initial_host=host, initial_port=port)
        gui.run()


if __name__ == "__main__":
    main()
