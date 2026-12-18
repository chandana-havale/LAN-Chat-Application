"""
TCP Chat Client networking module.

Encapsulates socket connection, handshake, background message reception,
thread-safe sending, and clean disconnection without any dependency on Tkinter.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import os
import queue
import socket
import sys
import threading
import time
import uuid
import wave
from pathlib import Path
from typing import Any, Callable

try:
    import numpy as np
    import sounddevice as sd

    VOICE_AVAILABLE = True
    VOICE_UNAVAILABLE_REASON = ""
except ImportError:
    np = None  # type: ignore[assignment]
    sd = None  # type: ignore[assignment]
    VOICE_AVAILABLE = False
    VOICE_UNAVAILABLE_REASON = (
        "Voice messages require 'sounddevice' and 'numpy'. "
        "Run: pip install -r requirements.txt"
    )

# Allow direct execution from project root
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from common.protocol import (  # noqa: E402
    FILE_CHUNK_SIZE,
    MAX_FILE_SIZE,
    MSG_CHAT_MESSAGE,
    MSG_DISCONNECT,
    MSG_ERROR,
    MSG_FILE_ABORT,
    MSG_FILE_CHUNK,
    MSG_FILE_END,
    MSG_FILE_OFFER,
    MSG_HISTORY,
    MSG_JOIN_RESPONSE,
    MSG_PRIVATE_MESSAGE,
    MSG_SYSTEM_NOTICE,
    MSG_TYPING,
    MSG_USER_LIST,
    MSG_VOICE_MESSAGE,
    VOICE_CHANNELS,
    VOICE_SAMPLE_RATE,
    VOICE_SAMPLE_WIDTH,
    ProtocolError,
    format_file_size,
    make_chat_message,
    make_disconnect,
    make_file_abort,
    make_file_chunk,
    make_file_end,
    make_file_offer,
    make_join_request,
    make_private_message,
    make_typing,
    make_voice_message,
    recv_packet,
    send_packet,
    sanitize_filename,
    validate_host_port,
    validate_message_text,
    validate_username,
    validate_voice_payload,
)
from server.config import DISCOVERY_PORT, DISCOVERY_PROBE  # noqa: E402


def discover_servers(
    discovery_port: int = DISCOVERY_PORT,
    timeout: float = 2.0,
    broadcast_addr: str = "255.255.255.255",
) -> list[dict[str, Any]]:
    """
    Discover active LAN Chat servers using a UDP broadcast probe.

    UDP broadcast is used instead of TCP because the client does not know any
    server's IP address before connecting; once a server replies, the client
    switches to TCP for reliable, ordered chat delivery.
    """
    found: dict[tuple[str, int], dict[str, Any]] = {}
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        udp_sock.bind(("", 0))
        try:
            udp_sock.sendto(DISCOVERY_PROBE, (broadcast_addr, discovery_port))
        except OSError:
            if broadcast_addr == "255.255.255.255":
                try:
                    udp_sock.sendto(DISCOVERY_PROBE, ("127.0.0.1", discovery_port))
                except OSError:
                    return []
            else:
                return []

        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            udp_sock.settimeout(remaining)
            try:
                data, addr = udp_sock.recvfrom(2048)
            except socket.timeout:
                break
            except OSError:
                break

            try:
                payload = json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(payload, dict) or not isinstance(payload.get("port"), int):
                continue

            server_ip = addr[0]
            tcp_port = int(payload["port"])
            found[(server_ip, tcp_port)] = {
                "ip": server_ip,
                "port": tcp_port,
                "server_name": str(payload.get("server_name") or "LAN Chat Server"),
                "room_name": str(payload.get("room_name") or "LAN Group Chat"),
                "user_count": int(payload.get("user_count", 0)),
            }
    finally:
        udp_sock.close()

    return list(found.values())


def pcm_to_wav_base64(pcm_bytes: bytes, sample_rate: int = VOICE_SAMPLE_RATE) -> tuple[str, float]:
    """Wrap raw 16-bit mono PCM audio in a WAV container and base64-encode it."""
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(VOICE_CHANNELS)
        wf.setsampwidth(VOICE_SAMPLE_WIDTH)
        wf.setframerate(sample_rate)
        wf.writeframes(pcm_bytes)
    wav_bytes = buf.getvalue()
    duration = len(pcm_bytes) / float(sample_rate * VOICE_CHANNELS * VOICE_SAMPLE_WIDTH)
    return base64.b64encode(wav_bytes).decode("ascii"), round(duration, 2)


def wav_base64_to_pcm(audio_b64: str) -> tuple[bytes, int, float]:
    """Decode a base64 WAV string into (raw_pcm_bytes, sample_rate, duration_seconds)."""
    wav_bytes = base64.b64decode(audio_b64.encode("ascii"), validate=True)
    with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
        rate = wf.getframerate()
        nframes = wf.getnframes()
        pcm = wf.readframes(nframes)
    duration = nframes / float(rate) if rate else 0.0
    return pcm, rate, duration


class ChatClient:
    """Thread-safe TCP client communicating with the LAN Chat Server."""

    def __init__(self) -> None:
        self._sock: socket.socket | None = None
        self._send_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._connected = False
        self._intentional_disconnect = False
        self._recv_thread: threading.Thread | None = None

        self.username: str = ""
        self.host: str = ""
        self.port: int = 5000
        self.room_name: str = "LAN Group Chat"
        self.online_users: list[str] = []

        self.event_queue: queue.Queue[dict[str, Any]] = queue.Queue()

        self._incoming_files_lock = threading.Lock()
        self._incoming_files: dict[str, dict[str, Any]] = {}
        self._upload_lock = threading.Lock()
        self._active_upload_id: str | None = None

    @property
    def is_connected(self) -> bool:
        with self._state_lock:
            return self._connected

    def connect(
        self,
        host: str,
        port_value: str | int,
        username: str,
        timeout: float = 5.0,
    ) -> tuple[bool, str]:
        """
        Validate inputs, open a TCP connection, and complete the join handshake.

        Returns:
            (True, "") on success, or (False, human_readable_error) on failure.
        """
        if self.is_connected:
            return False, "Already connected to a server."

        valid_user, user_result = validate_username(username)
        if not valid_user:
            return False, user_result

        valid_addr, addr_err, parsed = validate_host_port(host, port_value)
        if not valid_addr or parsed is None:
            return False, addr_err

        clean_host, clean_port = parsed
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)

        try:
            sock.connect((clean_host, clean_port))
            send_packet(sock, make_join_request(user_result))
            response = recv_packet(sock)
        except socket.timeout:
            sock.close()
            return (
                False,
                f"Connection timed out reaching {clean_host}:{clean_port}. "
                "Verify the server IP, port, and firewall settings.",
            )
        except ConnectionRefusedError:
            sock.close()
            return (
                False,
                f"Could not connect to {clean_host}:{clean_port}. "
                "Make sure the chat server is running.",
            )
        except socket.gaierror:
            sock.close()
            return False, f"Could not resolve server address '{clean_host}'."
        except (EOFError, ProtocolError, OSError) as exc:
            sock.close()
            return False, f"Connection failed: {exc}"

        if response.get("type") != MSG_JOIN_RESPONSE:
            sock.close()
            return False, "Received an unexpected response from the server."

        if not response.get("accepted", False):
            reason = str(response.get("reason") or "Connection rejected by server.")
            sock.close()
            return False, reason

        # Handshake succeeded: switch socket to blocking mode for background listener
        sock.settimeout(None)
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        except OSError:
            pass

        with self._state_lock:
            self._sock = sock
            self._connected = True
            self._intentional_disconnect = False
            self.username = user_result
            self.host = clean_host
            self.port = clean_port
            self.room_name = str(response.get("room_name") or "LAN Group Chat")
            users = response.get("users")
            self.online_users = list(users) if isinstance(users, list) else [user_result]

        # Clear any stale events and buffered incoming files from an earlier session
        while not self.event_queue.empty():
            try:
                self.event_queue.get_nowait()
            except queue.Empty:
                break
        with self._incoming_files_lock:
            self._incoming_files.clear()

        self._recv_thread = threading.Thread(
            target=self._receive_loop,
            name="ClientReceiveThread",
            daemon=True,
        )
        self._recv_thread.start()
        return True, ""

    def send_message(self, text: str) -> tuple[bool, str]:
        """Validate and send a chat message to the server."""
        if not self.is_connected or self._sock is None:
            return False, "Not connected to the server."

        valid, result = validate_message_text(text)
        if not valid:
            return False, result

        packet = make_chat_message(sender=self.username, text=result)
        return self._send_socket_packet(packet, "Failed to send message")

    def send_private_message(self, recipient: str, text: str) -> tuple[bool, str]:
        """Validate and send a direct private message to another connected user."""
        if not self.is_connected or self._sock is None:
            return False, "Not connected to the server."

        clean_recipient = recipient.strip() if isinstance(recipient, str) else ""
        if not clean_recipient:
            return False, "Please select a recipient."
        if clean_recipient.lower() == self.username.lower():
            return False, "Cannot send a private message to yourself."

        valid, result = validate_message_text(text)
        if not valid:
            return False, result

        packet = make_private_message(
            sender=self.username,
            recipient=clean_recipient,
            text=result,
        )
        return self._send_socket_packet(packet, "Failed to send private message")

    def send_typing(self, recipient: str | None = None) -> None:
        """Send a typing notification without blocking on errors."""
        if not self.is_connected or self._sock is None:
            return
        clean_recipient = recipient.strip() if isinstance(recipient, str) and recipient.strip() else None
        packet = make_typing(sender=self.username, recipient=clean_recipient)
        with self._send_lock:
            sock = self._sock
            if sock is None or not self.is_connected:
                return
            try:
                send_packet(sock, packet)
            except OSError:
                pass

    def send_voice_message(
        self,
        audio_b64: str,
        duration: float,
        sample_rate: int = VOICE_SAMPLE_RATE,
        recipient: str | None = None,
    ) -> tuple[bool, str]:
        """Validate and send a base64 WAV voice message."""
        if not self.is_connected or self._sock is None:
            return False, "Not connected to the server."

        clean_recipient = recipient.strip() if isinstance(recipient, str) and recipient.strip() else None
        if clean_recipient and clean_recipient.lower() == self.username.lower():
            return False, "Cannot send a private voice message to yourself."

        ok, err, parsed = validate_voice_payload(audio_b64, duration, sample_rate)
        if not ok or parsed is None:
            return False, err

        _, clean_duration, clean_rate = parsed
        packet = make_voice_message(
            sender=self.username,
            audio=audio_b64,
            duration=clean_duration,
            sample_rate=clean_rate,
            recipient=clean_recipient,
        )
        try:
            return self._send_socket_packet(packet, "Failed to send voice message")
        except ProtocolError as exc:
            return False, str(exc)

    def send_file(
        self,
        filepath: str | Path,
        recipient: str | None = None,
        on_progress: Callable[[str, int, int], None] | None = None,
        transfer_id: str | None = None,
    ) -> tuple[bool, str, str]:
        """
        Validate and stream a file in 32 KB chunks over the TCP connection.
        Safe to run in a background thread while text messages continue flowing.
        """
        tid = transfer_id or uuid.uuid4().hex
        if not self.is_connected or self._sock is None:
            return False, "Not connected to the server.", tid

        clean_recipient = recipient.strip() if isinstance(recipient, str) and recipient.strip() else None
        if clean_recipient and clean_recipient.lower() == self.username.lower():
            return False, "Cannot send a private file to yourself.", tid

        path = Path(filepath)
        if not path.is_file():
            return False, "Selected file does not exist.", tid

        ok_name, clean_name = sanitize_filename(path.name)
        if not ok_name:
            return False, clean_name, tid

        size = path.stat().st_size
        if size > MAX_FILE_SIZE:
            return (
                False,
                f"File exceeds the {format_file_size(MAX_FILE_SIZE)} limit.",
                tid,
            )

        if not self._upload_lock.acquire(blocking=False):
            return False, "Another file upload is already in progress.", tid

        self._active_upload_id = tid
        try:
            sha256_hash = hashlib.sha256()
            with path.open("rb") as f:
                while True:
                    block = f.read(65536)
                    if not block:
                        break
                    sha256_hash.update(block)
            digest = sha256_hash.hexdigest()

            offer = make_file_offer(
                transfer_id=tid,
                sender=self.username,
                filename=clean_name,
                size=size,
                sha256=digest,
                recipient=clean_recipient,
            )
            ok, err = self._send_socket_packet(offer, "Failed to start file transfer")
            if not ok:
                return False, err, tid

            if on_progress:
                on_progress(tid, 0, size)

            sent_bytes = 0
            chunk_index = 0
            with path.open("rb") as f:
                while True:
                    if not self.is_connected:
                        return False, "Disconnected during file upload.", tid
                    raw = f.read(FILE_CHUNK_SIZE)
                    if not raw:
                        break
                    b64 = base64.b64encode(raw).decode("ascii")
                    ok, err = self._send_socket_packet(
                        make_file_chunk(tid, chunk_index, b64),
                        "Failed to send file chunk",
                    )
                    if not ok:
                        return False, err, tid
                    chunk_index += 1
                    sent_bytes += len(raw)
                    if on_progress:
                        on_progress(tid, sent_bytes, size)
                    # Yield briefly so interleaved text messages acquire _send_lock promptly
                    time.sleep(0.001)

            ok, err = self._send_socket_packet(
                make_file_end(tid), "Failed to finish file transfer"
            )
            if not ok:
                return False, err, tid
            return True, "", tid
        except OSError as exc:
            try:
                self._send_socket_packet(
                    make_file_abort(tid, f"Read error: {exc}"),
                    "Failed to abort transfer",
                )
            except Exception:
                pass
            return False, f"Could not read file: {exc}", tid
        finally:
            self._active_upload_id = None
            self._upload_lock.release()

    def save_received_file(self, transfer_id: str, dest_path: str | Path) -> tuple[bool, str]:
        """Write a completed buffered transfer to disk and verify its SHA-256."""
        with self._incoming_files_lock:
            entry = self._incoming_files.get(transfer_id)
            if entry is None:
                return False, "File transfer is no longer available."
            if entry.get("status") != "ready":
                return False, "File transfer is not complete yet."
            data = bytes(entry["buffer"])
            expected_sha = str(entry["sha256"])

        actual_sha = hashlib.sha256(data).hexdigest()
        if actual_sha.lower() != expected_sha.lower():
            return False, "File corrupted: SHA-256 checksum verification failed."

        try:
            with open(dest_path, "wb") as f:
                f.write(data)
        except OSError as exc:
            return False, f"Could not save file: {exc}"

        return True, "File saved and SHA-256 verified."

    def decline_received_file(self, transfer_id: str) -> None:
        """Discard a buffered incoming file from memory without touching disk."""
        with self._incoming_files_lock:
            self._incoming_files.pop(transfer_id, None)

    def _send_socket_packet(self, packet: dict[str, Any], error_prefix: str) -> tuple[bool, str]:
        """Send an already-built packet under _send_lock."""
        with self._send_lock:
            sock = self._sock
            if sock is None or not self.is_connected:
                return False, "Not connected to the server."
            try:
                send_packet(sock, packet)
                return True, ""
            except OSError as exc:
                self._handle_connection_drop(f"{error_prefix}: {exc}")
                return False, "Connection lost while sending."

    def disconnect(self, notify_server: bool = True) -> None:
        """Close the connection cleanly."""
        with self._state_lock:
            if not self._connected and self._sock is None:
                return
            self._intentional_disconnect = True
            self._connected = False
            sock = self._sock
            self._sock = None

        if sock is not None:
            if notify_server:
                with self._send_lock:
                    try:
                        send_packet(sock, make_disconnect("User disconnected."))
                    except OSError:
                        pass
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        if (
            self._recv_thread is not None
            and self._recv_thread.is_alive()
            and threading.current_thread() is not self._recv_thread
        ):
            self._recv_thread.join(timeout=1.5)
        self._recv_thread = None

    def _handle_connection_drop(self, reason: str) -> None:
        """Clean up after an unexpected disconnect and enqueue a UI event."""
        with self._state_lock:
            was_connected = self._connected
            intentional = self._intentional_disconnect
            self._connected = False
            sock = self._sock
            self._sock = None

        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

        if was_connected and not intentional:
            self.event_queue.put({"type": "disconnected", "reason": reason})

    def _receive_loop(self) -> None:
        """Listen for packets from the server and enqueue events for the UI."""
        disconnect_reason = "Disconnected from server."
        while self.is_connected:
            sock = self._sock
            if sock is None:
                break

            try:
                packet = recv_packet(sock)
            except EOFError:
                disconnect_reason = "Server closed the connection."
                break
            except ProtocolError as exc:
                disconnect_reason = f"Received invalid data from server ({exc})."
                break
            except OSError:
                disconnect_reason = "Network connection to the server was lost."
                break

            msg_type = packet.get("type")
            if msg_type == MSG_CHAT_MESSAGE:
                self.event_queue.put(
                    {
                        "type": "chat_message",
                        "sender": str(packet.get("sender", "Unknown")),
                        "text": str(packet.get("text", "")),
                        "timestamp": str(packet.get("timestamp", "")),
                    }
                )
            elif msg_type == MSG_PRIVATE_MESSAGE:
                self.event_queue.put(
                    {
                        "type": "private_message",
                        "sender": str(packet.get("sender", "Unknown")),
                        "recipient": str(packet.get("recipient", "")),
                        "text": str(packet.get("text", "")),
                        "timestamp": str(packet.get("timestamp", "")),
                    }
                )
            elif msg_type == MSG_TYPING:
                sender = str(packet.get("sender", ""))
                if sender:
                    self.event_queue.put(
                        {
                            "type": "typing",
                            "sender": sender,
                            "recipient": packet.get("recipient"),
                        }
                    )
            elif msg_type == MSG_VOICE_MESSAGE:
                self.event_queue.put(
                    {
                        "type": "voice_message",
                        "sender": str(packet.get("sender", "Unknown")),
                        "audio": str(packet.get("audio", "")),
                        "duration": float(packet.get("duration", 0.0)),
                        "sample_rate": int(packet.get("sample_rate", VOICE_SAMPLE_RATE)),
                        "timestamp": str(packet.get("timestamp", "")),
                        "recipient": str(packet.get("recipient") or ""),
                    }
                )
            elif msg_type == MSG_FILE_OFFER:
                self._on_file_offer(packet)
            elif msg_type == MSG_FILE_CHUNK:
                self._on_file_chunk(packet)
            elif msg_type == MSG_FILE_END:
                self._on_file_end(packet)
            elif msg_type == MSG_FILE_ABORT:
                self._on_file_abort(packet)
            elif msg_type == MSG_HISTORY:
                items = packet.get("messages")
                if isinstance(items, list) and items:
                    self.event_queue.put({"type": "history", "messages": items})
            elif msg_type == MSG_SYSTEM_NOTICE:
                self.event_queue.put(
                    {
                        "type": "system_notice",
                        "text": str(packet.get("text", "")),
                        "event": str(packet.get("event", "info")),
                        "timestamp": str(packet.get("timestamp", "")),
                    }
                )
            elif msg_type == MSG_USER_LIST:
                users = packet.get("users")
                if isinstance(users, list):
                    self.online_users = [str(u) for u in users]
                    self.event_queue.put(
                        {"type": "user_list", "users": list(self.online_users)}
                    )
            elif msg_type == MSG_ERROR:
                self.event_queue.put(
                    {
                        "type": "error",
                        "message": str(packet.get("message", "Server error.")),
                    }
                )
            elif msg_type == MSG_DISCONNECT:
                disconnect_reason = str(
                    packet.get("reason") or "Disconnected by the server."
                )
                break

        self._handle_connection_drop(disconnect_reason)

    def _on_file_offer(self, packet: dict[str, Any]) -> None:
        tid = str(packet.get("transfer_id", ""))
        filename = str(packet.get("filename", "file"))
        size = int(packet.get("size", 0))
        sha256 = str(packet.get("sha256", ""))
        sender = str(packet.get("sender", "Unknown"))
        recipient = str(packet.get("recipient") or "")
        timestamp = str(packet.get("timestamp", ""))
        if not tid or size < 0 or size > MAX_FILE_SIZE:
            return
        with self._incoming_files_lock:
            self._incoming_files[tid] = {
                "sender": sender,
                "recipient": recipient,
                "filename": filename,
                "size": size,
                "sha256": sha256,
                "timestamp": timestamp,
                "buffer": bytearray(),
                "status": "receiving",
            }
        self.event_queue.put(
            {
                "type": "file_offer",
                "transfer_id": tid,
                "sender": sender,
                "recipient": recipient,
                "filename": filename,
                "size": size,
                "sha256": sha256,
                "timestamp": timestamp,
            }
        )

    def _on_file_chunk(self, packet: dict[str, Any]) -> None:
        tid = str(packet.get("transfer_id", ""))
        data_b64 = packet.get("data")
        if not tid or not isinstance(data_b64, str):
            return
        try:
            raw = base64.b64decode(data_b64.encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError):
            return
        with self._incoming_files_lock:
            entry = self._incoming_files.get(tid)
            if entry is None or entry.get("status") != "receiving":
                return
            buf: bytearray = entry["buffer"]
            if len(buf) + len(raw) > int(entry["size"]):
                entry["status"] = "aborted"
                entry["buffer"] = bytearray()
                self.event_queue.put(
                    {
                        "type": "file_abort",
                        "transfer_id": tid,
                        "reason": "Transfer exceeded declared size.",
                    }
                )
                return
            buf.extend(raw)
            received = len(buf)
            total = int(entry["size"])
        self.event_queue.put(
            {
                "type": "file_progress",
                "transfer_id": tid,
                "received": received,
                "size": total,
            }
        )

    def _on_file_end(self, packet: dict[str, Any]) -> None:
        tid = str(packet.get("transfer_id", ""))
        if not tid:
            return
        with self._incoming_files_lock:
            entry = self._incoming_files.get(tid)
            if entry is None or entry.get("status") != "receiving":
                return
            if len(entry["buffer"]) != int(entry["size"]):
                entry["status"] = "aborted"
                entry["buffer"] = bytearray()
                self.event_queue.put(
                    {
                        "type": "file_abort",
                        "transfer_id": tid,
                        "reason": "Incomplete file received.",
                    }
                )
                return
            entry["status"] = "ready"
            filename = str(entry["filename"])
            size = int(entry["size"])
        self.event_queue.put(
            {
                "type": "file_complete",
                "transfer_id": tid,
                "filename": filename,
                "size": size,
            }
        )

    def _on_file_abort(self, packet: dict[str, Any]) -> None:
        tid = str(packet.get("transfer_id", ""))
        reason = str(packet.get("reason") or "File transfer aborted.")
        with self._incoming_files_lock:
            entry = self._incoming_files.get(tid)
            if entry is not None:
                entry["status"] = "aborted"
                entry["buffer"] = bytearray()
        self.event_queue.put(
            {"type": "file_abort", "transfer_id": tid, "reason": reason}
        )


def main() -> None:
    """Launch the Tkinter Chat Client GUI when client.py is executed directly."""
    from client.chat_ui import ChatApplication

    app = ChatApplication()
    app.run()


if __name__ == "__main__":
    main()
