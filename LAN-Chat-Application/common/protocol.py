"""
Shared TCP application protocol, message framing, and validation helpers
for the LAN Chat Application.

Framing Format:
    [4-byte unsigned big-endian payload length][UTF-8 JSON payload]

Using length-prefixed framing prevents TCP stream fragmentation and coalescing
issues so every message is received as a complete, intact JSON packet.
"""

from __future__ import annotations

import base64
import io
import ipaddress
import json
import re
import socket
import struct
import wave
from datetime import datetime
from typing import Any

HEADER_FORMAT = "!I"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAX_PAYLOAD_SIZE = 64 * 1024  # 64 KB limit for standard packets
MAX_VOICE_PAYLOAD_SIZE = 1024 * 1024  # 1 MB limit for voice_message packets
MAX_ABSOLUTE_PAYLOAD_SIZE = MAX_VOICE_PAYLOAD_SIZE  # Hard framing ceiling
MAX_USERNAME_LENGTH = 20
MIN_USERNAME_LENGTH = 2
MAX_MESSAGE_LENGTH = 2000

VOICE_SAMPLE_RATE = 16000
VOICE_CHANNELS = 1
VOICE_SAMPLE_WIDTH = 2  # 16-bit PCM
MIN_VOICE_DURATION = 0.5
MAX_VOICE_DURATION = 10.0

MAX_FILE_SIZE = 10 * 1024 * 1024  # 10 MB max file share size
FILE_CHUNK_SIZE = 32 * 1024  # 32 KB raw chunk (~44 KB base64 JSON < 64 KB)
BLOCKED_FILE_EXTENSIONS = {
    ".exe",
    ".bat",
    ".cmd",
    ".msi",
    ".scr",
    ".ps1",
    ".vbs",
    ".js",
    ".jar",
    ".com",
}

# Message types exchanged between client and server
MSG_JOIN_REQUEST = "join_request"
MSG_JOIN_RESPONSE = "join_response"
MSG_CHAT_MESSAGE = "chat_message"
MSG_PRIVATE_MESSAGE = "private_message"
MSG_TYPING = "typing"
MSG_VOICE_MESSAGE = "voice_message"
MSG_FILE_OFFER = "file_offer"
MSG_FILE_CHUNK = "file_chunk"
MSG_FILE_END = "file_end"
MSG_FILE_ABORT = "file_abort"
MSG_HISTORY = "history"
MSG_SYSTEM_NOTICE = "system_notice"
MSG_USER_LIST = "user_list"
MSG_DISCONNECT = "disconnect"
MSG_ERROR = "error"

PAYLOAD_LIMITS: dict[str, int] = {
    MSG_VOICE_MESSAGE: MAX_VOICE_PAYLOAD_SIZE,
}

_USERNAME_PATTERN = re.compile(r"^[A-Za-z0-9_.\- ]+$")
_HOSTNAME_PATTERN = re.compile(r"^[A-Za-z0-9.\-]+$")
_INVALID_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')
_SHA256_PATTERN = re.compile(r"^[0-9a-fA-F]{64}$")


class ProtocolError(Exception):
    """Raised when a received packet is malformed, oversized, or invalid."""


class RecoverableProtocolError(ProtocolError):
    """Raised when a full frame was read safely, so the stream remains synced."""


def current_timestamp() -> str:
    """Return the current local time formatted as HH:MM:SS."""
    return datetime.now().strftime("%H:%M:%S")


def validate_username(username: str) -> tuple[bool, str]:
    """
    Validate a chat username.

    Returns:
        (True, cleaned_username) if valid, or (False, error_reason) otherwise.
    """
    if not isinstance(username, str):
        return False, "Username must be text."

    cleaned = username.strip()
    if not cleaned:
        return False, "Username cannot be empty."
    if len(cleaned) < MIN_USERNAME_LENGTH:
        return False, f"Username must be at least {MIN_USERNAME_LENGTH} characters."
    if len(cleaned) > MAX_USERNAME_LENGTH:
        return False, f"Username cannot exceed {MAX_USERNAME_LENGTH} characters."
    if not _USERNAME_PATTERN.match(cleaned):
        return False, "Username may only contain letters, numbers, spaces, '.', '_', and '-'."

    return True, cleaned


def validate_message_text(text: str) -> tuple[bool, str]:
    """
    Validate an outgoing or incoming chat message.

    Returns:
        (True, cleaned_text) if valid, or (False, error_reason) otherwise.
    """
    if not isinstance(text, str):
        return False, "Message must be text."

    cleaned = text.strip()
    if not cleaned:
        return False, "Message cannot be empty."
    if len(cleaned) > MAX_MESSAGE_LENGTH:
        return False, f"Message cannot exceed {MAX_MESSAGE_LENGTH} characters."

    # Strip non-printable ASCII control chars except newline and tab
    sanitized = "".join(
        ch for ch in cleaned if ch in ("\n", "\t") or ord(ch) >= 32
    )
    if not sanitized.strip():
        return False, "Message cannot be empty."

    return True, sanitized


def validate_host_port(host: str, port_value: str | int) -> tuple[bool, str, tuple[str, int] | None]:
    """
    Validate server host (IPv4 address or hostname) and TCP port number.

    Returns:
        (True, "", (clean_host, port_int)) if valid, or (False, error_msg, None).
    """
    if not isinstance(host, str) or not host.strip():
        return False, "Please enter the server IP address.", None

    clean_host = host.strip()
    try:
        ipaddress.ip_address(clean_host)
    except ValueError:
        if not _HOSTNAME_PATTERN.match(clean_host):
            return False, "Invalid server IP address or hostname.", None

    try:
        port_int = int(str(port_value).strip())
    except (ValueError, TypeError):
        return False, "Port must be a valid number between 1 and 65535.", None

    if not (1 <= port_int <= 65535):
        return False, "Port number must be between 1 and 65535.", None

    return True, "", (clean_host, port_int)


def get_max_payload_size(msg_type: str) -> int:
    """Return the maximum permitted payload length (in bytes) for a packet type."""
    return PAYLOAD_LIMITS.get(msg_type, MAX_PAYLOAD_SIZE)


def validate_voice_payload(
    audio_b64: Any,
    duration: Any,
    sample_rate: Any,
) -> tuple[bool, str, tuple[bytes, float, int] | None]:
    """
    Validate a base64-encoded 16kHz mono 16-bit PCM WAV voice payload.

    Returns:
        (True, "", (wav_bytes, clean_duration, clean_sample_rate)) or (False, reason, None).
    """
    if not isinstance(audio_b64, str) or not audio_b64.strip():
        return False, "Voice message audio data is missing.", None

    try:
        clean_duration = float(duration)
    except (TypeError, ValueError):
        return False, "Voice message duration is invalid.", None

    if clean_duration < MIN_VOICE_DURATION or clean_duration > MAX_VOICE_DURATION:
        return (
            False,
            f"Voice message duration must be between {MIN_VOICE_DURATION}s and {MAX_VOICE_DURATION:.0f}s.",
            None,
        )

    try:
        clean_rate = int(sample_rate)
    except (TypeError, ValueError):
        return False, "Voice message sample rate is invalid.", None

    if clean_rate != VOICE_SAMPLE_RATE:
        return False, f"Voice message sample rate must be {VOICE_SAMPLE_RATE} Hz.", None

    try:
        wav_bytes = base64.b64decode(audio_b64.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError):
        return False, "Voice message contains invalid base64 audio data.", None

    if not wav_bytes:
        return False, "Voice message audio is empty.", None

    try:
        with wave.open(io.BytesIO(wav_bytes), "rb") as wf:
            channels = wf.getnchannels()
            sampwidth = wf.getsampwidth()
            framerate = wf.getframerate()
            nframes = wf.getnframes()
    except (wave.Error, EOFError):
        return False, "Voice message audio is not a valid WAV recording.", None

    if channels != VOICE_CHANNELS or sampwidth != VOICE_SAMPLE_WIDTH or framerate != VOICE_SAMPLE_RATE:
        return False, "Voice message must be 16 kHz, mono, 16-bit PCM WAV.", None

    actual_duration = nframes / float(framerate)
    if actual_duration < (MIN_VOICE_DURATION - 0.1) or actual_duration > (MAX_VOICE_DURATION + 0.5):
        return False, "Voice recording duration is out of allowed bounds.", None

    return True, "", (wav_bytes, round(clean_duration, 2), clean_rate)


def sanitize_filename(filename: Any) -> tuple[bool, str]:
    """
    Strip directory components and validate a shared filename.
    Blocks dangerous characters and executable file extensions.
    """
    if not isinstance(filename, str):
        return False, "Filename must be text."

    # Strip both POSIX and Windows directory components
    base = filename.replace("\\", "/").split("/")[-1].strip().strip(".")
    if not base or base in (".", ".."):
        return False, "Invalid or empty filename."

    if len(base) > 180:
        return False, "Filename is too long (max 180 characters)."

    if _INVALID_FILENAME_CHARS.search(base):
        return False, "Filename contains invalid characters."

    dot_idx = base.rfind(".")
    if dot_idx != -1:
        ext = base[dot_idx:].lower()
        if ext in BLOCKED_FILE_EXTENSIONS:
            return False, f"Executable file type '{ext}' is blocked for security."

    return True, base


def validate_sha256(digest: Any) -> bool:
    """Return True if digest is a 64-character hexadecimal SHA-256 string."""
    return isinstance(digest, str) and bool(_SHA256_PATTERN.match(digest))


def format_file_size(num_bytes: int) -> str:
    """Format byte counts cleanly for display (B, KB, MB)."""
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def encode_packet(payload: dict[str, Any]) -> bytes:
    """Serialize a dictionary into a length-prefixed UTF-8 JSON packet."""
    if not isinstance(payload, dict):
        raise ProtocolError("Payload must be a dictionary.")

    msg_type = payload.get("type", "")
    limit = get_max_payload_size(msg_type) if isinstance(msg_type, str) else MAX_PAYLOAD_SIZE

    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    if len(body) > limit:
        raise ProtocolError(
            f"Outgoing '{msg_type}' packet ({len(body)} bytes) exceeds {limit} byte limit."
        )

    header = struct.pack(HEADER_FORMAT, len(body))
    return header + body


def recv_exact(sock: socket.socket, num_bytes: int) -> bytes:
    """
    Read exactly `num_bytes` from a TCP socket.

    Raises:
        EOFError: If the remote peer closes the connection cleanly before
                  all requested bytes arrive.
    """
    chunks: list[bytes] = []
    received = 0
    while received < num_bytes:
        chunk = sock.recv(num_bytes - received)
        if not chunk:
            raise EOFError("Connection closed by remote host.")
        chunks.append(chunk)
        received += len(chunk)
    return b"".join(chunks)


def send_packet(sock: socket.socket, payload: dict[str, Any]) -> None:
    """Encode and send a complete framed packet over a TCP socket."""
    packet = encode_packet(payload)
    sock.sendall(packet)


def recv_packet(sock: socket.socket) -> dict[str, Any]:
    """
    Receive and decode one complete length-prefixed JSON packet.

    Raises:
        EOFError: If the socket closed cleanly at a packet boundary or mid-packet.
        ProtocolError: If the frame length or JSON payload is invalid.
        socket.timeout / OSError: On network timeouts or socket failures.
    """
    header = recv_exact(sock, HEADER_SIZE)
    (payload_length,) = struct.unpack(HEADER_FORMAT, header)

    if payload_length == 0 or payload_length > MAX_ABSOLUTE_PAYLOAD_SIZE:
        raise ProtocolError(f"Invalid packet size: {payload_length} bytes.")

    raw_body = recv_exact(sock, payload_length)
    try:
        decoded = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise RecoverableProtocolError("Received malformed JSON payload.") from exc

    if not isinstance(decoded, dict) or not isinstance(decoded.get("type"), str):
        raise RecoverableProtocolError("Packet missing required 'type' field.")

    limit = get_max_payload_size(decoded["type"])
    if payload_length > limit:
        raise RecoverableProtocolError(
            f"Packet type '{decoded['type']}' ({payload_length} bytes) exceeds {limit} byte limit."
        )

    return decoded


def make_join_request(username: str) -> dict[str, Any]:
    return {"type": MSG_JOIN_REQUEST, "username": username}


def make_join_response(
    accepted: bool,
    reason: str = "",
    users: list[str] | None = None,
    room_name: str = "LAN Group Chat",
) -> dict[str, Any]:
    return {
        "type": MSG_JOIN_RESPONSE,
        "accepted": accepted,
        "reason": reason,
        "users": users or [],
        "room_name": room_name,
    }


def make_chat_message(sender: str, text: str, timestamp: str | None = None) -> dict[str, Any]:
    return {
        "type": MSG_CHAT_MESSAGE,
        "sender": sender,
        "text": text,
        "timestamp": timestamp or current_timestamp(),
    }


def make_private_message(
    sender: str,
    recipient: str,
    text: str,
    timestamp: str | None = None,
) -> dict[str, Any]:
    return {
        "type": MSG_PRIVATE_MESSAGE,
        "sender": sender,
        "recipient": recipient,
        "text": text,
        "timestamp": timestamp or current_timestamp(),
    }


def make_typing(sender: str, recipient: str | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "type": MSG_TYPING,
        "sender": sender,
    }
    if recipient:
        payload["recipient"] = recipient
    return payload


def make_file_offer(
    transfer_id: str,
    sender: str,
    filename: str,
    size: int,
    sha256: str,
    recipient: str | None = None,
    timestamp: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "type": MSG_FILE_OFFER,
        "transfer_id": transfer_id,
        "sender": sender,
        "filename": filename,
        "size": size,
        "sha256": sha256,
        "timestamp": timestamp or current_timestamp(),
    }
    if recipient:
        payload["recipient"] = recipient
    return payload


def make_file_chunk(transfer_id: str, index: int, data_b64: str) -> dict[str, Any]:
    return {
        "type": MSG_FILE_CHUNK,
        "transfer_id": transfer_id,
        "index": index,
        "data": data_b64,
    }


def make_file_end(transfer_id: str) -> dict[str, Any]:
    return {"type": MSG_FILE_END, "transfer_id": transfer_id}


def make_file_abort(transfer_id: str, reason: str) -> dict[str, Any]:
    return {"type": MSG_FILE_ABORT, "transfer_id": transfer_id, "reason": reason}


def make_history(messages: list[dict[str, Any]]) -> dict[str, Any]:
    return {"type": MSG_HISTORY, "messages": messages}


def make_voice_message(
    sender: str,
    audio: str,
    duration: float,
    sample_rate: int = VOICE_SAMPLE_RATE,
    timestamp: str | None = None,
    recipient: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "type": MSG_VOICE_MESSAGE,
        "sender": sender,
        "audio": audio,
        "duration": duration,
        "sample_rate": sample_rate,
        "timestamp": timestamp or current_timestamp(),
    }
    if recipient:
        payload["recipient"] = recipient
    return payload


def make_file_offer(
    transfer_id: str,
    sender: str,
    filename: str,
    size: int,
    sha256: str,
    recipient: str | None = None,
    timestamp: str | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "type": MSG_FILE_OFFER,
        "transfer_id": transfer_id,
        "sender": sender,
        "filename": filename,
        "size": size,
        "sha256": sha256,
        "timestamp": timestamp or current_timestamp(),
    }
    if recipient:
        payload["recipient"] = recipient
    return payload


def make_file_chunk(transfer_id: str, index: int, data_b64: str) -> dict[str, Any]:
    return {
        "type": MSG_FILE_CHUNK,
        "transfer_id": transfer_id,
        "index": index,
        "data": data_b64,
    }


def make_file_end(transfer_id: str) -> dict[str, Any]:
    return {"type": MSG_FILE_END, "transfer_id": transfer_id}


def make_file_abort(transfer_id: str, reason: str) -> dict[str, Any]:
    return {"type": MSG_FILE_ABORT, "transfer_id": transfer_id, "reason": reason}


def make_history(messages: list[dict[str, Any]]) -> dict[str, Any]:
    return {"type": MSG_HISTORY, "messages": messages}


def make_system_notice(
    text: str,
    event: str = "info",
    timestamp: str | None = None,
) -> dict[str, Any]:
    return {
        "type": MSG_SYSTEM_NOTICE,
        "text": text,
        "event": event,
        "timestamp": timestamp or current_timestamp(),
    }


def make_user_list(users: list[str]) -> dict[str, Any]:
    return {"type": MSG_USER_LIST, "users": users}


def make_disconnect(reason: str = "User disconnected.") -> dict[str, Any]:
    return {"type": MSG_DISCONNECT, "reason": reason}


def make_error(message: str) -> dict[str, Any]:
    return {"type": MSG_ERROR, "message": message}
