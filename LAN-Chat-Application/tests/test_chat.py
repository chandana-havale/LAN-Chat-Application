"""
Automated verification tests for the LAN Chat Application.

Covers all Section 12 PRD test cases plus TCP framing & error handling:
1. Connect client to server
2. Connect multiple clients simultaneously
3. Send and broadcast messages to connected clients
4. Disconnect a client and update online user list
5. Reject duplicate usernames (case-insensitive)
6. Connect to unavailable server -> error returned
7. Reject empty/whitespace-only messages
8. Stop server -> clients receive disconnection notification
9. Handle unexpected abrupt client socket drop without crashing server
10. Length-prefixed TCP framing across split and coalesced reads
"""

from __future__ import annotations

import base64
import hashlib
import os
import queue
import socket
import struct
import sys
import tempfile
import time
import unittest
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from client.client import ChatClient, discover_servers, pcm_to_wav_base64  # noqa: E402
from common.protocol import (  # noqa: E402
    MAX_PAYLOAD_SIZE,
    MAX_VOICE_PAYLOAD_SIZE,
    ProtocolError,
    RecoverableProtocolError,
    encode_packet,
    make_chat_message,
    make_file_offer,
    make_private_message,
    make_voice_message,
    recv_packet,
    sanitize_filename,
    send_packet,
    validate_host_port,
    validate_message_text,
    validate_username,
)
from server.server import ChatServer  # noqa: E402


def _wait_for_event(
    client: ChatClient,
    predicate,
    timeout: float = 3.0,
):
    """Drain client.event_queue until `predicate(event)` matches or timeout."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        remaining = max(0.05, deadline - time.monotonic())
        try:
            event = client.event_queue.get(timeout=min(0.2, remaining))
        except queue.Empty:
            continue
        if predicate(event):
            return event
    raise AssertionError("Timed out waiting for expected client event.")


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


class ProtocolTests(unittest.TestCase):
    def test_validation_helpers(self) -> None:
        self.assertTrue(validate_username("Alice")[0])
        self.assertFalse(validate_username("   ")[0])
        self.assertFalse(validate_username("A")[0])
        self.assertFalse(validate_username("Bad@User!")[0])

        self.assertTrue(validate_message_text("Hello LAN!")[0])
        self.assertFalse(validate_message_text("")[0])
        self.assertFalse(validate_message_text("   \n\t  ")[0])

        self.assertTrue(validate_host_port("127.0.0.1", "5000")[0])
        self.assertFalse(validate_host_port("", "5000")[0])
        self.assertFalse(validate_host_port("127.0.0.1", "99999")[0])
        self.assertFalse(validate_host_port("127.0.0.1", "abc")[0])

        # Filename sanitization & blocked executable extensions
        ok_name, clean_name = sanitize_filename("../../folder/report.pdf")
        self.assertTrue(ok_name)
        self.assertEqual(clean_name, "report.pdf")
        self.assertFalse(sanitize_filename("malware.exe")[0])
        self.assertFalse(sanitize_filename("script.BAT")[0])
        self.assertFalse(sanitize_filename("payload.ps1")[0])

    def test_framing_coalesced_and_fragmented_packets(self) -> None:
        server_sock, client_sock = socket.socketpair()
        try:
            p1 = make_chat_message("Alice", "First message", "10:00:01")
            p2 = make_chat_message("Bob", "Second message", "10:00:02")
            combined = encode_packet(p1) + encode_packet(p2)

            # Send in tiny fragmented chunks to force partial reads
            for idx in range(0, len(combined), 3):
                client_sock.sendall(combined[idx : idx + 3])

            r1 = recv_packet(server_sock)
            r2 = recv_packet(server_sock)
            self.assertEqual(r1["text"], "First message")
            self.assertEqual(r2["text"], "Second message")
        finally:
            server_sock.close()
            client_sock.close()

    def test_per_type_payload_limits(self) -> None:
        server_sock, client_sock = socket.socketpair()
        try:
            # Oversized chat_message (> 64 KB) must fail encode_packet AND recv_packet
            big_chat = make_chat_message("Alice", "x" * (MAX_PAYLOAD_SIZE + 100))
            with self.assertRaises(ProtocolError):
                encode_packet(big_chat)

            # Craft raw frame > 64 KB claiming to be chat_message
            raw_json = (
                '{"type": "chat_message", "sender": "Alice", "text": "'
                + ("a" * (MAX_PAYLOAD_SIZE + 50))
                + '"}'
            ).encode("utf-8")
            frame = struct.pack("!I", len(raw_json)) + raw_json
            client_sock.sendall(frame)
            with self.assertRaises(RecoverableProtocolError):
                recv_packet(server_sock)

            # Voice message > 64 KB and < 1 MB must succeed
            # 3 seconds of 16 kHz mono 16-bit PCM = 96,000 bytes -> ~128 KB base64 (> 64 KB)
            pcm_3s = b"\x00\x01" * (16000 * 3 // 1)
            audio_b64, dur = pcm_to_wav_base64(pcm_3s[: 16000 * 3 * 2])
            voice_pkt = make_voice_message("Alice", audio_b64, dur)
            encoded_voice = encode_packet(voice_pkt)
            self.assertGreater(len(encoded_voice), MAX_PAYLOAD_SIZE)
            self.assertLess(len(encoded_voice), MAX_VOICE_PAYLOAD_SIZE)
            client_sock.sendall(encoded_voice)
            decoded_voice = recv_packet(server_sock)
            self.assertEqual(decoded_voice["type"], "voice_message")
            self.assertEqual(decoded_voice["audio"], audio_b64)
        finally:
            server_sock.close()
            client_sock.close()


class ChatIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp_dir = tempfile.TemporaryDirectory()
        self.server = ChatServer(
            host="127.0.0.1",
            port=0,
            history_dir=Path(self._temp_dir.name) / "logs",
            discovery_port=None,
        )
        self.server.start()
        self.port = self.server.bound_port
        self.clients: list[ChatClient] = []

    def tearDown(self) -> None:
        for c in self.clients:
            c.disconnect(notify_server=False)
        self.server.stop()
        self._temp_dir.cleanup()

    def _connect_client(self, username: str) -> ChatClient:
        c = ChatClient()
        ok, err = c.connect("127.0.0.1", self.port, username)
        self.assertTrue(ok, f"Expected {username} to connect, got error: {err}")
        self.clients.append(c)
        return c

    def test_connect_and_multiple_clients(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")
        charlie = self._connect_client("Charlie")

        self.assertTrue(alice.is_connected)
        self.assertTrue(bob.is_connected)
        self.assertTrue(charlie.is_connected)

        _wait_for_event(
            alice,
            lambda e: e.get("type") == "user_list"
            and set(e.get("users", [])) == {"Alice", "Bob", "Charlie"},
        )
        self.assertEqual(self.server.get_client_count(), 3)

    def test_broadcast_message_and_empty_message_rejected(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        # Empty message must not be sent
        ok_empty, _ = alice.send_message("   ")
        self.assertFalse(ok_empty)

        ok_send, err = alice.send_message("Hello from Alice!")
        self.assertTrue(ok_send, err)

        bob_msg = _wait_for_event(
            bob,
            lambda e: e.get("type") == "chat_message"
            and e.get("sender") == "Alice",
        )
        self.assertEqual(bob_msg["text"], "Hello from Alice!")
        self.assertTrue(bool(bob_msg["timestamp"]))

        alice_echo = _wait_for_event(
            alice,
            lambda e: e.get("type") == "chat_message"
            and e.get("sender") == "Alice",
        )
        self.assertEqual(alice_echo["text"], "Hello from Alice!")

    def test_duplicate_username_rejected(self) -> None:
        self._connect_client("Alice")

        duplicate = ChatClient()
        ok, err = duplicate.connect("127.0.0.1", self.port, "alice")
        self.assertFalse(ok)
        self.assertIn("already in use", err.lower())
        self.assertFalse(duplicate.is_connected)

    def test_disconnect_updates_online_users(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        _wait_for_event(
            alice,
            lambda e: e.get("type") == "user_list"
            and set(e.get("users", [])) == {"Alice", "Bob"},
        )

        bob.disconnect(notify_server=True)

        leave_notice = _wait_for_event(
            alice,
            lambda e: e.get("type") == "system_notice"
            and "Bob left" in e.get("text", ""),
        )
        self.assertIn("Bob", leave_notice["text"])

        updated_list = _wait_for_event(
            alice,
            lambda e: e.get("type") == "user_list" and e.get("users") == ["Alice"],
        )
        self.assertEqual(updated_list["users"], ["Alice"])
        self.assertEqual(self.server.get_client_count(), 1)

    def test_unexpected_client_drop_does_not_crash_server(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        # Abruptly close Bob's underlying socket without sending DISCONNECT
        assert bob._sock is not None
        bob._sock.close()

        _wait_for_event(
            alice,
            lambda e: e.get("type") == "user_list" and e.get("users") == ["Alice"],
        )
        self.assertTrue(self.server.is_running)

        # Server still delivers Alice's messages cleanly
        ok, _ = alice.send_message("Still alive!")
        self.assertTrue(ok)

    def test_unavailable_server_returns_error(self) -> None:
        unused_port = _find_free_port()
        client = ChatClient()
        ok, err = client.connect("127.0.0.1", unused_port, "Alice", timeout=2.0)
        self.assertFalse(ok)
        self.assertTrue(len(err) > 0)

    def test_stop_server_notifies_clients(self) -> None:
        alice = self._connect_client("Alice")
        self.server.stop()

        disconnected_event = _wait_for_event(
            alice,
            lambda e: e.get("type") == "disconnected",
        )
        self.assertTrue(bool(disconnected_event.get("reason")))
        self.assertFalse(alice.is_connected)

    def test_private_message_delivery_and_errors(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")
        charlie = self._connect_client("Charlie")

        # Drain join events
        _wait_for_event(
            charlie,
            lambda e: e.get("type") == "user_list"
            and set(e.get("users", [])) == {"Alice", "Bob", "Charlie"},
        )

        # Cannot send DM to self
        ok_self, err_self = alice.send_private_message("Alice", "hi me")
        self.assertFalse(ok_self)
        self.assertIn("yourself", err_self.lower())

        # Unknown / offline recipient returns an error packet from server
        ok_sent_unknown, _ = alice.send_private_message("NoSuchUser", "hello?")
        self.assertTrue(ok_sent_unknown)
        err_event = _wait_for_event(
            alice,
            lambda e: e.get("type") == "error" and "NoSuchUser" in e.get("message", ""),
        )
        self.assertIn("offline", err_event["message"].lower())

        # Valid DM goes to Bob + echoes to Alice, NOT to Charlie
        ok_dm, err_dm = alice.send_private_message("Bob", "Secret hello")
        self.assertTrue(ok_dm, err_dm)

        bob_dm = _wait_for_event(
            bob,
            lambda e: e.get("type") == "private_message" and e.get("sender") == "Alice",
        )
        self.assertEqual(bob_dm["text"], "Secret hello")
        self.assertEqual(bob_dm["recipient"], "Bob")

        alice_echo = _wait_for_event(
            alice,
            lambda e: e.get("type") == "private_message" and e.get("sender") == "Alice",
        )
        self.assertEqual(alice_echo["text"], "Secret hello")

        # Ensure Charlie never receives Alice's private message
        time.sleep(0.15)
        while not charlie.event_queue.empty():
            ev = charlie.event_queue.get_nowait()
            self.assertNotEqual(ev.get("type"), "private_message")

    def test_sender_spoofing_prevented(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        # Alice crafts a raw packet claiming sender="Bob"
        spoofed = make_private_message("Bob", "Bob", "Spoofed text")
        assert alice._sock is not None
        send_packet(alice._sock, spoofed)

        # Server overwrites sender with "Alice", so Bob receives sender="Alice"
        bob_dm = _wait_for_event(
            bob,
            lambda e: e.get("type") == "private_message",
        )
        self.assertEqual(bob_dm["sender"], "Alice")

    def test_typing_indicator_group_and_private_relay(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")
        charlie = self._connect_client("Charlie")

        _wait_for_event(
            charlie,
            lambda e: e.get("type") == "user_list"
            and set(e.get("users", [])) == {"Alice", "Bob", "Charlie"},
        )

        # Group typing: Bob and Charlie receive it, Alice does not
        alice.send_typing()
        bob_ev = _wait_for_event(bob, lambda e: e.get("type") == "typing")
        charlie_ev = _wait_for_event(charlie, lambda e: e.get("type") == "typing")
        self.assertEqual(bob_ev["sender"], "Alice")
        self.assertEqual(charlie_ev["sender"], "Alice")

        time.sleep(0.1)
        while not alice.event_queue.empty():
            self.assertNotEqual(alice.event_queue.get_nowait().get("type"), "typing")

        # Private typing: only Bob receives it, not Charlie
        alice.send_typing(recipient="Bob")
        bob_dm_typ = _wait_for_event(
            bob, lambda e: e.get("type") == "typing" and e.get("recipient") == "Bob"
        )
        self.assertEqual(bob_dm_typ["sender"], "Alice")

        time.sleep(0.1)
        while not charlie.event_queue.empty():
            self.assertNotEqual(charlie.event_queue.get_nowait().get("type"), "typing")

    def test_voice_message_roundtrip_validation_and_rate_limit(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        # Valid 1s silence WAV
        pcm_1s = b"\x00\x00" * 16000
        audio_b64, dur = pcm_to_wav_base64(pcm_1s)
        ok, err = alice.send_voice_message(audio_b64, dur)
        self.assertTrue(ok, err)

        bob_voice = _wait_for_event(
            bob, lambda e: e.get("type") == "voice_message" and e.get("sender") == "Alice"
        )
        self.assertEqual(bob_voice["audio"], audio_b64)
        self.assertAlmostEqual(bob_voice["duration"], 1.0, places=1)

        # Immediate second voice message triggers 1/sec server rate limit
        assert alice._sock is not None
        send_packet(alice._sock, make_voice_message("Alice", audio_b64, dur))
        rate_err = _wait_for_event(alice, lambda e: e.get("type") == "error")
        self.assertIn("rate limit", rate_err["message"].lower())

        # Wait > 1s and send invalid base64 + invalid duration directly to server
        time.sleep(1.05)
        send_packet(
            alice._sock,
            make_voice_message("Alice", "!!!not_base64!!!", 1.0),
        )
        b64_err = _wait_for_event(alice, lambda e: e.get("type") == "error")
        self.assertIn("base64", b64_err["message"].lower())

        send_packet(
            alice._sock,
            make_voice_message("Alice", audio_b64, 0.2),
        )
        dur_err = _wait_for_event(alice, lambda e: e.get("type") == "error")
        self.assertIn("duration", dur_err["message"].lower())

        # Server and text chat remain completely healthy
        ok_txt, _ = alice.send_message("Text still works!")
        self.assertTrue(ok_txt)
        _wait_for_event(
            bob,
            lambda e: e.get("type") == "chat_message" and e.get("text") == "Text still works!",
        )

    def test_file_transfer_100kb_and_sha256_verification(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        payload = os.urandom(100 * 1024)
        expected_sha = hashlib.sha256(payload).hexdigest()

        with tempfile.TemporaryDirectory() as tmpdir:
            src_path = Path(tmpdir) / "sample_100kb.bin"
            dst_path = Path(tmpdir) / "saved_100kb.bin"
            src_path.write_bytes(payload)

            ok, err, tid = alice.send_file(src_path)
            self.assertTrue(ok, err)

            offer = _wait_for_event(bob, lambda e: e.get("type") == "file_offer")
            self.assertEqual(offer["filename"], "sample_100kb.bin")
            self.assertEqual(offer["size"], len(payload))
            self.assertEqual(offer["sha256"], expected_sha)

            done = _wait_for_event(
                bob, lambda e: e.get("type") == "file_complete" and e.get("transfer_id") == tid
            )
            self.assertEqual(done["size"], len(payload))

            saved_ok, save_msg = bob.save_received_file(tid, dst_path)
            self.assertTrue(saved_ok, save_msg)
            self.assertEqual(dst_path.read_bytes(), payload)

    def test_file_blocked_extension_and_abort_on_disconnect(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        # Raw offer for a blocked .exe rejected by server
        assert alice._sock is not None
        send_packet(
            alice._sock,
            make_file_offer(
                transfer_id="bad_exe_1",
                sender="Alice",
                filename="evil.exe",
                size=1024,
                sha256="a" * 64,
            ),
        )
        err_ev = _wait_for_event(alice, lambda e: e.get("type") == "error")
        self.assertIn("blocked", err_ev["message"].lower())

        # Start a valid offer, then disconnect Alice abruptly mid-transfer
        send_packet(
            alice._sock,
            make_file_offer(
                transfer_id="mid_abort_1",
                sender="Alice",
                filename="notes.txt",
                size=65536,
                sha256="b" * 64,
            ),
        )
        _wait_for_event(
            bob, lambda e: e.get("type") == "file_offer" and e.get("transfer_id") == "mid_abort_1"
        )
        alice._sock.close()

        abort_ev = _wait_for_event(
            bob, lambda e: e.get("type") == "file_abort" and e.get("transfer_id") == "mid_abort_1"
        )
        self.assertIn("disconnected", abort_ev["reason"].lower())

    def test_history_logging_excludes_private_and_replays_on_join(self) -> None:
        alice = self._connect_client("Alice")
        bob = self._connect_client("Bob")

        alice.send_message("Group hello 1")
        _wait_for_event(
            bob, lambda e: e.get("type") == "chat_message" and e.get("text") == "Group hello 1"
        )

        # Private message must NOT appear in history file or replay
        alice.send_private_message("Bob", "Top secret DM")
        _wait_for_event(
            bob, lambda e: e.get("type") == "private_message" and e.get("text") == "Top secret DM"
        )

        # Late joiner Charlie receives history replay containing Group hello 1, not Top secret DM
        charlie = self._connect_client("Charlie")
        hist_ev = _wait_for_event(charlie, lambda e: e.get("type") == "history")
        texts = [m.get("text", "") for m in hist_ev["messages"]]
        self.assertIn("Group hello 1", texts)
        self.assertNotIn("Top secret DM", texts)

        raw_log = self.server.history_file.read_text(encoding="utf-8")
        self.assertIn("Group hello 1", raw_log)
        self.assertNotIn("Top secret DM", raw_log)

    def test_history_log_rotation_keeps_last_three(self) -> None:
        with tempfile.TemporaryDirectory() as rot_dir:
            srv = ChatServer(
                host="127.0.0.1",
                port=0,
                history_dir=Path(rot_dir),
                history_max_bytes=200,
                history_max_files=3,
                discovery_port=None,
            )
            srv.start()
            try:
                alice = ChatClient()
                ok, err = alice.connect("127.0.0.1", srv.bound_port, "Alice")
                self.assertTrue(ok, err)
                for i in range(15):
                    alice.send_message(f"History rotation message #{i:02d} padding text")
                    time.sleep(0.02)
                alice.disconnect()
                time.sleep(0.1)

                self.assertTrue((Path(rot_dir) / "chat_history.jsonl").exists())
                self.assertTrue((Path(rot_dir) / "chat_history.1.jsonl").exists())
                self.assertTrue((Path(rot_dir) / "chat_history.2.jsonl").exists())
                self.assertTrue((Path(rot_dir) / "chat_history.3.jsonl").exists())
                self.assertFalse((Path(rot_dir) / "chat_history.4.jsonl").exists())
            finally:
                srv.stop()

    def test_udp_discovery_reply(self) -> None:
        with tempfile.TemporaryDirectory() as disc_dir:
            srv = ChatServer(
                host="127.0.0.1",
                port=0,
                room_name="Lab Room",
                history_dir=Path(disc_dir),
                discovery_port=0,
            )
            srv.start()
            try:
                udp_port = srv.bound_discovery_port
                self.assertIsNotNone(udp_port)
                assert udp_port is not None

                alice = ChatClient()
                ok, err = alice.connect("127.0.0.1", srv.bound_port, "Alice")
                self.assertTrue(ok, err)
                try:
                    results = discover_servers(
                        discovery_port=udp_port,
                        timeout=0.5,
                        broadcast_addr="127.0.0.1",
                    )
                    self.assertEqual(len(results), 1)
                    info = results[0]
                    self.assertEqual(info["ip"], "127.0.0.1")
                    self.assertEqual(info["port"], srv.bound_port)
                    self.assertEqual(info["room_name"], "Lab Room")
                    self.assertEqual(info["user_count"], 1)
                    self.assertTrue(bool(info["server_name"]))
                finally:
                    alice.disconnect()
            finally:
                srv.stop()


if __name__ == "__main__":
    unittest.main(verbosity=2)
