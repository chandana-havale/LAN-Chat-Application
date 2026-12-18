# LAN Chat Application

A real-time multi-user desktop chat application built with **Python 3**, **TCP/IP & UDP socket programming**, **multithreading**, and **Tkinter**, designed to demonstrate Computer Networks concepts over a Local Area Network (LAN).

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [System Architecture](#system-architecture)
3. [Project Structure](#project-structure)
4. [Prerequisites & Installation](#prerequisites--installation)
5. [Features](#features)
6. [Running the Application Locally (Single PC)](#running-the-application-locally-single-pc)
7. [Running Across Multiple Computers on a LAN](#running-across-multiple-computers-on-a-lan)
8. [Cisco Packet Tracer Network Simulation](#cisco-packet-tracer-network-simulation)
9. [Protocol, Message Types & Size Limits](#protocol-message-types--size-limits)
10. [TCP vs UDP in This Project](#tcp-vs-udp-in-this-project)
11. [Running Automated Tests](#running-automated-tests)
12. [Troubleshooting](#troubleshooting)

---

## Project Overview

- **Networking Model:** Centralized Client-Server over TCP/IP (IPv4) + UDP Broadcast Discovery
- **Default Ports:** `TCP 5000` (chat, voice, files) and `UDP 5001` (LAN server discovery)
- **Concurrency:** Multithreaded server (one worker thread per client) + background client receive, upload, voice, and notification threads feeding a thread-safe `queue.Queue` for Tkinter UI updates
- **GUI:** Modern light-theme (blue & white, with purple accents for private messages) Tkinter interface for both the **Client** and the **Server Management Console**
- **Dependencies:** Standard library only, except optional voice support (`sounddevice`, `numpy`). Missing optional libraries or audio hardware never stop text chat, file sharing, history, or discovery from working.

---

## System Architecture

```text
          PC 1                  PC 2
       Chat Client           Chat Client
            \                   /
             \                 /
              \               /
                 LAN SWITCH
                     |
                     |
                 CHAT SERVER
                     |
                  PC 3
               Chat Client
```

All devices reside on the same Local Area Network (LAN) and communicate with the central server over TCP sockets (after optionally discovering the server via UDP broadcast).

---

## Project Structure

```text
LAN-Chat-Application/
│
├── server/
│   ├── __init__.py
│   ├── server.py          # Multi-threaded TCP ChatServer, UDP discovery, history logger, Server GUI / CLI
│   └── config.py          # Default host, TCP port (5000), UDP discovery port (5001), timeouts, get_lan_ip()
│
├── client/
│   ├── __init__.py
│   ├── client.py          # TCP ChatClient, chunked file transfer, WAV helpers, UDP discovery client
│   └── chat_ui.py         # Tkinter Login Screen & Chat Dashboard (DMs, typing, voice, files, history, mute)
│
├── common/
│   ├── __init__.py
│   └── protocol.py        # Length-prefixed JSON framing, per-type size limits, validation & sanitization
│
├── assets/
│   └── icons/
│       └── app_icon.png   # Application window icon
│
├── logs/                  # Auto-created at runtime for server chat_history.jsonl (gitignored)
│
├── screenshots/
│   └── README.md          # Checklist of screenshots for academic submission
│
├── tests/
│   └── test_chat.py       # Automated unit & integration test suite
│
├── requirements.txt
├── README.md
└── .gitignore
```

---

## Prerequisites & Installation

- **Python 3.10 or higher** (includes `tkinter`, `socket`, `threading`, `json`, `wave`, `winsound` on Windows)
- Standard library only, except optional voice support (`sounddevice`, `numpy`).

Verify Python and Tkinter are installed:

```bash
python --version
python -c "import tkinter; print(tkinter.TkVersion)"
```

To enable **Voice Messages** (optional):

```bash
pip install -r requirements.txt
```

If you skip installing `sounddevice` and `numpy`, all other features (group chat, private messages, typing indicators, file sharing, chat history, UDP discovery, and notification sounds) continue to work normally, and the microphone button shows a tooltip explaining what to install.

---

## Features

### 1. Core Group Chat & Online Users
- **Login & Connection Screen:** Username, Server IP, and Port inputs with validation and case-insensitive duplicate username prevention.
- **Real-Time Group Messaging:** Instant broadcast with server-assigned timestamps, sender names, and rounded blue/white message bubbles.
- **Online User Sidebar & Server Console:** Live user counts, join/leave system notices, graceful disconnect, and Server Management Console (`Start`/`Stop`, active clients, live activity logs).

### 2. Private (Direct) Messages
- Double-click or right-click any user in the online sidebar and choose **Send private message**.
- Displays a visible **`To: <User>`** chip above the input box with an `✕` button to return to group chat.
- Private messages render in distinct purple-tinted bubbles labeled `Private`, are delivered only to the recipient (and echoed to the sender), and are never logged to chat history or printed with message text on the server console.

### 3. Typing Indicator
- Typing in the message box sends `typing` packets throttled to at most **once every 2 seconds** (no packet is sent when the box is empty).
- The server relays typing status only to the relevant recipients (group excluding sender, or the private recipient) without logging or storing it.
- Displays `"Bob is typing..."` / `"Bob and Alice are typing..."` above the input box and automatically clears after 3 seconds or as soon as that user's message arrives.

### 4. Voice Messages
- Record 16 kHz, mono, 16-bit PCM audio wrapped in a standard WAV container (`wave` module) and base64-encoded (0.5 s minimum, 10 s maximum with auto-stop and cancel option).
- Server validates WAV headers, duration, base64 encoding, and enforces a **1 voice message per second** rate limit per client, logging only metadata (duration and size).
- Voice bubbles include a **Play / Stop** button, live progress bar, and duration; only one clip plays at a time.

### 5. File Sharing
- Share files up to **10 MB** using the paperclip (`📎`) button.
- Files are streamed in background threads in **32 KB raw chunks** over the existing TCP connection so regular chat messages keep flowing without blocking.
- Filenames are sanitized (path components stripped, unsafe characters rejected) and dangerous executable extensions (`.exe`, `.bat`, `.cmd`, `.msi`, `.scr`, `.ps1`, `.vbs`, `.js`, `.jar`, `.com`) are blocked.
- The server relays chunks in memory (1 active upload per client, enforcing declared size, aborting cleanly if the sender disconnects) without writing files to server disk.
- Receivers see an incoming file bubble with **Save As** and **Decline** buttons; nothing is written to disk until **Save As** is clicked, followed by **SHA-256 checksum verification**.

### 6. Server-Side Chat History Log
- The server appends group `chat_message` and `system_notice` events—plus metadata-only entries for group voice clips and shared files—to `logs/chat_history.jsonl` under a thread lock. Private messages, audio payloads, and file contents are **never** written to disk.
- Automatically rotates `chat_history.jsonl` when it exceeds **5 MB** (`chat_history.1.jsonl` through `chat_history.3.jsonl`).
- Newly connected clients automatically receive the last **50** group entries in a muted style above a `--- earlier messages ---` divider.
- The Server Management Console provides **View History** (read-only viewer) and **Clear History** (with confirmation).

### 7. UDP Server Discovery
- Click **Find server** on the Login screen to send a UDP broadcast probe (`LANCHAT_DISCOVER`) to `255.255.255.255:5001` in a background thread.
- Active servers reply with their server name, room name, TCP port, and current user count; the client auto-fills Server IP & Port (or presents a picker if multiple servers respond).
- If UDP port `5001` is already occupied on the server host, the server logs a warning and still starts TCP chat normally.

### 8. Notification Sound
- Uses only standard-library audio (`winsound.Beep` / `winsound.MessageBeep` on Windows, `root.bell()` fallback elsewhere) in a background thread, throttled to at most 1 sound per second.
- Plays for incoming messages from other users (group, private, voice, or file offer), never for your own messages, history replay, or system notices.
- Includes a **Mute notifications** checkbox in the chat header (checked by default); when unchecked, sounds play whenever the window is unfocused or the incoming message is private.

---

## Running the Application Locally (Single PC)

Open terminals inside `LAN-Chat-Application`:

### 1. Start the Chat Server

**GUI Management Console (Recommended):**

```bash
python server/server.py
```

Click **Start Server** in the Server Management Console. Leave Bind IP as `0.0.0.0` and Port as `5000`.

*(Optional headless terminal mode:)*

```bash
python server/server.py --cli --host 0.0.0.0 --port 5000
```

### 2. Start Multiple Chat Clients

Open two or more separate terminals and launch a client in each:

```bash
python client/chat_ui.py
```

In each client window:
1. Enter a unique **Username** (e.g., `Alice`, `Bob`, `Charlie`).
2. Keep **Server IP Address** as `127.0.0.1` and **Port** as `5000` (or click **Find server**).
3. Click **Connect to Server** and start chatting!

---

## Running Across Multiple Computers on a LAN

### Step 1: Connect All PCs to the Same LAN
Ensure the Server PC and Client PCs are connected to the same Wi-Fi router or Ethernet LAN switch (same subnet, e.g., `192.168.1.x` with subnet mask `255.255.255.0`).

### Step 2: Find the Server PC's LAN IP Address
On the Server PC:
- **Windows:** Open Command Prompt and run `ipconfig`, then note the **IPv4 Address** (e.g., `192.168.1.10`).
- **Linux/macOS:** Run `ip addr` or `ifconfig`.
- The **Server Management Console** also displays the detected LAN IP address.

### Step 3: Allow Ports Through the Firewall (Server PC)
On Windows, add Inbound Rules on **Private** networks for:
- **TCP Port `5000`** — required for all client-server chat, private messages, voice clips, and file transfers.
- **UDP Port `5001`** — required for **Find server** automatic LAN discovery.

### Step 4: Start Server & Connect Clients
1. On the **Server PC**, run `python server/server.py` and click **Start Server**.
2. On each **Client PC**, run `python client/chat_ui.py`.
3. Click **Find server** (or manually enter the Server PC's LAN IP and port `5000`), enter a unique **Username**, and click **Connect to Server**.

---

## Cisco Packet Tracer Network Simulation

> **Important:** Cisco Packet Tracer is used strictly for **network topology design, IP addressing, and packet-level simulation**. Do **not** attempt to upload or execute the Python chat application inside Packet Tracer. Run the Python application separately on real computers or virtual machines.

### Required Devices
- `1` × Switch (`2960-24TT`)
- `1` × Server (`Server-PT`)
- `3` × PCs (`PC-PT`: PC0, PC1, PC2)
- `4` × **Copper Straight-Through** cables

### IP Addressing Table

| Device | IPv4 Address | Subnet Mask |
|---|---|---|
| Server0 | `192.168.1.10` | `255.255.255.0` |
| PC0 (Client 1) | `192.168.1.11` | `255.255.255.0` |
| PC1 (Client 2) | `192.168.1.12` | `255.255.255.0` |
| PC2 (Client 3) | `192.168.1.13` | `255.255.255.0` |

### Simulation Steps
1. Place the Switch (`2960`), Server, and 3 PCs on the Packet Tracer workspace.
2. Connect each PC and the Server to ports `FastEthernet0/1`–`0/4` on the Switch using **Copper Straight-Through** cables and wait for green link lights.
3. Configure Static IPv4 addresses and Subnet Masks on each device from the table above.
4. In **Realtime Mode**, open Command Prompt on `PC0` and run `ping 192.168.1.10` to confirm 0% packet loss.
5. In **Simulation Mode**, filter for **ICMP** / **ARP** / **TCP**, send a Simple PDU or `ping`, and step through **Capture / Forward** to inspect switch forwarding.

---

## Protocol, Message Types & Size Limits

### Framing & Why Chunking Is Used

TCP is an unstructured **byte stream**, not a message-oriented protocol: two packets sent back-to-back can arrive coalesced into one `recv()`, or a large payload can split across many `recv()` calls. Every control and data message therefore uses **length-prefixed JSON framing**:

```text
+-------------------------------+------------------------------------+
| 4-byte uint32 Length (!I)     | UTF-8 JSON Payload (N bytes)       |
+-------------------------------+------------------------------------+
```

Because frames have strict size limits (to protect memory and avoid head-of-line blocking on the chat socket), large files (up to 10 MB) are **split into 32 KB raw chunks** (`~44 KB` after base64 JSON encoding, fitting comfortably inside the 64 KB standard frame limit). This allows regular text messages and typing indicators to interleave cleanly between file chunks while a transfer is in progress.

### Per-Type Frame Size Limits

| Packet Category | Max Frame Size | Notes |
|---|---|---|
| Standard packets (all non-voice types) | `64 KB` (`65,536` bytes) | Protects server memory from oversized text/control frames |
| `voice_message` | `1 MB` (`1,048,576` bytes) | Accommodates up to 10 s of 16 kHz mono 16-bit WAV (~427 KB base64) |
| Hard framing ceiling | `1 MB` (`1,048,576` bytes) | Checked on header read before reading body bytes; re-checked per type after parsing `type` |

### Message Types Reference

| Type | Direction | Key Fields | Purpose |
|---|---|---|---|
| `join_request` | Client → Server | `username` | Request session registration |
| `join_response` | Server → Client | `accepted`, `reason`, `users`, `room_name` | Accept/reject join & initial online user list |
| `chat_message` | Bidirectional | `sender`, `text`, `timestamp` | Group chat broadcast |
| `private_message` | Bidirectional | `sender`, `recipient`, `text`, `timestamp` | Direct message to one user + sender echo |
| `typing` | Bidirectional | `sender`, `recipient` (optional) | Real-time typing indicator (not stored/logged) |
| `voice_message` | Bidirectional | `sender`, `audio`, `duration`, `sample_rate`, `timestamp`, `recipient` (optional) | Base64 WAV voice clip (0.5–10 s) |
| `file_offer` | Bidirectional | `transfer_id`, `sender`, `recipient` (optional), `filename`, `size`, `sha256`, `timestamp` | Start chunked file transfer |
| `file_chunk` | Bidirectional | `transfer_id`, `index`, `data` | 32 KB raw chunk encoded as base64 |
| `file_end` | Bidirectional | `transfer_id` | Signal completion of file transfer |
| `file_abort` | Bidirectional | `transfer_id`, `reason` | Abort transfer on error or mid-transfer disconnect |
| `history` | Server → Client | `messages` | Replay last 50 group events on join |
| `system_notice` | Server → Clients | `text`, `event`, `timestamp` | Join, leave, or shutdown announcements |
| `user_list` | Server → Clients | `users` | Updated sorted list of online usernames |
| `disconnect` | Bidirectional | `reason` | Graceful disconnect / shutdown signal |
| `error` | Server → Client | `message` | Validation, rate-limit, or delivery error for that client |

---

## TCP vs UDP in This Project

| Aspect | TCP (`Port 5000`) — Chat, Voice & Files | UDP (`Port 5001`) — Server Discovery |
|---|---|---|
| **Connection** | Connection-oriented (`connect()` / `accept()`) | Connectionless (`sendto()` / `recvfrom()`) |
| **Use Case** | All chat messages, DMs, typing, voice clips, file chunks, history | Finding an active server on the LAN before knowing its IP |
| **Reliability** | Guaranteed, ordered delivery with retransmission | Best-effort; occasional packet loss is acceptable (user can retry or enter IP) |
| **Broadcast** | Not supported — requires a known destination IP | Supports `255.255.255.255` subnet broadcast to reach unknown servers |

---

## Running Automated Tests

Run the full unit and integration test suite from inside `LAN-Chat-Application` (requires no audio hardware or GUI interaction):

```bash
python -m unittest discover -s tests -v
```

---

## Troubleshooting

- **Could not connect / Connection refused:** Verify the server is started and both server and client use port `5000`.
- **Connection timed out on another PC:** Confirm both PCs are on the same LAN/Wi-Fi subnet, verify the server IP with `ipconfig`, and allow **TCP port 5000** in Windows Defender Firewall on the server PC.
- **Find server shows "No server found" on some Wi-Fi networks:**
  - Ensure **UDP port 5001** is allowed through the server PC's firewall.
  - Public, campus, or guest Wi-Fi routers often enable **AP / Client Isolation** or block `255.255.255.255` broadcast packets between wireless clients. Connect via a private router/hotspot without isolation, or enter the Server PC's IP address manually.
- **Microphone button disabled or recording error:**
  - If disabled with an install tooltip, run `pip install -r requirements.txt` to install `sounddevice` and `numpy`.
  - On Windows, check **Settings → Privacy & security → Microphone** and ensure *"Let desktop apps access your microphone"* is turned **On**.
- **Duplicate username rejected:** Usernames are unique (case-insensitive) among currently connected users; pick a different name.
