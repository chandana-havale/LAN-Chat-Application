"""
Modern Tkinter GUI for the LAN Chat Client.

Implements:
- Screen 1: Login / Connection Screen (logo, username, server IP, port, status)
- Screen 2: Main Chat Dashboard (sidebar with online users, header, rounded
  message bubbles for sent/received/system messages, bottom message composer)
"""

from __future__ import annotations

import queue
import sys
import threading
import time
import tkinter as tk
import uuid
from pathlib import Path
from tkinter import filedialog, messagebox
from tkinter import font as tkfont

try:
    import winsound
except ImportError:
    winsound = None  # type: ignore[assignment]

# Allow direct execution via `python client/chat_ui.py` from project root
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from client.client import (  # noqa: E402
    VOICE_AVAILABLE,
    VOICE_UNAVAILABLE_REASON,
    ChatClient,
    discover_servers,
    np,
    pcm_to_wav_base64,
    sd,
    wav_base64_to_pcm,
)
from common.protocol import (  # noqa: E402
    MAX_FILE_SIZE,
    MAX_VOICE_DURATION,
    MIN_VOICE_DURATION,
    VOICE_SAMPLE_RATE,
    current_timestamp,
    format_file_size,
    sanitize_filename,
)


class Theme:
    """Light blue-and-white palette and typography constants."""

    BG_APP = "#F4F7FB"
    BG_SURFACE = "#FFFFFF"
    BG_SIDEBAR = "#FFFFFF"
    BG_SOFT_BLUE = "#EFF6FF"
    BG_SYSTEM_PILL = "#E2E8F0"

    PRIMARY = "#2563EB"
    PRIMARY_HOVER = "#1D4ED8"
    PRIMARY_LIGHT = "#DBEAFE"

    PRIVATE_PRIMARY = "#7C3AED"
    PRIVATE_LIGHT = "#F3E8FF"
    PRIVATE_BORDER = "#C4B5FD"
    PRIVATE_TEXT = "#5B21B6"

    TEXT_DARK = "#1E293B"
    TEXT_MUTED = "#64748B"
    TEXT_ON_BLUE = "#FFFFFF"

    BORDER = "#DCE5F2"
    ONLINE_GREEN = "#10B981"
    ONLINE_BG = "#ECFDF5"
    ERROR_RED = "#EF4444"
    ERROR_BG = "#FEF2F2"
    ERROR_TEXT = "#B91C1C"

    FONT_FAMILY = "Segoe UI"


def _draw_rounded_rect(
    canvas: tk.Canvas,
    x1: float,
    y1: float,
    x2: float,
    y2: float,
    radius: float,
    **kwargs,
) -> int:
    """Draw a smooth rounded rectangle on a Tkinter Canvas."""
    r = min(radius, (x2 - x1) / 2, (y2 - y1) / 2)
    points = [
        x1 + r, y1,
        x2 - r, y1,
        x2, y1,
        x2, y1 + r,
        x2, y2 - r,
        x2, y2,
        x2 - r, y2,
        x1 + r, y2,
        x1, y2,
        x1, y2 - r,
        x1, y1 + r,
        x1, y1,
    ]
    return canvas.create_polygon(points, smooth=True, splinesteps=18, **kwargs)


def _attach_tooltip(widget: tk.Widget, text: str) -> None:
    """Attach a lightweight hover tooltip to any Tkinter widget."""
    tip_win: dict[str, tk.Toplevel | None] = {"win": None}

    def show(_event: tk.Event) -> None:
        if tip_win["win"] is not None or not text:
            return
        tw = tk.Toplevel(widget)
        tw.wm_overrideredirect(True)
        tk.Label(
            tw,
            text=text,
            bg="#1E293B",
            fg="#FFFFFF",
            font=(Theme.FONT_FAMILY, 8),
            padx=8,
            pady=4,
        ).pack()
        tw.update_idletasks()
        tip_w = tw.winfo_reqwidth()
        screen_w = widget.winfo_screenwidth()
        x = min(widget.winfo_rootx(), max(8, screen_w - tip_w - 12))
        y = max(8, widget.winfo_rooty() - tw.winfo_reqheight() - 6)
        tw.wm_geometry(f"+{x}+{y}")
        tip_win["win"] = tw

    def hide(_event: tk.Event) -> None:
        tw = tip_win["win"]
        tip_win["win"] = None
        if tw is not None:
            tw.destroy()

    widget.bind("<Enter>", show, add="+")
    widget.bind("<Leave>", hide, add="+")


class ChatApplication:
    """Main Tkinter desktop application hosting Login and Chat Dashboard screens."""

    DEFAULT_IP = "127.0.0.1"
    DEFAULT_PORT = "5000"
    PLACEHOLDER_TEXT = "Type a message and press Enter..."

    def __init__(self) -> None:
        self.root = tk.Tk()
        self.root.title("LAN Chat — Local Network Messenger")
        self.root.geometry("960x640")
        self.root.minsize(780, 540)
        self.root.configure(bg=Theme.BG_APP)

        self._load_app_icon()

        self.client = ChatClient()
        self._connect_thread: threading.Thread | None = None
        self._is_connecting = False
        self._is_discovering = False
        self._placeholder_active = False
        self._private_recipient: str | None = None
        self._typing_users: dict[str, float] = {}
        self._last_typing_sent: float = 0.0

        # Voice recording & single-clip playback state
        self._is_recording: bool = False
        self._recording_cancelled: bool = False
        self._record_stop_event = threading.Event()
        self._record_started_at: float = 0.0
        self._record_timer_id: str | None = None
        self._record_thread: threading.Thread | None = None

        self._playing_voice_id: str | None = None
        self._playback_stop_event = threading.Event()
        self._playback_thread: threading.Thread | None = None
        self._voice_widgets: dict[str, dict[str, object]] = {}
        self._voice_seq: int = 0

        # File bubble widgets mapped by transfer_id
        self._file_widgets: dict[str, dict[str, object]] = {}

        # Notification sound throttling & mute state (default: Mute checked / on)
        self.mute_notifications_var = tk.BooleanVar(value=True)
        self._last_notification_sound: float = 0.0

        # Stored message history for clean re-layout on window resize
        self._messages: list[dict[str, object]] = []
        self._resize_after_id: str | None = None
        self._last_canvas_width: int = 0

        self._msg_font = tkfont.Font(family=Theme.FONT_FAMILY, size=10)
        self._meta_font = tkfont.Font(family=Theme.FONT_FAMILY, size=8)
        self._sender_font = tkfont.Font(family=Theme.FONT_FAMILY, size=9, weight="bold")
        self._sys_font = tkfont.Font(family=Theme.FONT_FAMILY, size=9)

        # Shared login input variables
        self.username_var = tk.StringVar()
        self.server_ip_var = tk.StringVar(value=self.DEFAULT_IP)
        self.port_var = tk.StringVar(value=self.DEFAULT_PORT)
        self.login_status_var = tk.StringVar(value="")

        # Main screen container
        self.container = tk.Frame(self.root, bg=Theme.BG_APP)
        self.container.pack(fill=tk.BOTH, expand=True)

        self.login_frame: tk.Frame | None = None
        self.chat_frame: tk.Frame | None = None

        self.root.protocol("WM_DELETE_WINDOW", self._on_window_close)
        self._show_login_screen()
        self._poll_client_events()

    def _load_app_icon(self) -> None:
        icon_path = _PROJECT_ROOT / "assets" / "icons" / "app_icon.png"
        if icon_path.exists():
            try:
                self._app_icon = tk.PhotoImage(file=str(icon_path))
                self.root.iconphoto(True, self._app_icon)
                return
            except tk.TclError:
                pass
        self._app_icon = None

    # ------------------------------------------------------------------
    # Screen 1: Login / Connection Screen
    # ------------------------------------------------------------------

    def _show_login_screen(self, status_message: str = "", is_error: bool = False) -> None:
        self._clear_container()
        self.chat_frame = None
        self._messages.clear()

        self.login_frame = tk.Frame(self.container, bg=Theme.BG_APP)
        self.login_frame.pack(fill=tk.BOTH, expand=True)

        # Center card
        card = tk.Frame(
            self.login_frame,
            bg=Theme.BG_SURFACE,
            highlightbackground=Theme.BORDER,
            highlightthickness=1,
            padx=36,
            pady=32,
            width=420,
        )
        card.place(relx=0.5, rely=0.5, anchor=tk.CENTER)

        # Logo & Header
        logo_canvas = tk.Canvas(
            card, width=64, height=64, bg=Theme.BG_SURFACE, highlightthickness=0
        )
        logo_canvas.pack(pady=(0, 10))
        _draw_rounded_rect(
            logo_canvas, 4, 4, 60, 60, radius=16, fill=Theme.PRIMARY, outline=""
        )
        # Chat bubble glyph inside logo
        _draw_rounded_rect(
            logo_canvas, 16, 18, 48, 40, radius=8, fill="#FFFFFF", outline=""
        )
        logo_canvas.create_polygon(
            24, 39, 20, 48, 32, 39, fill="#FFFFFF", outline=""
        )
        logo_canvas.create_oval(22, 26, 26, 30, fill=Theme.PRIMARY, outline="")
        logo_canvas.create_oval(30, 26, 34, 30, fill=Theme.PRIMARY, outline="")
        logo_canvas.create_oval(38, 26, 42, 30, fill=Theme.PRIMARY, outline="")

        tk.Label(
            card,
            text="LAN Chat",
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_DARK,
            font=(Theme.FONT_FAMILY, 20, "bold"),
        ).pack()

        tk.Label(
            card,
            text="Connect to your local area network chat server",
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 9),
        ).pack(pady=(2, 20))

        # Username field
        self.username_entry = self._create_labeled_entry(
            card, "Username", self.username_var
        )
        # Server IP & Port side-by-side
        net_row = tk.Frame(card, bg=Theme.BG_SURFACE)
        net_row.pack(fill=tk.X, pady=(0, 14))

        ip_col = tk.Frame(net_row, bg=Theme.BG_SURFACE)
        ip_col.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 10))
        self.ip_entry = self._create_labeled_entry(
            ip_col, "Server IP Address", self.server_ip_var, pady_bottom=0
        )

        port_col = tk.Frame(net_row, bg=Theme.BG_SURFACE, width=105)
        port_col.pack(side=tk.LEFT)
        port_col.pack_propagate(False)
        self.port_entry = self._create_labeled_entry(
            port_col, "Port", self.port_var, pady_bottom=0
        )

        # Tip label + Find Server discovery button
        tip_row = tk.Frame(card, bg=Theme.BG_SURFACE)
        tip_row.pack(fill=tk.X, pady=(0, 14))

        tk.Label(
            tip_row,
            text="Use 127.0.0.1 for same-PC testing, or find on LAN.",
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 8),
        ).pack(side=tk.LEFT)

        self.find_server_btn = tk.Button(
            tip_row,
            text="Find server",
            command=self._handle_find_server_click,
            bg=Theme.BG_SOFT_BLUE,
            fg=Theme.PRIMARY,
            activebackground=Theme.PRIMARY_LIGHT,
            activeforeground=Theme.PRIMARY,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 8, "bold"),
            padx=10,
            pady=3,
            cursor="hand2",
        )
        self.find_server_btn.pack(side=tk.RIGHT)

        # Status / error banner
        self.login_status_label = tk.Label(
            card,
            textvariable=self.login_status_var,
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 9),
            wraplength=340,
            justify=tk.LEFT,
            padx=10,
            pady=6,
        )

        # Connect button
        self.connect_btn = tk.Button(
            card,
            text="Connect to Server",
            command=self._handle_connect_click,
            bg=Theme.PRIMARY,
            fg=Theme.TEXT_ON_BLUE,
            activebackground=Theme.PRIMARY_HOVER,
            activeforeground=Theme.TEXT_ON_BLUE,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 10, "bold"),
            pady=10,
            cursor="hand2",
        )
        self.connect_btn.pack(fill=tk.X, pady=(4, 0))

        # Pack status banner underneath connect button if non-empty
        self._set_login_status(status_message, is_error=is_error)

        for entry in (self.username_entry, self.ip_entry, self.port_entry):
            entry.bind("<Return>", lambda _e: self._handle_connect_click())

        self.username_entry.focus_set()

    def _create_labeled_entry(
        self,
        parent: tk.Widget,
        label_text: str,
        variable: tk.StringVar,
        pady_bottom: int = 12,
    ) -> tk.Entry:
        tk.Label(
            parent,
            text=label_text,
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_DARK,
            font=(Theme.FONT_FAMILY, 9, "bold"),
        ).pack(anchor=tk.W, pady=(0, 4))

        border_frame = tk.Frame(
            parent,
            bg=Theme.BORDER,
            padx=1,
            pady=1,
        )
        border_frame.pack(fill=tk.X, pady=(0, pady_bottom))

        entry = tk.Entry(
            border_frame,
            textvariable=variable,
            bg="#F8FAFC",
            fg=Theme.TEXT_DARK,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 10),
            insertbackground=Theme.PRIMARY,
        )
        entry.pack(fill=tk.X, ipady=7, padx=8)

        entry.bind(
            "<FocusIn>",
            lambda _e, f=border_frame: f.configure(bg=Theme.PRIMARY),
        )
        entry.bind(
            "<FocusOut>",
            lambda _e, f=border_frame: f.configure(bg=Theme.BORDER),
        )
        return entry

    def _set_login_status(self, message: str, is_error: bool = False) -> None:
        if not self.login_frame:
            return
        self.login_status_var.set(message)
        if not message:
            self.login_status_label.pack_forget()
            return

        if is_error:
            self.login_status_label.configure(
                bg=Theme.ERROR_BG,
                fg=Theme.ERROR_TEXT,
            )
        else:
            self.login_status_label.configure(
                bg=Theme.BG_SOFT_BLUE,
                fg=Theme.PRIMARY,
            )
        self.login_status_label.pack(fill=tk.X, pady=(12, 0))

    def _handle_connect_click(self) -> None:
        if self._is_connecting:
            return

        username = self.username_var.get()
        host = self.server_ip_var.get()
        port = self.port_var.get()

        self._is_connecting = True
        self.connect_btn.configure(state=tk.DISABLED, text="Connecting...")
        self._set_login_status(f"Connecting to {host.strip()}:{port.strip()}...", is_error=False)

        def worker() -> None:
            ok, err = self.client.connect(host, port, username)
            self.root.after(0, lambda: self._on_connect_finished(ok, err))

        self._connect_thread = threading.Thread(target=worker, daemon=True)
        self._connect_thread.start()

    def _on_connect_finished(self, ok: bool, error_message: str) -> None:
        self._is_connecting = False
        if not self.login_frame:
            return

        if ok:
            self._show_chat_dashboard()
        else:
            self.connect_btn.configure(state=tk.NORMAL, text="Connect to Server")
            self._set_login_status(error_message, is_error=True)

    def _handle_find_server_click(self) -> None:
        if self._is_discovering or self._is_connecting:
            return
        self._is_discovering = True
        self.find_server_btn.configure(state=tk.DISABLED, text="Searching...")
        self._set_login_status("Searching for LAN Chat servers (2s)...", is_error=False)

        def worker() -> None:
            servers = discover_servers()
            self.root.after(0, lambda results=servers: self._on_discovery_finished(results))

        threading.Thread(target=worker, daemon=True).start()

    def _on_discovery_finished(self, servers: list[dict]) -> None:
        self._is_discovering = False
        if not self.login_frame:
            return
        self.find_server_btn.configure(state=tk.NORMAL, text="Find server")

        if not servers:
            self._set_login_status(
                "No server found. Check you are on the same LAN or enter the IP manually.",
                is_error=True,
            )
            return

        if len(servers) == 1:
            srv = servers[0]
            self.server_ip_var.set(str(srv["ip"]))
            self.port_var.set(str(srv["port"]))
            self._set_login_status(
                f"Found {srv['room_name']} at {srv['ip']}:{srv['port']} "
                f"({srv['user_count']} online).",
                is_error=False,
            )
            return

        self._show_server_picker_dialog(servers)

    def _show_server_picker_dialog(self, servers: list[dict]) -> None:
        picker = tk.Toplevel(self.root)
        picker.title("Select LAN Chat Server")
        picker.geometry("420x260")
        picker.configure(bg=Theme.BG_SURFACE)
        picker.transient(self.root)
        picker.grab_set()

        tk.Label(
            picker,
            text="Multiple servers found on your LAN:",
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_DARK,
            font=(Theme.FONT_FAMILY, 10, "bold"),
            padx=16,
            pady=12,
        ).pack(anchor=tk.W)

        listbox = tk.Listbox(
            picker,
            font=(Theme.FONT_FAMILY, 9),
            bg="#F8FAFC",
            fg=Theme.TEXT_DARK,
            selectbackground=Theme.PRIMARY_LIGHT,
            selectforeground=Theme.TEXT_DARK,
            relief=tk.SOLID,
            bd=1,
        )
        listbox.pack(fill=tk.BOTH, expand=True, padx=16, pady=(0, 12))

        for srv in servers:
            listbox.insert(
                tk.END,
                f"{srv['server_name']} — {srv['room_name']} "
                f"({srv['ip']}:{srv['port']}, {srv['user_count']} online)",
            )
        listbox.selection_set(0)

        def choose() -> None:
            sel = listbox.curselection()
            if not sel:
                return
            srv = servers[sel[0]]
            self.server_ip_var.set(str(srv["ip"]))
            self.port_var.set(str(srv["port"]))
            self._set_login_status(
                f"Selected {srv['room_name']} at {srv['ip']}:{srv['port']}.",
                is_error=False,
            )
            picker.destroy()

        listbox.bind("<Double-Button-1>", lambda _e: choose())

        tk.Button(
            picker,
            text="Use Selected Server",
            command=choose,
            bg=Theme.PRIMARY,
            fg="#FFFFFF",
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 9, "bold"),
            padx=14,
            pady=6,
            cursor="hand2",
        ).pack(pady=(0, 14))

    # ------------------------------------------------------------------
    # Screen 2: Main Chat Dashboard
    # ------------------------------------------------------------------

    def _show_chat_dashboard(self) -> None:
        self._stop_voice_playback()
        self._cancel_voice_recording(silent=True)
        self._clear_container()
        self.login_frame = None
        self._messages.clear()
        self._voice_widgets.clear()
        self._file_widgets.clear()
        self._private_recipient = None
        self._typing_users.clear()
        self._last_typing_sent = 0.0

        self.chat_frame = tk.Frame(self.container, bg=Theme.BG_APP)
        self.chat_frame.pack(fill=tk.BOTH, expand=True)

        # Left Sidebar
        sidebar = tk.Frame(
            self.chat_frame,
            bg=Theme.BG_SIDEBAR,
            width=240,
        )
        sidebar.pack(side=tk.LEFT, fill=tk.Y)
        sidebar.pack_propagate(False)

        # Thin vertical divider next to sidebar
        tk.Frame(self.chat_frame, bg=Theme.BORDER, width=1).pack(side=tk.LEFT, fill=tk.Y)

        # Sidebar Top Brand
        brand_bar = tk.Frame(sidebar, bg=Theme.BG_SIDEBAR, height=64, padx=18)
        brand_bar.pack(fill=tk.X)
        brand_bar.pack_propagate(False)

        mini_logo = tk.Canvas(
            brand_bar, width=30, height=30, bg=Theme.BG_SIDEBAR, highlightthickness=0
        )
        mini_logo.pack(side=tk.LEFT, pady=17)
        _draw_rounded_rect(mini_logo, 1, 1, 29, 29, radius=8, fill=Theme.PRIMARY, outline="")
        _draw_rounded_rect(mini_logo, 7, 8, 23, 20, radius=4, fill="#FFFFFF", outline="")

        tk.Label(
            brand_bar,
            text="LAN Chat",
            bg=Theme.BG_SIDEBAR,
            fg=Theme.TEXT_DARK,
            font=(Theme.FONT_FAMILY, 13, "bold"),
        ).pack(side=tk.LEFT, padx=(10, 0))

        tk.Frame(sidebar, bg=Theme.BORDER, height=1).pack(fill=tk.X)

        # Current User Profile Card
        user_card = tk.Frame(sidebar, bg=Theme.BG_SOFT_BLUE, padx=14, pady=12)
        user_card.pack(fill=tk.X, padx=14, pady=14)

        tk.Label(
            user_card,
            text="SIGNED IN AS",
            bg=Theme.BG_SOFT_BLUE,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 7, "bold"),
        ).pack(anchor=tk.W)

        user_row = tk.Frame(user_card, bg=Theme.BG_SOFT_BLUE)
        user_row.pack(fill=tk.X, pady=(3, 0))

        tk.Label(
            user_row,
            text="●",
            bg=Theme.BG_SOFT_BLUE,
            fg=Theme.ONLINE_GREEN,
            font=(Theme.FONT_FAMILY, 10),
        ).pack(side=tk.LEFT, padx=(0, 6))

        tk.Label(
            user_row,
            text=self.client.username,
            bg=Theme.BG_SOFT_BLUE,
            fg=Theme.TEXT_DARK,
            font=(Theme.FONT_FAMILY, 11, "bold"),
        ).pack(side=tk.LEFT)

        # Online Users Section
        users_hdr = tk.Frame(sidebar, bg=Theme.BG_SIDEBAR, padx=16)
        users_hdr.pack(fill=tk.X, pady=(4, 6))

        tk.Label(
            users_hdr,
            text="ONLINE USERS",
            bg=Theme.BG_SIDEBAR,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 8, "bold"),
        ).pack(side=tk.LEFT)

        self.sidebar_count_label = tk.Label(
            users_hdr,
            text="0",
            bg=Theme.PRIMARY_LIGHT,
            fg=Theme.PRIMARY,
            font=(Theme.FONT_FAMILY, 8, "bold"),
            padx=7,
            pady=1,
        )
        self.sidebar_count_label.pack(side=tk.RIGHT)

        users_list_wrap = tk.Frame(sidebar, bg=Theme.BG_SIDEBAR, padx=10)
        users_list_wrap.pack(fill=tk.BOTH, expand=True, pady=(0, 12))

        self.users_canvas = tk.Canvas(
            users_list_wrap, bg=Theme.BG_SIDEBAR, highlightthickness=0
        )
        self.users_inner = tk.Frame(self.users_canvas, bg=Theme.BG_SIDEBAR)
        self.users_canvas.create_window((0, 0), window=self.users_inner, anchor=tk.NW)
        self.users_inner.bind(
            "<Configure>",
            lambda _e: self.users_canvas.configure(
                scrollregion=self.users_canvas.bbox("all")
            ),
        )
        self.users_canvas.pack(fill=tk.BOTH, expand=True)

        tk.Label(
            sidebar,
            text="Double-click or right-click a user to DM",
            bg=Theme.BG_SIDEBAR,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 7),
        ).pack(anchor=tk.W, padx=14, pady=(0, 10))

        # Right Main Column
        right_col = tk.Frame(self.chat_frame, bg=Theme.BG_APP)
        right_col.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        # Header
        header = tk.Frame(right_col, bg=Theme.BG_SURFACE, height=64, padx=20)
        header.pack(fill=tk.X)
        header.pack_propagate(False)

        hdr_left = tk.Frame(header, bg=Theme.BG_SURFACE)
        hdr_left.pack(side=tk.LEFT, pady=10)

        tk.Label(
            hdr_left,
            text=self.client.room_name,
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_DARK,
            font=(Theme.FONT_FAMILY, 13, "bold"),
        ).pack(anchor=tk.W)

        tk.Label(
            hdr_left,
            text=f"● Connected to {self.client.host}:{self.client.port}",
            bg=Theme.BG_SURFACE,
            fg=Theme.ONLINE_GREEN,
            font=(Theme.FONT_FAMILY, 8, "bold"),
        ).pack(anchor=tk.W)

        hdr_right = tk.Frame(header, bg=Theme.BG_SURFACE)
        hdr_right.pack(side=tk.RIGHT)

        mute_cb = tk.Checkbutton(
            hdr_right,
            text="Mute notifications",
            variable=self.mute_notifications_var,
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_MUTED,
            activebackground=Theme.BG_SURFACE,
            activeforeground=Theme.TEXT_DARK,
            selectcolor=Theme.BG_SURFACE,
            font=(Theme.FONT_FAMILY, 8),
            cursor="hand2",
        )
        mute_cb.pack(side=tk.LEFT, padx=(0, 12))

        self.header_online_label = tk.Label(
            hdr_right,
            text="1 Online",
            bg=Theme.ONLINE_BG,
            fg="#065F46",
            font=(Theme.FONT_FAMILY, 9, "bold"),
            padx=10,
            pady=5,
        )
        self.header_online_label.pack(side=tk.LEFT, padx=(0, 12))

        disconnect_btn = tk.Button(
            hdr_right,
            text="Disconnect",
            command=self._handle_disconnect_click,
            bg=Theme.ERROR_BG,
            fg=Theme.ERROR_TEXT,
            activebackground="#FEE2E2",
            activeforeground=Theme.ERROR_TEXT,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 9, "bold"),
            padx=14,
            pady=6,
            cursor="hand2",
        )
        disconnect_btn.pack(side=tk.LEFT)

        tk.Frame(right_col, bg=Theme.BORDER, height=1).pack(fill=tk.X)

        # Main Chat Area (scrollable canvas)
        chat_area_wrap = tk.Frame(right_col, bg=Theme.BG_APP)
        chat_area_wrap.pack(fill=tk.BOTH, expand=True)

        self.chat_canvas = tk.Canvas(
            chat_area_wrap,
            bg=Theme.BG_APP,
            highlightthickness=0,
        )
        self.chat_scrollbar = tk.Scrollbar(
            chat_area_wrap,
            orient=tk.VERTICAL,
            command=self.chat_canvas.yview,
        )
        self.chat_canvas.configure(yscrollcommand=self.chat_scrollbar.set)

        self.chat_scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
        self.chat_canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        self.messages_frame = tk.Frame(self.chat_canvas, bg=Theme.BG_APP)
        self.messages_window_id = self.chat_canvas.create_window(
            (0, 0), window=self.messages_frame, anchor=tk.NW
        )

        self.messages_frame.bind(
            "<Configure>",
            lambda _e: self.chat_canvas.configure(
                scrollregion=self.chat_canvas.bbox("all")
            ),
        )
        self.chat_canvas.bind("<Configure>", self._on_chat_canvas_configure)
        self._bind_mousewheel(self.chat_canvas)

        tk.Frame(right_col, bg=Theme.BORDER, height=1).pack(fill=tk.X)

        # Private-recipient chip + typing indicator bar above composer
        self.composer_top_bar = tk.Frame(right_col, bg=Theme.BG_SURFACE, padx=18)
        self.dm_chip_frame = tk.Frame(
            self.composer_top_bar,
            bg=Theme.PRIVATE_LIGHT,
            highlightbackground=Theme.PRIVATE_BORDER,
            highlightthickness=1,
            padx=10,
            pady=3,
        )
        self.dm_chip_label = tk.Label(
            self.dm_chip_frame,
            text="",
            bg=Theme.PRIVATE_LIGHT,
            fg=Theme.PRIVATE_TEXT,
            font=(Theme.FONT_FAMILY, 8, "bold"),
        )
        self.dm_chip_label.pack(side=tk.LEFT)
        tk.Button(
            self.dm_chip_frame,
            text="✕",
            command=self._clear_private_recipient,
            bg=Theme.PRIVATE_LIGHT,
            fg=Theme.PRIVATE_TEXT,
            activebackground=Theme.PRIVATE_BORDER,
            activeforeground=Theme.PRIVATE_TEXT,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 8, "bold"),
            padx=4,
            pady=0,
            cursor="hand2",
        ).pack(side=tk.LEFT, padx=(6, 0))

        self.typing_label = tk.Label(
            self.composer_top_bar,
            text="",
            bg=Theme.BG_SURFACE,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 8, "italic"),
        )

        # Bottom Message Composer
        self.composer_frame = tk.Frame(right_col, bg=Theme.BG_SURFACE, padx=18, pady=14)
        self.composer_frame.pack(fill=tk.X)
        composer = self.composer_frame
        composer.pack(fill=tk.X)

        input_border = tk.Frame(composer, bg=Theme.BORDER, padx=1, pady=1)
        input_border.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 12))

        self.message_entry = tk.Entry(
            input_border,
            bg="#F8FAFC",
            fg=Theme.TEXT_DARK,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 10),
            insertbackground=Theme.PRIMARY,
        )
        self.message_entry.pack(fill=tk.X, ipady=9, padx=10)
        self._set_entry_placeholder()

        self.message_entry.bind(
            "<FocusIn>",
            lambda _e: self._on_message_focus_in(input_border),
        )
        self.message_entry.bind(
            "<FocusOut>",
            lambda _e: self._on_message_focus_out(input_border),
        )
        self.message_entry.bind("<Return>", lambda _e: self._handle_send_click())
        self.message_entry.bind("<KeyRelease>", self._on_message_key_release)

        # Voice recording controls next to input box
        self.record_timer_label = tk.Label(
            composer,
            text="",
            bg=Theme.BG_SURFACE,
            fg=Theme.ERROR_RED,
            font=(Theme.FONT_FAMILY, 9, "bold"),
        )
        self.cancel_record_btn = tk.Button(
            composer,
            text="✕",
            command=self._cancel_voice_recording,
            bg="#FEE2E2",
            fg=Theme.ERROR_TEXT,
            activebackground="#FECACA",
            activeforeground=Theme.ERROR_TEXT,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 9, "bold"),
            padx=8,
            pady=8,
            cursor="hand2",
        )
        self.mic_btn = tk.Button(
            composer,
            text="🎤",
            command=self._toggle_voice_recording,
            bg=Theme.BG_SOFT_BLUE,
            fg=Theme.PRIMARY,
            activebackground=Theme.PRIMARY_LIGHT,
            activeforeground=Theme.PRIMARY,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 11),
            padx=12,
            pady=6,
            cursor="hand2" if VOICE_AVAILABLE else "arrow",
            state=tk.NORMAL if VOICE_AVAILABLE else tk.DISABLED,
        )
        self.mic_btn.pack(side=tk.LEFT, padx=(0, 6))
        if not VOICE_AVAILABLE:
            _attach_tooltip(self.mic_btn, VOICE_UNAVAILABLE_REASON)
        else:
            _attach_tooltip(self.mic_btn, "Record voice message (up to 10s)")

        self.attach_btn = tk.Button(
            composer,
            text="📎",
            command=self._handle_attach_file_click,
            bg=Theme.BG_SOFT_BLUE,
            fg=Theme.PRIMARY,
            activebackground=Theme.PRIMARY_LIGHT,
            activeforeground=Theme.PRIMARY,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 11),
            padx=11,
            pady=6,
            cursor="hand2",
        )
        self.attach_btn.pack(side=tk.LEFT, padx=(0, 8))
        _attach_tooltip(self.attach_btn, "Attach file (max 10 MB)")

        self.send_btn = tk.Button(
            composer,
            text="Send",
            command=self._handle_send_click,
            bg=Theme.PRIMARY,
            fg=Theme.TEXT_ON_BLUE,
            activebackground=Theme.PRIMARY_HOVER,
            activeforeground=Theme.TEXT_ON_BLUE,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 10, "bold"),
            padx=22,
            pady=8,
            cursor="hand2",
        )
        self.send_btn.pack(side=tk.RIGHT)

        # Populate initial user list and welcome notice
        self._update_online_users(self.client.online_users)
        self._add_system_notice(
            f"Connected to {self.client.room_name} as {self.client.username}.",
            current_timestamp(),
        )
        self.message_entry.focus_set()

    def _set_entry_placeholder(self) -> None:
        self._placeholder_active = True
        self.message_entry.delete(0, tk.END)
        self.message_entry.insert(0, self.PLACEHOLDER_TEXT)
        self.message_entry.configure(fg=Theme.TEXT_MUTED)

    def _on_message_focus_in(self, border_frame: tk.Frame) -> None:
        border_frame.configure(bg=Theme.PRIMARY)
        if self._placeholder_active:
            self.message_entry.delete(0, tk.END)
            self.message_entry.configure(fg=Theme.TEXT_DARK)
            self._placeholder_active = False

    def _on_message_focus_out(self, border_frame: tk.Frame) -> None:
        border_frame.configure(bg=Theme.BORDER)
        if not self.message_entry.get():
            self._set_entry_placeholder()

    def _bind_mousewheel(self, widget: tk.Widget) -> None:
        def on_mousewheel(event) -> None:
            if not self.chat_frame:
                return
            if event.num == 4:
                self.chat_canvas.yview_scroll(-1, "units")
            elif event.num == 5:
                self.chat_canvas.yview_scroll(1, "units")
            else:
                self.chat_canvas.yview_scroll(int(-1 * (event.delta / 120)), "units")

        self.root.bind_all("<MouseWheel>", on_mousewheel)
        self.root.bind_all("<Button-4>", on_mousewheel)
        self.root.bind_all("<Button-5>", on_mousewheel)

    def _on_chat_canvas_configure(self, event: tk.Event) -> None:
        self.chat_canvas.itemconfigure(self.messages_window_id, width=event.width)
        if abs(event.width - self._last_canvas_width) > 12:
            self._last_canvas_width = event.width
            if self._resize_after_id is not None:
                self.root.after_cancel(self._resize_after_id)
            self._resize_after_id = self.root.after(80, self._rerender_all_messages)

    def _rerender_all_messages(self) -> None:
        self._resize_after_id = None
        if not self.chat_frame:
            return
        for child in self.messages_frame.winfo_children():
            child.destroy()
        self._voice_widgets.clear()
        self._file_widgets.clear()
        for msg in self._messages:
            kind = msg.get("kind")
            if kind == "system":
                self._render_system_pill(
                    str(msg.get("text", "")),
                    str(msg.get("timestamp", "")),
                    is_history=bool(msg.get("is_history", False)),
                )
            elif kind == "history_divider":
                self._render_history_divider()
            elif kind == "voice":
                self._render_voice_bubble(
                    voice_id=str(msg.get("voice_id", "")),
                    sender=str(msg.get("sender", "")),
                    audio_b64=str(msg.get("audio", "")),
                    duration=float(msg.get("duration", 0.0)),
                    timestamp=str(msg.get("timestamp", "")),
                    is_private=bool(msg.get("is_private", False)),
                    recipient=str(msg.get("recipient", "")),
                )
            elif kind == "file":
                self._render_file_bubble(msg)
            else:
                self._render_message_bubble(
                    sender=str(msg.get("sender", "")),
                    text=str(msg.get("text", "")),
                    timestamp=str(msg.get("timestamp", "")),
                    is_private=bool(msg.get("is_private", False)),
                    recipient=str(msg.get("recipient", "")),
                    is_history=bool(msg.get("is_history", False)),
                )
        self._scroll_to_bottom()

    def _update_online_users(self, users: list[str]) -> None:
        if not self.chat_frame:
            return

        count = len(users)
        self.sidebar_count_label.configure(text=str(count))
        self.header_online_label.configure(
            text=f"{count} Online"
        )

        for child in self.users_inner.winfo_children():
            child.destroy()

        for user in users:
            is_self = user.lower() == self.client.username.lower()
            row_bg = Theme.BG_SOFT_BLUE if is_self else Theme.BG_SIDEBAR
            row = tk.Frame(self.users_inner, bg=row_bg, padx=10, pady=7)
            row.pack(fill=tk.X, pady=2)

            dot_lbl = tk.Label(
                row,
                text="●",
                bg=row_bg,
                fg=Theme.ONLINE_GREEN,
                font=(Theme.FONT_FAMILY, 9),
            )
            dot_lbl.pack(side=tk.LEFT, padx=(0, 8))

            display_name = f"{user} (You)" if is_self else user
            name_lbl = tk.Label(
                row,
                text=display_name,
                bg=row_bg,
                fg=Theme.TEXT_DARK,
                font=(Theme.FONT_FAMILY, 9, "bold" if is_self else "normal"),
                anchor=tk.W,
            )
            name_lbl.pack(side=tk.LEFT, fill=tk.X, expand=True)

            if not is_self:
                for w in (row, dot_lbl, name_lbl):
                    w.configure(cursor="hand2")
                    w.bind(
                        "<Double-Button-1>",
                        lambda _e, target=user: self._set_private_recipient(target),
                    )
                    w.bind(
                        "<Button-3>",
                        lambda e, target=user: self._show_user_context_menu(e, target),
                    )

        if self._private_recipient and not any(
            u.lower() == self._private_recipient.lower() for u in users
        ):
            offline_user = self._private_recipient
            self._clear_private_recipient()
            self._add_system_notice(
                f"{offline_user} went offline. Switched back to group chat.",
                current_timestamp(),
            )

    def _show_user_context_menu(self, event: tk.Event, target_user: str) -> None:
        menu = tk.Menu(self.root, tearoff=0)
        menu.add_command(
            label=f"Send private message to {target_user}",
            command=lambda: self._set_private_recipient(target_user),
        )
        try:
            menu.tk_popup(event.x_root, event.y_root)
        finally:
            menu.grab_release()

    def _set_private_recipient(self, target_user: str) -> None:
        if target_user.lower() == self.client.username.lower():
            return
        self._private_recipient = target_user
        self.dm_chip_label.configure(text=f"To: {target_user}")
        self._refresh_composer_top_bar()
        self.message_entry.focus_set()

    def _clear_private_recipient(self) -> None:
        self._private_recipient = None
        self._refresh_composer_top_bar()

    def _refresh_composer_top_bar(self) -> None:
        if not self.chat_frame or not hasattr(self, "composer_top_bar"):
            return

        has_dm = bool(self._private_recipient)
        names = list(self._typing_users.keys())

        if has_dm:
            self.dm_chip_frame.pack(side=tk.LEFT)
        else:
            self.dm_chip_frame.pack_forget()

        if names:
            if len(names) == 1:
                typing_text = f"{names[0]} is typing..."
            elif len(names) == 2:
                typing_text = f"{names[0]} and {names[1]} are typing..."
            else:
                typing_text = f"{', '.join(names[:-1])} and {names[-1]} are typing..."
            self.typing_label.configure(text=typing_text)
            self.typing_label.pack(side=tk.RIGHT if has_dm else tk.LEFT)
        else:
            self.typing_label.configure(text="")
            self.typing_label.pack_forget()

        if has_dm or names:
            if not self.composer_top_bar.winfo_ismapped():
                self.composer_top_bar.pack(
                    fill=tk.X, before=self.composer_frame, pady=(8, 0)
                )
        else:
            if self.composer_top_bar.winfo_ismapped():
                self.composer_top_bar.pack_forget()

    def _on_message_key_release(self, event: tk.Event) -> None:
        if self._placeholder_active or not self.client.is_connected:
            return
        if event.keysym in ("Return", "Shift_L", "Shift_R", "Control_L", "Control_R", "Alt_L", "Alt_R"):
            return
        if not self.message_entry.get().strip():
            return
        now = time.monotonic()
        if now - self._last_typing_sent >= 2.0:
            self._last_typing_sent = now
            self.client.send_typing(self._private_recipient)

    def _add_chat_message(self, sender: str, text: str, timestamp: str) -> None:
        if not self.chat_frame:
            return
        self._messages.append(
            {
                "kind": "chat",
                "sender": sender,
                "text": text,
                "timestamp": timestamp,
                "is_private": False,
                "recipient": "",
            }
        )
        self._render_message_bubble(sender, text, timestamp)
        self._scroll_to_bottom()

    def _add_private_message(
        self, sender: str, recipient: str, text: str, timestamp: str
    ) -> None:
        if not self.chat_frame:
            return
        self._messages.append(
            {
                "kind": "private",
                "sender": sender,
                "text": text,
                "timestamp": timestamp,
                "is_private": True,
                "recipient": recipient,
            }
        )
        self._render_message_bubble(
            sender, text, timestamp, is_private=True, recipient=recipient
        )
        self._scroll_to_bottom()

    def _add_voice_message(
        self,
        sender: str,
        audio_b64: str,
        duration: float,
        timestamp: str,
        recipient: str = "",
    ) -> None:
        if not self.chat_frame:
            return
        self._voice_seq += 1
        voice_id = f"voice_{self._voice_seq}"
        is_private = bool(recipient)
        self._messages.append(
            {
                "kind": "voice",
                "voice_id": voice_id,
                "sender": sender,
                "audio": audio_b64,
                "duration": duration,
                "timestamp": timestamp,
                "is_private": is_private,
                "recipient": recipient,
            }
        )
        self._render_voice_bubble(
            voice_id=voice_id,
            sender=sender,
            audio_b64=audio_b64,
            duration=duration,
            timestamp=timestamp,
            is_private=is_private,
            recipient=recipient,
        )
        self._scroll_to_bottom()

    def _render_voice_bubble(
        self,
        voice_id: str,
        sender: str,
        audio_b64: str,
        duration: float,
        timestamp: str,
        is_private: bool = False,
        recipient: str = "",
    ) -> None:
        is_self = sender.lower() == self.client.username.lower()
        row = tk.Frame(self.messages_frame, bg=Theme.BG_APP, padx=18, pady=5)
        row.pack(fill=tk.X)

        if is_private:
            bubble_bg = Theme.PRIVATE_PRIMARY if is_self else Theme.PRIVATE_LIGHT
            bubble_outline = "" if is_self else Theme.PRIVATE_BORDER
            text_fg = Theme.TEXT_ON_BLUE if is_self else Theme.TEXT_DARK
            meta_fg = "#EDE9FE" if is_self else Theme.PRIVATE_TEXT
            bar_bg = "#6D28D9" if is_self else "#DDD6FE"
            bar_fill = "#FFFFFF" if is_self else Theme.PRIVATE_PRIMARY
            btn_bg = "#FFFFFF" if is_self else Theme.PRIVATE_PRIMARY
            btn_fg = Theme.PRIVATE_PRIMARY if is_self else "#FFFFFF"
            meta_text = (
                f"Private • To {recipient}  •  {timestamp}"
                if is_self
                else f"Private • {sender}  •  {timestamp}"
            )
        else:
            bubble_bg = Theme.PRIMARY if is_self else Theme.BG_SURFACE
            bubble_outline = "" if is_self else Theme.BORDER
            text_fg = Theme.TEXT_ON_BLUE if is_self else Theme.TEXT_DARK
            meta_fg = "#DBEAFE" if is_self else Theme.PRIMARY
            bar_bg = "#1D4ED8" if is_self else "#E2E8F0"
            bar_fill = "#FFFFFF" if is_self else Theme.PRIMARY
            btn_bg = "#FFFFFF" if is_self else Theme.PRIMARY
            btn_fg = Theme.PRIMARY if is_self else "#FFFFFF"
            meta_text = f"You  •  {timestamp}" if is_self else f"{sender}  •  {timestamp}"

        bubble_w = 290
        bubble_h = 74
        bubble_canvas = tk.Canvas(
            row,
            width=bubble_w + 4,
            height=bubble_h + 4,
            bg=Theme.BG_APP,
            highlightthickness=0,
        )
        bubble_canvas.pack(side=tk.RIGHT if is_self else tk.LEFT)

        _draw_rounded_rect(
            bubble_canvas,
            2,
            2,
            bubble_w + 2,
            bubble_h + 2,
            radius=14,
            fill=bubble_bg,
            outline=bubble_outline,
            width=1,
        )

        inner = tk.Frame(bubble_canvas, bg=bubble_bg)
        bubble_canvas.create_window(14, 10, window=inner, anchor=tk.NW, width=bubble_w - 24)

        tk.Label(
            inner,
            text=meta_text,
            bg=bubble_bg,
            fg=meta_fg,
            font=self._meta_font if is_self else self._sender_font,
            anchor=tk.W,
        ).pack(fill=tk.X, pady=(0, 6))

        controls = tk.Frame(inner, bg=bubble_bg)
        controls.pack(fill=tk.X)

        is_this_playing = self._playing_voice_id == voice_id
        play_btn = tk.Button(
            controls,
            text="■ Stop" if is_this_playing else "▶ Play",
            command=lambda vid=voice_id, b64=audio_b64, dur=duration: self._toggle_voice_playback(
                vid, b64, dur
            ),
            bg=btn_bg,
            fg=btn_fg,
            activebackground=btn_bg,
            activeforeground=btn_fg,
            relief=tk.FLAT,
            font=(Theme.FONT_FAMILY, 8, "bold"),
            padx=9,
            pady=3,
            cursor="hand2",
        )
        play_btn.pack(side=tk.LEFT, padx=(0, 8))

        prog_canvas = tk.Canvas(
            controls, width=130, height=10, bg=bar_bg, highlightthickness=0
        )
        prog_canvas.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 8))
        prog_rect = prog_canvas.create_rectangle(0, 0, 0, 10, fill=bar_fill, outline="")

        dur_text = f"0:{int(round(duration)):02d}"
        dur_lbl = tk.Label(
            controls,
            text=dur_text,
            bg=bubble_bg,
            fg=text_fg,
            font=(Theme.FONT_FAMILY, 8, "bold"),
        )
        dur_lbl.pack(side=tk.RIGHT)

        self._voice_widgets[voice_id] = {
            "play_btn": play_btn,
            "prog_canvas": prog_canvas,
            "prog_rect": prog_rect,
            "dur_lbl": dur_lbl,
            "duration": duration,
        }

    def _add_file_message(
        self,
        transfer_id: str,
        sender: str,
        filename: str,
        size: int,
        timestamp: str,
        recipient: str = "",
        status: str = "receiving",
    ) -> None:
        if not self.chat_frame:
            return
        entry: dict[str, object] = {
            "kind": "file",
            "transfer_id": transfer_id,
            "sender": sender,
            "filename": filename,
            "size": size,
            "timestamp": timestamp,
            "is_private": bool(recipient),
            "recipient": recipient,
            "status": status,
            "progress": 0.0,
            "status_text": "Uploading 0%" if status == "uploading" else "Receiving 0%",
        }
        self._messages.append(entry)
        self._render_file_bubble(entry)
        self._scroll_to_bottom()

    def _render_file_bubble(self, entry: dict[str, object]) -> None:
        tid = str(entry["transfer_id"])
        sender = str(entry["sender"])
        filename = str(entry["filename"])
        size = int(entry["size"])  # type: ignore[arg-type]
        timestamp = str(entry["timestamp"])
        is_private = bool(entry.get("is_private", False))
        recipient = str(entry.get("recipient", ""))
        status = str(entry.get("status", "receiving"))
        progress = float(entry.get("progress", 0.0))  # type: ignore[arg-type]
        status_text = str(entry.get("status_text", ""))

        is_self = sender.lower() == self.client.username.lower()
        row = tk.Frame(self.messages_frame, bg=Theme.BG_APP, padx=18, pady=5)
        row.pack(fill=tk.X)

        if is_private:
            bubble_bg = Theme.PRIVATE_PRIMARY if is_self else Theme.PRIVATE_LIGHT
            bubble_outline = "" if is_self else Theme.PRIVATE_BORDER
            text_fg = Theme.TEXT_ON_BLUE if is_self else Theme.TEXT_DARK
            meta_fg = "#EDE9FE" if is_self else Theme.PRIVATE_TEXT
            bar_bg = "#6D28D9" if is_self else "#DDD6FE"
            bar_fill = "#FFFFFF" if is_self else Theme.PRIVATE_PRIMARY
            meta_text = (
                f"Private • To {recipient}  •  {timestamp}"
                if is_self
                else f"Private • {sender}  •  {timestamp}"
            )
        else:
            bubble_bg = Theme.PRIMARY if is_self else Theme.BG_SURFACE
            bubble_outline = "" if is_self else Theme.BORDER
            text_fg = Theme.TEXT_ON_BLUE if is_self else Theme.TEXT_DARK
            meta_fg = "#DBEAFE" if is_self else Theme.PRIMARY
            bar_bg = "#1D4ED8" if is_self else "#E2E8F0"
            bar_fill = "#FFFFFF" if is_self else Theme.PRIMARY
            meta_text = f"You  •  {timestamp}" if is_self else f"{sender}  •  {timestamp}"

        bubble_w = 320
        bubble_h = 104 if not is_self else 82
        bubble_canvas = tk.Canvas(
            row,
            width=bubble_w + 4,
            height=bubble_h + 4,
            bg=Theme.BG_APP,
            highlightthickness=0,
        )
        bubble_canvas.pack(side=tk.RIGHT if is_self else tk.LEFT)

        _draw_rounded_rect(
            bubble_canvas,
            2,
            2,
            bubble_w + 2,
            bubble_h + 2,
            radius=14,
            fill=bubble_bg,
            outline=bubble_outline,
            width=1,
        )

        inner = tk.Frame(bubble_canvas, bg=bubble_bg)
        bubble_canvas.create_window(14, 10, window=inner, anchor=tk.NW, width=bubble_w - 24)

        tk.Label(
            inner,
            text=meta_text,
            bg=bubble_bg,
            fg=meta_fg,
            font=self._meta_font if is_self else self._sender_font,
            anchor=tk.W,
        ).pack(fill=tk.X)

        display_name = filename if len(filename) <= 30 else filename[:27] + "..."
        tk.Label(
            inner,
            text=f"📄 {display_name}  ({format_file_size(size)})",
            bg=bubble_bg,
            fg=text_fg,
            font=(Theme.FONT_FAMILY, 9, "bold"),
            anchor=tk.W,
        ).pack(fill=tk.X, pady=(3, 4))

        prog_canvas = tk.Canvas(
            inner, width=bubble_w - 28, height=7, bg=bar_bg, highlightthickness=0
        )
        prog_canvas.pack(fill=tk.X, pady=(0, 4))
        prog_w = int((bubble_w - 28) * max(0.0, min(1.0, progress)))
        prog_rect = prog_canvas.create_rectangle(0, 0, prog_w, 7, fill=bar_fill, outline="")

        bottom_row = tk.Frame(inner, bg=bubble_bg)
        bottom_row.pack(fill=tk.X)

        status_lbl = tk.Label(
            bottom_row,
            text=status_text,
            bg=bubble_bg,
            fg=meta_fg if is_self else Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 8),
            anchor=tk.W,
        )
        status_lbl.pack(side=tk.LEFT, fill=tk.X, expand=True)

        save_btn = None
        decline_btn = None
        if not is_self:
            can_act = status == "ready"
            decline_btn = tk.Button(
                bottom_row,
                text="Decline",
                command=lambda t=tid: self._handle_decline_file(t),
                bg="#FEE2E2",
                fg=Theme.ERROR_TEXT,
                relief=tk.FLAT,
                font=(Theme.FONT_FAMILY, 8, "bold"),
                padx=8,
                pady=2,
                cursor="hand2" if status in ("receiving", "ready") else "arrow",
                state=tk.NORMAL if status in ("receiving", "ready") else tk.DISABLED,
            )
            decline_btn.pack(side=tk.RIGHT, padx=(6, 0))

            save_btn = tk.Button(
                bottom_row,
                text="Save As",
                command=lambda t=tid, fn=filename: self._handle_save_file(t, fn),
                bg=Theme.PRIMARY,
                fg="#FFFFFF",
                relief=tk.FLAT,
                font=(Theme.FONT_FAMILY, 8, "bold"),
                padx=10,
                pady=2,
                cursor="hand2" if can_act else "arrow",
                state=tk.NORMAL if can_act else tk.DISABLED,
            )
            save_btn.pack(side=tk.RIGHT)

        self._file_widgets[tid] = {
            "entry": entry,
            "prog_canvas": prog_canvas,
            "prog_rect": prog_rect,
            "status_lbl": status_lbl,
            "save_btn": save_btn,
            "decline_btn": decline_btn,
        }

    def _update_file_bubble_state(
        self,
        transfer_id: str,
        progress: float | None = None,
        status: str | None = None,
        status_text: str | None = None,
    ) -> None:
        widgets = self._file_widgets.get(transfer_id)
        if not widgets:
            return
        entry: dict[str, object] = widgets["entry"]  # type: ignore[assignment]
        if progress is not None:
            entry["progress"] = progress
            canvas = widgets["prog_canvas"]
            rect = widgets["prog_rect"]
            w = max(292, canvas.winfo_width())  # type: ignore[union-attr]
            canvas.coords(rect, 0, 0, int(w * max(0.0, min(1.0, progress))), 7)  # type: ignore[union-attr]
        if status is not None:
            entry["status"] = status
        if status_text is not None:
            entry["status_text"] = status_text
            widgets["status_lbl"].configure(text=status_text)  # type: ignore[union-attr]

        save_btn = widgets.get("save_btn")
        decline_btn = widgets.get("decline_btn")
        cur_status = str(entry.get("status", ""))
        if save_btn is not None:
            save_btn.configure(state=tk.NORMAL if cur_status == "ready" else tk.DISABLED)  # type: ignore[union-attr]
        if decline_btn is not None:
            decline_btn.configure(  # type: ignore[union-attr]
                state=tk.NORMAL if cur_status in ("receiving", "ready") else tk.DISABLED
            )

    def _add_system_notice(
        self, text: str, timestamp: str, is_history: bool = False
    ) -> None:
        if not self.chat_frame:
            return
        self._messages.append(
            {
                "kind": "system",
                "sender": "",
                "text": text,
                "timestamp": timestamp,
                "is_history": is_history,
            }
        )
        self._render_system_pill(text, timestamp, is_history=is_history)
        self._scroll_to_bottom()

    def _add_history_replay(self, items: list[dict]) -> None:
        if not self.chat_frame or not items:
            return
        for item in items:
            itype = str(item.get("type", "chat_message"))
            sender = str(item.get("sender", "System"))
            text = str(item.get("text", ""))
            ts = str(item.get("timestamp", ""))
            if itype == "system_notice":
                self._add_system_notice(text, ts, is_history=True)
            else:
                self._messages.append(
                    {
                        "kind": "chat",
                        "sender": sender,
                        "text": text,
                        "timestamp": ts,
                        "is_private": False,
                        "recipient": "",
                        "is_history": True,
                    }
                )
                self._render_message_bubble(
                    sender=sender, text=text, timestamp=ts, is_history=True
                )
        self._messages.append({"kind": "history_divider"})
        self._render_history_divider()
        self._scroll_to_bottom()

    def _render_history_divider(self) -> None:
        row = tk.Frame(self.messages_frame, bg=Theme.BG_APP, pady=6, padx=18)
        row.pack(fill=tk.X)
        tk.Label(
            row,
            text="--- earlier messages ---",
            bg=Theme.BG_APP,
            fg=Theme.TEXT_MUTED,
            font=(Theme.FONT_FAMILY, 8, "italic"),
        ).pack(anchor=tk.CENTER)

    def _render_system_pill(
        self, text: str, timestamp: str, is_history: bool = False
    ) -> None:
        row = tk.Frame(self.messages_frame, bg=Theme.BG_APP, pady=4 if is_history else 5, padx=16)
        row.pack(fill=tk.X)

        label_text = f"{text}  •  {timestamp}" if timestamp else text
        pill = tk.Label(
            row,
            text=label_text,
            bg="#EDF2F7" if is_history else Theme.BG_SYSTEM_PILL,
            fg="#94A3B8" if is_history else Theme.TEXT_MUTED,
            font=self._sys_font,
            padx=12,
            pady=3 if is_history else 4,
        )
        pill.pack(anchor=tk.CENTER)

    def _wrap_text(self, text: str, max_width: int) -> tuple[str, int, int]:
        """Word-wrap text to fit `max_width` pixels and return (wrapped, width, height)."""
        lines: list[str] = []
        for paragraph in text.splitlines() or [""]:
            if not paragraph:
                lines.append("")
                continue
            words = paragraph.split(" ")
            current_line = ""
            for word in words:
                candidate = word if not current_line else f"{current_line} {word}"
                if self._msg_font.measure(candidate) <= max_width:
                    current_line = candidate
                else:
                    if current_line:
                        lines.append(current_line)
                        current_line = ""
                    # Break extra-long single tokens that exceed max_width
                    while self._msg_font.measure(word) > max_width and len(word) > 1:
                        cut = len(word) - 1
                        while cut > 1 and self._msg_font.measure(word[:cut]) > max_width:
                            cut -= 1
                        lines.append(word[:cut])
                        word = word[cut:]
                    current_line = word
            if current_line:
                lines.append(current_line)

        wrapped = "\n".join(lines)
        measured_width = max((self._msg_font.measure(line) for line in lines), default=20)
        line_height = self._msg_font.metrics("linespace")
        total_height = max(1, len(lines)) * line_height
        return wrapped, measured_width, total_height

    def _render_message_bubble(
        self,
        sender: str,
        text: str,
        timestamp: str,
        is_private: bool = False,
        recipient: str = "",
        is_history: bool = False,
    ) -> None:
        is_self = (not is_history) and sender.lower() == self.client.username.lower()

        row = tk.Frame(self.messages_frame, bg=Theme.BG_APP, padx=18, pady=5)
        row.pack(fill=tk.X)

        canvas_width = self.chat_canvas.winfo_width()
        if canvas_width <= 1:
            canvas_width = 660
        max_bubble_text_w = max(200, int(canvas_width * 0.60))

        wrapped_text, text_w, text_h = self._wrap_text(text, max_bubble_text_w)

        pad_x = 14
        pad_y = 10
        header_h = 18
        if is_private:
            if is_self:
                meta_text = f"Private • To {recipient}  •  {timestamp}"
            else:
                meta_text = f"Private • {sender}  •  {timestamp}"
        elif is_history:
            meta_text = f"{sender}  •  {timestamp}"
        else:
            meta_text = f"You  •  {timestamp}" if is_self else f"{sender}  •  {timestamp}"
        meta_w = self._sender_font.measure(meta_text) + 4

        bubble_w = max(text_w, meta_w) + pad_x * 2
        bubble_h = text_h + header_h + pad_y * 2 + 2

        if is_history:
            bubble_bg = "#EDF2F7"
            bubble_outline = Theme.BORDER
            text_fg = Theme.TEXT_MUTED
            meta_fg = "#64748B"
        elif is_private:
            bubble_bg = Theme.PRIVATE_PRIMARY if is_self else Theme.PRIVATE_LIGHT
            bubble_outline = "" if is_self else Theme.PRIVATE_BORDER
            text_fg = Theme.TEXT_ON_BLUE if is_self else Theme.TEXT_DARK
            meta_fg = "#EDE9FE" if is_self else Theme.PRIVATE_TEXT
        else:
            bubble_bg = Theme.PRIMARY if is_self else Theme.BG_SURFACE
            bubble_outline = "" if is_self else Theme.BORDER
            text_fg = Theme.TEXT_ON_BLUE if is_self else Theme.TEXT_DARK
            meta_fg = "#DBEAFE" if is_self else Theme.PRIMARY

        bubble_canvas = tk.Canvas(
            row,
            width=bubble_w + 4,
            height=bubble_h + 4,
            bg=Theme.BG_APP,
            highlightthickness=0,
        )
        bubble_canvas.pack(side=tk.RIGHT if is_self else tk.LEFT)

        _draw_rounded_rect(
            bubble_canvas,
            2,
            2,
            bubble_w + 2,
            bubble_h + 2,
            radius=14,
            fill=bubble_bg,
            outline=bubble_outline,
            width=1,
        )

        # Sender + Timestamp header inside bubble
        bubble_canvas.create_text(
            2 + pad_x,
            2 + pad_y,
            text=meta_text,
            anchor=tk.NW,
            fill=meta_fg,
            font=self._sender_font if not is_self else self._meta_font,
        )

        # Message body
        bubble_canvas.create_text(
            2 + pad_x,
            2 + pad_y + header_h,
            text=wrapped_text,
            anchor=tk.NW,
            fill=text_fg,
            font=self._msg_font,
        )

    def _scroll_to_bottom(self) -> None:
        self.chat_canvas.update_idletasks()
        self.chat_canvas.yview_moveto(1.0)

    def _handle_send_click(self) -> None:
        if self._placeholder_active:
            return

        raw_text = self.message_entry.get()
        if not raw_text.strip():
            return

        if self._private_recipient:
            ok, err = self.client.send_private_message(self._private_recipient, raw_text)
        else:
            ok, err = self.client.send_message(raw_text)
        if ok:
            self.message_entry.delete(0, tk.END)
        else:
            messagebox.showwarning("Message Not Sent", err, parent=self.root)

    def _handle_attach_file_click(self) -> None:
        if not self.client.is_connected:
            return
        filepath = filedialog.askopenfilename(
            title="Select File to Share (Max 10 MB)",
            parent=self.root,
        )
        if not filepath:
            return

        path = Path(filepath)
        ok_name, clean_name = sanitize_filename(path.name)
        if not ok_name:
            messagebox.showerror("File Not Allowed", clean_name, parent=self.root)
            return

        try:
            size = path.stat().st_size
        except OSError as exc:
            messagebox.showerror("File Error", f"Cannot access file: {exc}", parent=self.root)
            return

        if size > MAX_FILE_SIZE:
            messagebox.showerror(
                "File Too Large",
                f"Maximum allowed file size is {format_file_size(MAX_FILE_SIZE)}.",
                parent=self.root,
            )
            return

        tid = uuid.uuid4().hex
        recipient = self._private_recipient or ""
        self._add_file_message(
            transfer_id=tid,
            sender=self.client.username,
            filename=clean_name,
            size=size,
            timestamp=current_timestamp(),
            recipient=recipient,
            status="uploading",
        )

        def on_progress(transfer_id: str, sent: int, total: int) -> None:
            self.client.event_queue.put(
                {
                    "type": "upload_progress",
                    "transfer_id": transfer_id,
                    "sent": sent,
                    "size": total,
                }
            )

        def worker() -> None:
            ok, err, used_tid = self.client.send_file(
                filepath=path,
                recipient=recipient or None,
                on_progress=on_progress,
                transfer_id=tid,
            )
            self.client.event_queue.put(
                {
                    "type": "upload_finished",
                    "transfer_id": used_tid,
                    "ok": ok,
                    "error": err,
                }
            )

        threading.Thread(target=worker, daemon=True).start()

    def _handle_save_file(self, transfer_id: str, filename: str) -> None:
        dest = filedialog.asksaveasfilename(
            title="Save Shared File As",
            initialfile=filename,
            parent=self.root,
        )
        if not dest:
            return
        ok, msg = self.client.save_received_file(transfer_id, dest)
        if ok:
            self._update_file_bubble_state(
                transfer_id, progress=1.0, status="saved", status_text="Saved • SHA-256 OK"
            )
            messagebox.showinfo("File Saved", msg, parent=self.root)
        else:
            self._update_file_bubble_state(
                transfer_id, status="corrupted", status_text="Verification failed"
            )
            messagebox.showerror("File Verification Failed", msg, parent=self.root)

    def _handle_decline_file(self, transfer_id: str) -> None:
        self.client.decline_received_file(transfer_id)
        self._update_file_bubble_state(
            transfer_id, progress=0.0, status="declined", status_text="Declined"
        )

    def _handle_disconnect_click(self) -> None:
        self._stop_voice_playback()
        self._cancel_voice_recording(silent=True)
        self.client.disconnect(notify_server=True)
        self._show_login_screen("Disconnected from server.", is_error=False)

    # ------------------------------------------------------------------
    # Voice Recording & Playback (Phase 3)
    # ------------------------------------------------------------------

    def _toggle_voice_recording(self) -> None:
        if not VOICE_AVAILABLE:
            messagebox.showinfo("Voice Unavailable", VOICE_UNAVAILABLE_REASON, parent=self.root)
            return
        if self._is_recording:
            self._stop_and_send_voice_recording()
        else:
            self._start_voice_recording()

    def _start_voice_recording(self) -> None:
        if self._is_recording or not VOICE_AVAILABLE or sd is None or np is None:
            return
        self._stop_voice_playback()

        self._is_recording = True
        self._recording_cancelled = False
        self._record_stop_event.clear()
        self._record_started_at = time.monotonic()

        self.mic_btn.configure(text="⏹", bg=Theme.ERROR_RED, fg="#FFFFFF", activebackground=Theme.ERROR_TEXT)
        self.record_timer_label.configure(text="Recording 0:00 / 0:10")
        self.record_timer_label.pack(side=tk.LEFT, padx=(0, 6), before=self.mic_btn)
        self.cancel_record_btn.pack(side=tk.LEFT, padx=(0, 6), before=self.mic_btn)

        recipient = self._private_recipient

        def worker() -> None:
            chunks: list[bytes] = []
            try:
                def callback(indata, _frames, _time_info, _status) -> None:
                    if not self._record_stop_event.is_set():
                        chunks.append(bytes(indata))

                with sd.InputStream(
                    samplerate=VOICE_SAMPLE_RATE,
                    channels=1,
                    dtype="int16",
                    callback=callback,
                ):
                    while not self._record_stop_event.wait(timeout=0.05):
                        if time.monotonic() - self._record_started_at >= MAX_VOICE_DURATION:
                            self._record_stop_event.set()
                            break
            except Exception as exc:
                self.root.after(0, lambda err=str(exc): self._on_recording_error(err))
                return

            pcm_bytes = b"".join(chunks)
            self.root.after(
                0,
                lambda raw=pcm_bytes, target=recipient: self._finish_voice_recording(raw, target),
            )

        self._record_thread = threading.Thread(target=worker, daemon=True)
        self._record_thread.start()
        self._update_recording_timer()

    def _update_recording_timer(self) -> None:
        if not self._is_recording or not self.chat_frame:
            return
        elapsed = min(MAX_VOICE_DURATION, time.monotonic() - self._record_started_at)
        self.record_timer_label.configure(text=f"Recording 0:{int(elapsed):02d} / 0:10")
        self._record_timer_id = self.root.after(100, self._update_recording_timer)

    def _stop_and_send_voice_recording(self) -> None:
        if not self._is_recording:
            return
        self._record_stop_event.set()

    def _cancel_voice_recording(self, silent: bool = False) -> None:
        if not self._is_recording:
            return
        self._recording_cancelled = True
        self._record_stop_event.set()
        if not silent:
            self._reset_recording_ui()

    def _reset_recording_ui(self) -> None:
        self._is_recording = False
        if self._record_timer_id is not None:
            self.root.after_cancel(self._record_timer_id)
            self._record_timer_id = None
        if hasattr(self, "mic_btn") and self.chat_frame:
            self.mic_btn.configure(
                text="🎤",
                bg=Theme.BG_SOFT_BLUE,
                fg=Theme.PRIMARY,
                activebackground=Theme.PRIMARY_LIGHT,
                activeforeground=Theme.PRIMARY,
            )
            self.record_timer_label.pack_forget()
            self.cancel_record_btn.pack_forget()

    def _on_recording_error(self, error_text: str) -> None:
        self._reset_recording_ui()
        if self.chat_frame:
            messagebox.showwarning(
                "Microphone Unavailable",
                f"Could not record audio: {error_text}",
                parent=self.root,
            )

    def _finish_voice_recording(self, pcm_bytes: bytes, recipient: str | None) -> None:
        cancelled = self._recording_cancelled
        self._reset_recording_ui()
        if cancelled or not self.client.is_connected:
            return

        audio_b64, duration = pcm_to_wav_base64(pcm_bytes, VOICE_SAMPLE_RATE)
        if duration < MIN_VOICE_DURATION:
            messagebox.showinfo(
                "Recording Too Short",
                f"Voice messages must be at least {MIN_VOICE_DURATION} seconds.",
                parent=self.root,
            )
            return

        ok, err = self.client.send_voice_message(
            audio_b64=audio_b64,
            duration=duration,
            sample_rate=VOICE_SAMPLE_RATE,
            recipient=recipient,
        )
        if not ok:
            messagebox.showwarning("Voice Message Not Sent", err, parent=self.root)

    def _toggle_voice_playback(self, voice_id: str, audio_b64: str, duration: float) -> None:
        if not VOICE_AVAILABLE or sd is None or np is None:
            messagebox.showinfo("Playback Unavailable", VOICE_UNAVAILABLE_REASON, parent=self.root)
            return

        if self._playing_voice_id == voice_id:
            self._stop_voice_playback()
            return

        self._stop_voice_playback()
        self._playing_voice_id = voice_id
        self._playback_stop_event.clear()

        widgets = self._voice_widgets.get(voice_id)
        if widgets:
            widgets["play_btn"].configure(text="■ Stop")  # type: ignore[union-attr]

        def worker() -> None:
            try:
                pcm_bytes, rate, actual_dur = wav_base64_to_pcm(audio_b64)
                samples = np.frombuffer(pcm_bytes, dtype=np.int16)
                chunk_size = max(1, rate // 20)  # 50 ms chunks for smooth progress bar
                total = len(samples)
                with sd.OutputStream(samplerate=rate, channels=1, dtype="int16") as stream:
                    idx = 0
                    while idx < total and not self._playback_stop_event.is_set():
                        end = min(total, idx + chunk_size)
                        stream.write(samples[idx:end].reshape(-1, 1))
                        idx = end
                        progress = idx / float(total) if total else 1.0
                        self.root.after(
                            0,
                            lambda vid=voice_id, p=progress: self._update_voice_progress(vid, p),
                        )
            except Exception as exc:
                self.root.after(
                    0,
                    lambda err=str(exc): messagebox.showwarning(
                        "Audio Playback Error",
                        f"Could not play audio: {err}",
                        parent=self.root,
                    ),
                )
            finally:
                self.root.after(0, lambda vid=voice_id: self._on_playback_finished(vid))

        self._playback_thread = threading.Thread(target=worker, daemon=True)
        self._playback_thread.start()

    def _update_voice_progress(self, voice_id: str, progress: float) -> None:
        widgets = self._voice_widgets.get(voice_id)
        if not widgets or self._playing_voice_id != voice_id:
            return
        canvas = widgets["prog_canvas"]
        rect = widgets["prog_rect"]
        width = max(130, canvas.winfo_width())  # type: ignore[union-attr]
        canvas.coords(rect, 0, 0, int(width * max(0.0, min(1.0, progress))), 10)  # type: ignore[union-attr]

    def _on_playback_finished(self, voice_id: str) -> None:
        if self._playing_voice_id == voice_id:
            self._playing_voice_id = None
        widgets = self._voice_widgets.get(voice_id)
        if widgets:
            widgets["play_btn"].configure(text="▶ Play")  # type: ignore[union-attr]
            canvas = widgets["prog_canvas"]
            rect = widgets["prog_rect"]
            canvas.coords(rect, 0, 0, 0, 10)  # type: ignore[union-attr]

    def _stop_voice_playback(self) -> None:
        prev_id = self._playing_voice_id
        self._playback_stop_event.set()
        self._playing_voice_id = None
        if prev_id:
            widgets = self._voice_widgets.get(prev_id)
            if widgets:
                widgets["play_btn"].configure(text="▶ Play")  # type: ignore[union-attr]
                widgets["prog_canvas"].coords(widgets["prog_rect"], 0, 0, 0, 10)  # type: ignore[union-attr]

    # ------------------------------------------------------------------
    # Event Polling & Lifecycle
    # ------------------------------------------------------------------

    def _poll_client_events(self) -> None:
        try:
            while True:
                event = self.client.event_queue.get_nowait()
                etype = event.get("type")
                if etype == "chat_message":
                    sender = event.get("sender", "Unknown")
                    self._clear_typing_for(sender)
                    self._add_chat_message(
                        sender=sender,
                        text=event.get("text", ""),
                        timestamp=event.get("timestamp", ""),
                    )
                    self._maybe_play_notification(sender=sender, is_private=False)
                elif etype == "private_message":
                    sender = event.get("sender", "Unknown")
                    self._clear_typing_for(sender)
                    self._add_private_message(
                        sender=sender,
                        recipient=event.get("recipient", ""),
                        text=event.get("text", ""),
                        timestamp=event.get("timestamp", ""),
                    )
                    self._maybe_play_notification(sender=sender, is_private=True)
                elif etype == "typing":
                    sender = str(event.get("sender", ""))
                    if sender and sender.lower() != self.client.username.lower():
                        self._typing_users[sender] = time.monotonic() + 3.0
                        self._refresh_composer_top_bar()
                elif etype == "voice_message":
                    sender = str(event.get("sender", "Unknown"))
                    recipient = str(event.get("recipient") or "")
                    self._clear_typing_for(sender)
                    self._add_voice_message(
                        sender=sender,
                        audio_b64=str(event.get("audio", "")),
                        duration=float(event.get("duration", 0.0)),
                        timestamp=str(event.get("timestamp", "")),
                        recipient=recipient,
                    )
                    self._maybe_play_notification(sender=sender, is_private=bool(recipient))
                elif etype == "file_offer":
                    sender = str(event.get("sender", "Unknown"))
                    recipient = str(event.get("recipient") or "")
                    self._clear_typing_for(sender)
                    self._add_file_message(
                        transfer_id=str(event.get("transfer_id", "")),
                        sender=sender,
                        filename=str(event.get("filename", "file")),
                        size=int(event.get("size", 0)),
                        timestamp=str(event.get("timestamp", "")),
                        recipient=recipient,
                        status="receiving",
                    )
                    self._maybe_play_notification(sender=sender, is_private=bool(recipient))
                elif etype == "file_progress":
                    tid = str(event.get("transfer_id", ""))
                    rec = int(event.get("received", 0))
                    tot = int(event.get("size", 0))
                    pct = (rec / float(tot)) if tot > 0 else 1.0
                    self._update_file_bubble_state(
                        tid, progress=pct, status_text=f"Receiving {int(pct * 100)}%"
                    )
                elif etype == "file_complete":
                    tid = str(event.get("transfer_id", ""))
                    self._update_file_bubble_state(
                        tid, progress=1.0, status="ready", status_text="Ready to save"
                    )
                elif etype == "file_abort":
                    tid = str(event.get("transfer_id", ""))
                    reason = str(event.get("reason") or "Aborted")
                    self._update_file_bubble_state(
                        tid, progress=0.0, status="aborted", status_text=f"Aborted: {reason}"
                    )
                elif etype == "upload_progress":
                    tid = str(event.get("transfer_id", ""))
                    sent = int(event.get("sent", 0))
                    tot = int(event.get("size", 0))
                    pct = (sent / float(tot)) if tot > 0 else 1.0
                    self._update_file_bubble_state(
                        tid, progress=pct, status_text=f"Uploading {int(pct * 100)}%"
                    )
                elif etype == "upload_finished":
                    tid = str(event.get("transfer_id", ""))
                    if event.get("ok"):
                        self._update_file_bubble_state(
                            tid, progress=1.0, status="sent", status_text="Sent"
                        )
                    else:
                        err = str(event.get("error") or "Failed")
                        self._update_file_bubble_state(
                            tid, progress=0.0, status="aborted", status_text=f"Failed: {err}"
                        )
                        messagebox.showerror("File Upload Failed", err, parent=self.root)
                elif etype == "system_notice":
                    self._add_system_notice(
                        text=event.get("text", ""),
                        timestamp=event.get("timestamp", ""),
                    )
                elif etype == "history":
                    self._add_history_replay(event.get("messages", []))
                elif etype == "user_list":
                    self._update_online_users(event.get("users", []))
                elif etype == "error":
                    messagebox.showwarning(
                        "Server Notice",
                        event.get("message", "An error occurred."),
                        parent=self.root,
                    )
                elif etype == "disconnected":
                    reason = event.get("reason", "Disconnected from server.")
                    if self.chat_frame is not None:
                        messagebox.showerror(
                            "Connection Lost",
                            reason,
                            parent=self.root,
                        )
                        self._show_login_screen(reason, is_error=True)
        except queue.Empty:
            pass

        self._expire_typing_users()
        self.root.after(50, self._poll_client_events)

    def _clear_typing_for(self, sender: str) -> None:
        if sender in self._typing_users:
            self._typing_users.pop(sender, None)
            self._refresh_composer_top_bar()

    def _expire_typing_users(self) -> None:
        if not self._typing_users:
            return
        now = time.monotonic()
        expired = [u for u, exp in self._typing_users.items() if now >= exp]
        if expired:
            for u in expired:
                self._typing_users.pop(u, None)
            self._refresh_composer_top_bar()

    def _maybe_play_notification(self, sender: str, is_private: bool) -> None:
        """
        Play a short stdlib notification sound in a background thread when unmuted,
        throttled to at most once per second, and only when unfocused or private.
        """
        if self.mute_notifications_var.get():
            return
        if sender.lower() == self.client.username.lower():
            return

        is_focused = self.root.focus_displayof() is not None
        if is_focused and not is_private:
            return

        now = time.monotonic()
        if now - self._last_notification_sound < 1.0:
            return
        self._last_notification_sound = now

        def worker() -> None:
            if winsound is not None:
                try:
                    winsound.Beep(880, 110)
                    return
                except RuntimeError:
                    try:
                        winsound.MessageBeep(winsound.MB_OK)
                        return
                    except RuntimeError:
                        pass
            self.root.after(0, self.root.bell)

        threading.Thread(target=worker, daemon=True).start()

    def _clear_container(self) -> None:
        for widget in self.container.winfo_children():
            widget.destroy()

    def _on_window_close(self) -> None:
        self._stop_voice_playback()
        self._cancel_voice_recording(silent=True)
        self.client.disconnect(notify_server=True)
        self.root.destroy()

    def run(self) -> None:
        self.root.mainloop()


def main() -> None:
    app = ChatApplication()
    app.run()


if __name__ == "__main__":
    main()
