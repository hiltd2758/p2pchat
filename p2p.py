"""
=====================================================
  P2P Chat v2.0 - Ứng dụng chat ngang hàng
  Socket + Threading + Tkinter GUI
  [Tối ưu hóa xử lý lỗi, Timeout, Broadcast,
   Trạng thái kết nối thời gian thực]
=====================================================
"""

import socket
import threading
import struct
import tkinter as tk
from tkinter import scrolledtext, messagebox, ttk
import time
import ipaddress
import re
from enum import Enum


# ============ PHẦN 1: HẰNG SỐ & ENUM ============

MAX_MESSAGE_LENGTH = 10_000     # Giới hạn 10KB mỗi tin
CONNECT_TIMEOUT    = 5          # Giây chờ kết nối TCP
RECV_TIMEOUT       = None       # None = chờ mãi khi nhận (dùng thread riêng)
SEND_TIMEOUT       = 5          # Giây chờ khi gửi tin
HEARTBEAT_INTERVAL = 30         # Giây kiểm tra kết nối còn sống


class PeerStatus(Enum):
    """Trạng thái kết nối của một peer"""
    CONNECTING  = "⏳ Đang kết nối"
    CONNECTED   = "🟢 Đã kết nối"
    DISCONNECTED= "🔴 Đã ngắt"
    ERROR       = "❌ Lỗi"
    TIMEOUT     = "⏱ Timeout"


# ============ PHẦN 2: XỬ LÝ GIAO THỨC ============

def pack_message(text: str) -> bytes:
    """Đóng gói tin: [4 byte độ dài][nội dung UTF-8]"""
    data = text.encode("utf-8")
    return struct.pack(">I", len(data)) + data


def recv_exact(sock: socket.socket, n: int) -> bytes | None:
    """
    Nhận đúng n byte từ socket.
    Trả None nếu kết nối đóng hoặc lỗi.
    """
    buf = b""
    while len(buf) < n:
        try:
            chunk = sock.recv(n - len(buf))
        except socket.timeout:
            # Timeout khi nhận — bỏ qua, thử lại
            continue
        except (OSError, ConnectionResetError):
            return None
        if not chunk:
            return None
        buf += chunk
    return buf


def recv_message(sock: socket.socket) -> str | None:
    """
    Nhận một tin nhắn đã đóng gói.
    Xử lý đầy đủ: timeout, lỗi socket, lỗi decode, tin quá lớn.
    Trả None nếu kết nối đóng.
    """
    # Đọc header 4 byte (độ dài)
    header = recv_exact(sock, 4)
    if header is None:
        return None

    try:
        length = struct.unpack(">I", header)[0]
    except struct.error:
        return None

    # Chặn tin bất thường (tấn công bộ nhớ)
    if length == 0:
        return ""                          # tin rỗng hợp lệ
    if length > MAX_MESSAGE_LENGTH:
        return None                        # tin quá lớn → ngắt kết nối

    # Đọc nội dung
    data = recv_exact(sock, length)
    if data is None:
        return None

    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None                        # không decode được → bỏ qua


# ============ PHẦN 3: VALIDATE ĐẦU VÀO ============

def validate_ip(ip: str) -> tuple[bool, str]:
    """
    Kiểm tra địa chỉ IP hoặc hostname.
    Trả (hợp_lệ, thông_báo_lỗi).
    """
    if not ip or not ip.strip():
        return False, "Địa chỉ IP không được để trống"
    ip = ip.strip()
    try:
        ipaddress.ip_address(ip)
        return True, ""
    except ValueError:
        pass
    if ip == "localhost":
        return True, ""
    hostname_re = re.compile(
        r"^(?:[a-zA-Z0-9](?:[a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?\.)*"
        r"[a-zA-Z0-9](?:[a-zA-Z0-9\-]{0,61}[a-zA-Z0-9])?$"
    )
    if hostname_re.match(ip):
        return True, ""
    return False, f"'{ip}' không phải IP hợp lệ\nVí dụ: 192.168.1.5 | 127.0.0.1 | localhost"


def validate_port(port_str: str) -> tuple[bool, int, str]:
    """
    Kiểm tra chuỗi port.
    Trả (hợp_lệ, giá_trị_int, cảnh_báo_hoặc_lỗi).
    """
    try:
        port = int(port_str.strip())
    except (ValueError, AttributeError):
        return False, 0, f"Port phải là số nguyên (nhập: '{port_str}')"

    if port < 1 or port > 65535:
        return False, 0, f"Port phải từ 1–65535 (nhập: {port})"
    if port < 1024:
        return True, port, f"⚠️ Port {port} là port hệ thống, cần quyền admin"
    return True, port, ""


# ============ PHẦN 4: NODE MẠNG P2P ============

class PeerInfo:
    """Thông tin + trạng thái của một peer"""
    __slots__ = ("sock", "status", "connected_at", "messages_sent", "messages_recv")

    def __init__(self, sock: socket.socket):
        self.sock           = sock
        self.status         = PeerStatus.CONNECTING
        self.connected_at   = time.time()
        self.messages_sent  = 0
        self.messages_recv  = 0


class P2PNode:
    """
    Node P2P: vừa là Server lắng nghe kết nối đến,
    vừa là Client kết nối chủ động.
    Tối ưu hóa timeout và xử lý lỗi triệt để.
    """

    def __init__(self, port: int, on_message, on_status, on_peer_update):
        self.port            = port
        self.on_message      = on_message       # (peer_addr, msg)
        self.on_status       = on_status        # (msg, level)  level: info|warn|error
        self.on_peer_update  = on_peer_update   # (peer_addr, PeerStatus)

        self.peers: dict[str, PeerInfo] = {}
        self.lock    = threading.Lock()
        self.running = False

    # ── Server ────────────────────────────────────────

    def start_server(self):
        self.running = True
        threading.Thread(target=self._listen, daemon=True, name="p2p-server").start()

    def _listen(self):
        server = None
        try:
            server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind(("", self.port))
            server.listen(10)
            server.settimeout(1.0)   # timeout để kiểm tra self.running
            self.on_status(f"✅ Đang lắng nghe cổng {self.port}", "info")

            while self.running:
                try:
                    conn, addr = server.accept()
                except socket.timeout:
                    continue          # kiểm tra lại self.running
                except OSError:
                    break

                peer_addr = f"{addr[0]}:{addr[1]}"
                conn.settimeout(RECV_TIMEOUT)   # nhận tin không timeout (thread riêng)

                with self.lock:
                    info = PeerInfo(conn)
                    info.status = PeerStatus.CONNECTED
                    self.peers[peer_addr] = info

                self.on_status(f" {peer_addr} vừa kết nối tới", "info")
                self.on_peer_update(peer_addr, PeerStatus.CONNECTED)
                threading.Thread(
                    target=self._recv_loop,
                    args=(peer_addr,),
                    daemon=True,
                    name=f"recv-{peer_addr}"
                ).start()

        except OSError as e:
            if e.errno in (98, 10048):
                self.on_status(f"❌ Cổng {self.port} đã bị chiếm bởi ứng dụng khác", "error")
            elif e.errno == 13:
                self.on_status(f"❌ Cổng {self.port}: thiếu quyền (cần chạy Administrator)", "error")
            else:
                self.on_status(f"❌ Lỗi server: {e}", "error")
        finally:
            if server:
                try:
                    server.close()
                except OSError:
                    pass

    # ── Kết nối chủ động ──────────────────────────────

    def connect_peer(self, ip: str, port: int) -> bool:
        """
        Kết nối tới peer.
        Xử lý: ConnectionRefusedError, timeout, lỗi DNS, tự kết nối.
        """
        peer_addr = f"{ip}:{port}"

        with self.lock:
            if peer_addr in self.peers:
                self.on_status(f"⚠️ Đã kết nối với {peer_addr} rồi", "warn")
                return False

        # Chặn tự kết nối
        if port == self.port and ip in ("127.0.0.1", "localhost", "::1"):
            self.on_status("⚠️ Không thể tự kết nối với chính mình", "warn")
            return False

        # Đặt trạng thái đang kết nối
        self.on_peer_update(peer_addr, PeerStatus.CONNECTING)
        sock = None

        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(CONNECT_TIMEOUT)    # ← timeout kết nối TCP
            sock.connect((ip, port))
            sock.settimeout(RECV_TIMEOUT)       # ← sau khi kết nối: chờ nhận tin mãi

            with self.lock:
                info = PeerInfo(sock)
                info.status = PeerStatus.CONNECTED
                self.peers[peer_addr] = info

            self.on_status(f"✅ Đã kết nối tới {peer_addr}", "info")
            self.on_peer_update(peer_addr, PeerStatus.CONNECTED)

            threading.Thread(
                target=self._recv_loop,
                args=(peer_addr,),
                daemon=True,
                name=f"recv-{peer_addr}"
            ).start()
            return True

        except socket.timeout:
            # Đợi quá CONNECT_TIMEOUT giây — peer không phản hồi
            self.on_status(
                f"Timeout ({CONNECT_TIMEOUT}s): {peer_addr} không phản hồi", "error"
            )
            self.on_peer_update(peer_addr, PeerStatus.TIMEOUT)

        except ConnectionRefusedError:
            # Peer chưa bật app hoặc port sai
            self.on_status(
                f"❌ {peer_addr} từ chối kết nối — ứng dụng đầu kia chưa bật?", "error"
            )
            self.on_peer_update(peer_addr, PeerStatus.ERROR)

        except socket.gaierror as e:
            # Không phân giải được tên miền / IP
            self.on_status(
                f"❌ Không tìm được địa chỉ '{ip}': {e}", "error"
            )
            self.on_peer_update(peer_addr, PeerStatus.ERROR)

        except OSError as e:
            self.on_status(f"❌ Lỗi kết nối {peer_addr}: {e}", "error")
            self.on_peer_update(peer_addr, PeerStatus.ERROR)

        finally:
            # Đóng socket nếu kết nối thất bại
            if sock:
                with self.lock:
                    connected = peer_addr in self.peers
                if not connected:
                    try:
                        sock.close()
                    except OSError:
                        pass

        return False

    # ── Nhận tin ──────────────────────────────────────

    def _recv_loop(self, peer_addr: str):
        """
        Vòng lặp nhận tin từ một peer.
        Xử lý: BrokenPipeError, ConnectionResetError, timeout.
        """
        with self.lock:
            info = self.peers.get(peer_addr)
        if not info:
            return
        sock = info.sock

        while self.running:
            msg = recv_message(sock)

            if msg is None:
                # Kết nối đóng bình thường hoặc lỗi mạng
                break

            with self.lock:
                if peer_addr in self.peers:
                    self.peers[peer_addr].messages_recv += 1

            self.on_message(peer_addr, msg)

        # Khi thoát vòng lặp → ngắt kết nối
        self._handle_disconnect(peer_addr, sock)

    # ── Gửi tin ───────────────────────────────────────

    def send_to(self, peer_addr: str, text: str) -> tuple[bool, str]:
        """
        Gửi tin tới một peer.
        Xử lý: BrokenPipeError, timeout gửi, peer không tồn tại.
        Trả (thành_công, thông_báo_lỗi).
        """
        with self.lock:
            info = self.peers.get(peer_addr)

        if not info:
            return False, f"Không tìm thấy kết nối với {peer_addr}"
        if info.status != PeerStatus.CONNECTED:
            return False, f"{peer_addr} không ở trạng thái kết nối ({info.status.value})"

        sock = info.sock
        try:
            sock.settimeout(SEND_TIMEOUT)   # ← timeout khi gửi
            sock.sendall(pack_message(text))
            sock.settimeout(RECV_TIMEOUT)   # ← khôi phục timeout nhận

            with self.lock:
                if peer_addr in self.peers:
                    self.peers[peer_addr].messages_sent += 1

            return True, ""

        except socket.timeout:
            self._handle_disconnect(peer_addr, sock)
            return False, f"Timeout ({SEND_TIMEOUT}s): {peer_addr} không nhận được tin"

        except BrokenPipeError:
            # Peer đã đóng kết nối phía họ
            self._handle_disconnect(peer_addr, sock)
            return False, f"{peer_addr} đã ngắt kết nối đột ngột (BrokenPipe)"

        except ConnectionResetError:
            self._handle_disconnect(peer_addr, sock)
            return False, f"{peer_addr} reset kết nối"

        except OSError as e:
            self._handle_disconnect(peer_addr, sock)
            return False, f"Lỗi gửi tin: {e}"

    def broadcast(self, text: str) -> tuple[int, int, list[str]]:
        """
        Gửi tin tới tất cả peers đang CONNECTED.
        Trả (thành_công, tổng, danh_sách_lỗi).
        """
        with self.lock:
            snapshot = {
                addr: info for addr, info in self.peers.items()
                if info.status == PeerStatus.CONNECTED
            }

        success, failed = 0, []
        for peer_addr in snapshot:
            ok, err = self.send_to(peer_addr, text)
            if ok:
                success += 1
            else:
                failed.append(f"{peer_addr}: {err}")

        return success, len(snapshot), failed

    # ── Quản lý kết nối ───────────────────────────────

    def disconnect_peer(self, peer_addr: str):
        """Ngắt kết nối chủ động với một peer."""
        with self.lock:
            info = self.peers.pop(peer_addr, None)

        if info:
            try:
                info.sock.shutdown(socket.SHUT_RDWR)
                info.sock.close()
            except OSError:
                pass
            self.on_status(f"🔌 Đã ngắt kết nối với {peer_addr}", "info")
            self.on_peer_update(peer_addr, PeerStatus.DISCONNECTED)
        else:
            self.on_status(f"⚠️ {peer_addr} không có trong danh sách", "warn")

    def _handle_disconnect(self, peer_addr: str, sock: socket.socket):
        """
        Xử lý mất kết nối (từ nhận hoặc gửi).
        Tránh thông báo trùng lặp.
        """
        with self.lock:
            existed = peer_addr in self.peers
            self.peers.pop(peer_addr, None)

        try:
            sock.close()
        except OSError:
            pass

        if existed:
            self.on_status(f"⚠️ {peer_addr} mất kết nối", "warn")
            self.on_peer_update(peer_addr, PeerStatus.DISCONNECTED)

    def get_peers(self) -> dict[str, PeerStatus]:
        """Trả dict {peer_addr: PeerStatus}"""
        with self.lock:
            return {addr: info.status for addr, info in self.peers.items()}

    def get_peer_stats(self, peer_addr: str) -> dict | None:
        """Trả thống kê của một peer"""
        with self.lock:
            info = self.peers.get(peer_addr)
            if not info:
                return None
            uptime = int(time.time() - info.connected_at)
            return {
                "status":   info.status,
                "uptime":   uptime,
                "sent":     info.messages_sent,
                "recv":     info.messages_recv,
            }

    def shutdown(self):
        """Đóng tất cả kết nối an toàn."""
        self.running = False
        with self.lock:
            snapshot = list(self.peers.values())
            self.peers.clear()

        for info in snapshot:
            try:
                info.sock.shutdown(socket.SHUT_RDWR)
                info.sock.close()
            except OSError:
                pass

        time.sleep(0.3)   # cho các daemon thread kịp dừng


# ============ PHẦN 5: GIAO DIỆN GUI ============

STATUS_COLORS = {
    PeerStatus.CONNECTING:   "#f9e2af",   # vàng
    PeerStatus.CONNECTED:    "#a6e3a1",   # xanh lá
    PeerStatus.DISCONNECTED: "#f38ba8",   # đỏ
    PeerStatus.ERROR:        "#f38ba8",   # đỏ
    PeerStatus.TIMEOUT:      "#fab387",   # cam
}

LOG_COLORS = {
    "info":  "#f9e2af",   # vàng
    "warn":  "#fab387",   # cam
    "error": "#f38ba8",   # đỏ
    "me":    "#a6e3a1",   # xanh lá
    "peer":  "#89dceb",   # xanh dương
}


class ChatApp(tk.Tk):
    """Giao diện chat P2P — đa chức năng, trạng thái thời gian thực"""

    def __init__(self, port: int = 12000):
        super().__init__()
        self.title(f"💬 P2P Chat v2.0  —  Port {port}")
        self.geometry("900x650")
        self.minsize(700, 500)
        self.configure(bg="#1e1e2e")

        self.port     = port
        self.nickname = "Tôi"
        self.node     = None

        # Trạng thái peer (bao gồm cả peer đã ngắt để hiển thị lịch sử)
        self.peer_status_map: dict[str, PeerStatus] = {}

        self._build_ui()
        self._start_node()
        self.protocol("WM_DELETE_WINDOW", self._on_close)
        self._tick_uptime()   # cập nhật uptime mỗi giây

    # ── Xây dựng giao diện ────────────────────────────

    def _build_ui(self):

        # ─ Thanh kết nối (trên cùng) ─
        bar = tk.Frame(self, bg="#181825", pady=8)
        bar.pack(fill="x", padx=0, pady=0)

        tk.Label(bar, text="Biệt danh:", bg="#181825", fg="#cdd6f4",
                 font=("Consolas", 9)).pack(side="left", padx=(12, 4))
        self.nick_entry = tk.Entry(bar, width=10, bg="#313145", fg="#cdd6f4",
                                   insertbackground="#cdd6f4", relief="flat",
                                   font=("Consolas", 9))
        self.nick_entry.insert(0, "Tôi")
        self.nick_entry.pack(side="left", padx=(0, 10))

        tk.Label(bar, text="IP:", bg="#181825", fg="#cdd6f4",
                 font=("Consolas", 9)).pack(side="left", padx=4)
        self.ip_entry = tk.Entry(bar, width=14, bg="#313145", fg="#cdd6f4",
                                  insertbackground="#cdd6f4", relief="flat",
                                  font=("Consolas", 9))
        self.ip_entry.insert(0, "127.0.0.1")
        self.ip_entry.pack(side="left", padx=(0, 6))

        tk.Label(bar, text="Port:", bg="#181825", fg="#cdd6f4",
                 font=("Consolas", 9)).pack(side="left", padx=4)
        self.port_entry = tk.Entry(bar, width=7, bg="#313145", fg="#cdd6f4",
                                    insertbackground="#cdd6f4", relief="flat",
                                    font=("Consolas", 9))
        self.port_entry.insert(0, "12001")
        self.port_entry.pack(side="left", padx=(0, 10))
        self.port_entry.bind("<Return>", lambda e: self._connect())

        tk.Button(bar, text="🔗 Kết nối", command=self._connect,
                  bg="#89b4fa", fg="#11111b", font=("Consolas", 9, "bold"),
                  relief="flat", padx=8, pady=3, cursor="hand2").pack(side="left", padx=3)

        tk.Button(bar, text="✂️ Ngắt", command=self._disconnect,
                  bg="#f38ba8", fg="#11111b", font=("Consolas", 9, "bold"),
                  relief="flat", padx=8, pady=3, cursor="hand2").pack(side="left", padx=3)

        # ─ Khu vực chính ─
        main = tk.Frame(self, bg="#1e1e2e")
        main.pack(fill="both", expand=True, padx=8, pady=(6, 4))

        # Chat log (trái)
        chat_frame = tk.Frame(main, bg="#1e1e2e")
        chat_frame.pack(side="left", fill="both", expand=True)

        tk.Label(chat_frame, text="💬  Nhật ký trò chuyện",
                 bg="#1e1e2e", fg="#cdd6f4",
                 font=("Consolas", 10, "bold")).pack(anchor="w", pady=(0, 4))

        self.chat = scrolledtext.ScrolledText(
            chat_frame, state="disabled",
            bg="#181825", fg="#cdd6f4",
            font=("Consolas", 10),
            relief="flat", bd=0,
            wrap="word"
        )
        self.chat.pack(fill="both", expand=True)
        for key, color in LOG_COLORS.items():
            self.chat.tag_config(key, foreground=color)

        # Panel peers (phải)
        right = tk.Frame(main, bg="#1e1e2e", width=200)
        right.pack(side="right", fill="y", padx=(10, 0))
        right.pack_propagate(False)

        tk.Label(right, text="🌐  Peers",
                 bg="#1e1e2e", fg="#cdd6f4",
                 font=("Consolas", 10, "bold")).pack(anchor="w", pady=(0, 4))

        # Listbox peers với màu theo trạng thái
        list_frame = tk.Frame(right, bg="#181825", relief="flat")
        list_frame.pack(fill="both", expand=True)

        scrollbar = tk.Scrollbar(list_frame, bg="#313145", troughcolor="#181825")
        scrollbar.pack(side="right", fill="y")

        self.peer_list = tk.Listbox(
            list_frame,
            bg="#181825", fg="#89b4fa",
            selectbackground="#313145",
            selectforeground="#cdd6f4",
            font=("Consolas", 9),
            relief="flat", bd=0,
            yscrollcommand=scrollbar.set,
            activestyle="none"
        )
        self.peer_list.pack(side="left", fill="both", expand=True)
        scrollbar.config(command=self.peer_list.yview)
        self.peer_list.bind("<<ListboxSelect>>", self._on_peer_select)

        # Thông tin peer đang chọn
        self.peer_info_label = tk.Label(
            right, text="── Chọn peer để xem ──",
            bg="#1e1e2e", fg="#6c7086",
            font=("Consolas", 8), justify="left",
            wraplength=195
        )
        self.peer_info_label.pack(anchor="w", pady=(6, 0))

        tk.Button(right, text="🔄 Làm mới", command=self._refresh_peers,
                  bg="#313145", fg="#cdd6f4", font=("Consolas", 8),
                  relief="flat", cursor="hand2").pack(fill="x", pady=(6, 0))

        # ─ Vùng nhập tin ─
        inp = tk.Frame(self, bg="#181825", pady=8)
        inp.pack(fill="x", padx=8, pady=(0, 4))

        self.msg_entry = tk.Entry(
            inp, bg="#313145", fg="#cdd6f4",
            insertbackground="#cdd6f4",
            font=("Consolas", 11), relief="flat"
        )
        self.msg_entry.pack(side="left", fill="x", expand=True, padx=(6, 6))
        self.msg_entry.bind("<Return>", lambda e: self._send())
        self.msg_entry.bind("<KeyRelease>", self._update_char_count)

        self.char_label = tk.Label(
            inp, text="0/10000",
            bg="#181825", fg="#6c7086",
            font=("Consolas", 8)
        )
        self.char_label.pack(side="left", padx=(0, 6))

        tk.Button(inp, text="▶ Gửi", command=self._send,
                  bg="#89b4fa", fg="#11111b", font=("Consolas", 10, "bold"),
                  relief="flat", padx=10, pady=4, cursor="hand2").pack(side="left", padx=3)

        tk.Button(inp, text="📡 Gửi tất cả", command=self._broadcast,
                  bg="#a6e3a1", fg="#11111b", font=("Consolas", 10, "bold"),
                  relief="flat", padx=10, pady=4, cursor="hand2").pack(side="left", padx=3)

        # ─ Thanh trạng thái (dưới cùng) ─
        self.status_bar = tk.Label(
            self, text="🔄 Đang khởi động...",
            bg="#11111b", fg="#6c7086",
            font=("Consolas", 8), anchor="w", padx=8
        )
        self.status_bar.pack(fill="x", side="bottom")

    # ── Khởi động node ────────────────────────────────

    def _start_node(self):
        self.node = P2PNode(
            port=self.port,
            on_message=self._on_message,
            on_status=self._on_status,
            on_peer_update=self._on_peer_update
        )
        self.node.start_server()

    # ── Kết nối / Ngắt ────────────────────────────────

    def _connect(self):
        ip       = self.ip_entry.get().strip()
        port_str = self.port_entry.get().strip()

        ok_ip, err_ip = validate_ip(ip)
        if not ok_ip:
            messagebox.showerror("IP không hợp lệ", err_ip, parent=self)
            self.ip_entry.focus_set()
            return

        ok_p, port, warn_p = validate_port(port_str)
        if not ok_p:
            messagebox.showerror("Port không hợp lệ", warn_p, parent=self)
            self.port_entry.focus_set()
            return
        if warn_p:
            self._log(warn_p, "warn")

        self._log(f"⏳ Đang kết nối {ip}:{port} (timeout {CONNECT_TIMEOUT}s)…", "info")
        threading.Thread(
            target=lambda: self.node.connect_peer(ip, port),
            daemon=True,
            name=f"connect-{ip}:{port}"
        ).start()

    def _disconnect(self):
        sel = self.peer_list.curselection()
        if not sel:
            messagebox.showinfo("Chưa chọn peer",
                                "Hãy click chọn một peer trong danh sách để ngắt kết nối.",
                                parent=self)
            return
        raw = self.peer_list.get(sel[0])
        # Bỏ phần trạng thái ở đầu (vd: "🟢 ")
        peer = raw.split(" ", 1)[-1].strip() if " " in raw else raw

        if not messagebox.askyesno("Xác nhận", f"Ngắt kết nối với:\n{peer}?", parent=self):
            return
        self.node.disconnect_peer(peer)
        self._refresh_peers()

    # ── Gửi / Broadcast ───────────────────────────────

    def _send(self):
        msg = self.msg_entry.get().strip()
        if not msg:
            return

        if len(msg) > MAX_MESSAGE_LENGTH:
            messagebox.showerror(
                "Tin quá dài",
                f"Giới hạn {MAX_MESSAGE_LENGTH:,} ký tự\n(hiện tại: {len(msg):,})",
                parent=self
            )
            return

        sel = self.peer_list.curselection()
        if not sel:
            messagebox.showinfo(
                "Chưa chọn peer",
                "Chọn một peer trong danh sách,\nhoặc dùng '📡 Gửi tất cả'.",
                parent=self
            )
            return

        raw  = self.peer_list.get(sel[0])
        peer = raw.split(" ", 1)[-1].strip() if " " in raw else raw
        self.nickname = self.nick_entry.get().strip() or "Tôi"
        full = f"[{self.nickname}] {msg}"

        ok, err = self.node.send_to(peer, full)
        if ok:
            self._log(f"→ {peer}  {full}", "me")
            self.msg_entry.delete(0, "end")
            self._update_char_count()
        else:
            self._log(f"❌ Gửi thất bại → {peer}: {err}", "error")
            messagebox.showerror("Gửi thất bại",
                                 f"Không thể gửi tới {peer}\n\n{err}",
                                 parent=self)
            self._refresh_peers()

    def _broadcast(self):
        msg = self.msg_entry.get().strip()
        if not msg:
            return

        if len(msg) > MAX_MESSAGE_LENGTH:
            messagebox.showerror(
                "Tin quá dài",
                f"Giới hạn {MAX_MESSAGE_LENGTH:,} ký tự\n(hiện tại: {len(msg):,})",
                parent=self
            )
            return

        peers = self.node.get_peers()
        connected = [p for p, s in peers.items() if s == PeerStatus.CONNECTED]
        if not connected:
            messagebox.showinfo("Không có peer",
                                "Chưa có peer nào đang kết nối.\nHãy kết nối trước!",
                                parent=self)
            return

        self.nickname = self.nick_entry.get().strip() or "Tôi"
        full = f"[{self.nickname}] {msg}"
        ok, total, errors = self.node.broadcast(full)

        if ok == total and total > 0:
            self._log(f"📡 Broadcast ({ok}/{total}):  {full}", "me")
        elif ok > 0:
            self._log(f"⚠️ Broadcast một phần ({ok}/{total}):  {full}", "warn")
            detail = "\n".join(f"• {e}" for e in errors)
            messagebox.showwarning(
                "Gửi một phần",
                f"Gửi thành công: {ok}/{total} peer\n\nLỗi:\n{detail}",
                parent=self
            )
        else:
            self._log(f"❌ Broadcast thất bại (0/{total})", "error")
            messagebox.showerror("Broadcast thất bại",
                                 "Không thể gửi tới bất kỳ peer nào!",
                                 parent=self)

        self.msg_entry.delete(0, "end")
        self._update_char_count()
        self._refresh_peers()

    # ── Callback từ Node ──────────────────────────────

    def _on_message(self, peer: str, msg: str):
        self.after(0, lambda: self._log(f"← {peer}  {msg}", "peer"))
        self.after(0, self._refresh_peers)

    def _on_status(self, msg: str, level: str = "info"):
        tag = {"info": "info", "warn": "warn", "error": "error"}.get(level, "info")
        self.after(0, lambda: self.status_bar.config(text=msg))
        self.after(0, lambda: self._log(msg, tag))
        self.after(0, self._refresh_peers)

    def _on_peer_update(self, peer_addr: str, status: PeerStatus):
        """Cập nhật trạng thái peer thời gian thực"""
        def _do():
            self.peer_status_map[peer_addr] = status
            self._refresh_peers()
            self._update_status_bar()
        self.after(0, _do)

    # ── Cập nhật UI ───────────────────────────────────

    def _refresh_peers(self):
        """Cập nhật danh sách peers — màu theo trạng thái"""
        current_sel = None
        sel = self.peer_list.curselection()
        if sel:
            raw = self.peer_list.get(sel[0])
            current_sel = raw.split(" ", 1)[-1].strip() if " " in raw else raw

        self.peer_list.delete(0, "end")
        active = self.node.get_peers()
        # Merge với peer_status_map để hiển thị cả peer đã ngắt
        all_peers = dict(self.peer_status_map)
        all_peers.update(active)

        new_sel_idx = None
        for i, (addr, status) in enumerate(sorted(all_peers.items())):
            icon = {
                PeerStatus.CONNECTING:   "⏳",
                PeerStatus.CONNECTED:    "🟢",
                PeerStatus.DISCONNECTED: "🔴",
                PeerStatus.ERROR:        "❌",
                PeerStatus.TIMEOUT:      "⏱",
            }.get(status, "❓")
            display = f"{icon} {addr}"
            self.peer_list.insert("end", display)
            color = STATUS_COLORS.get(status, "#cdd6f4")
            self.peer_list.itemconfig(i, fg=color)
            if addr == current_sel:
                new_sel_idx = i

        if new_sel_idx is not None:
            self.peer_list.selection_set(new_sel_idx)
            self._on_peer_select()

    def _on_peer_select(self, event=None):
        """Hiện thông tin chi tiết peer đang chọn"""
        sel = self.peer_list.curselection()
        if not sel:
            self.peer_info_label.config(text="── Chọn peer để xem ──")
            return
        raw  = self.peer_list.get(sel[0])
        peer = raw.split(" ", 1)[-1].strip() if " " in raw else raw

        stats = self.node.get_peer_stats(peer)
        status = self.peer_status_map.get(peer, PeerStatus.DISCONNECTED)

        if stats:
            h, r = divmod(stats["uptime"], 3600)
            m, s = divmod(r, 60)
            uptime_str = f"{h:02d}:{m:02d}:{s:02d}"
            info = (
                f"📍 {peer}\n"
                f"Trạng thái: {stats['status'].value}\n"
                f"Thời gian: {uptime_str}\n"
                f"Đã gửi: {stats['sent']} tin\n"
                f"Đã nhận: {stats['recv']} tin"
            )
        else:
            info = f"📍 {peer}\nTrạng thái: {status.value}"

        self.peer_info_label.config(
            text=info,
            fg=STATUS_COLORS.get(status, "#6c7086")
        )

    def _update_status_bar(self):
        """Cập nhật thanh trạng thái tổng quan"""
        peers = self.node.get_peers()
        connected = sum(1 for s in peers.values() if s == PeerStatus.CONNECTED)
        total = len(peers)
        self.status_bar.config(
            text=f"🌐 Port {self.port}  |  Peers: {connected}/{total} đang kết nối"
        )

    def _update_char_count(self, event=None):
        """Bộ đếm ký tự với cảnh báo màu"""
        n = len(self.msg_entry.get())
        self.char_label.config(text=f"{n}/{MAX_MESSAGE_LENGTH}")
        if n > MAX_MESSAGE_LENGTH * 0.9:
            self.char_label.config(fg="#f38ba8")
        elif n > MAX_MESSAGE_LENGTH * 0.7:
            self.char_label.config(fg="#fab387")
        else:
            self.char_label.config(fg="#6c7086")

    def _tick_uptime(self):
        """Cập nhật thông tin peer mỗi 1 giây"""
        sel = self.peer_list.curselection()
        if sel:
            self._on_peer_select()
        self.after(1000, self._tick_uptime)

    # ── Log ───────────────────────────────────────────

    def _log(self, text: str, tag: str = "info"):
        ts = time.strftime("%H:%M:%S")
        self.chat.config(state="normal")
        self.chat.insert("end", f"[{ts}]  {text}\n", tag)
        self.chat.see("end")
        self.chat.config(state="disabled")

    # ── Đóng app ──────────────────────────────────────

    def _on_close(self):
        if self.node:
            self.node.shutdown()
        self.destroy()


# ============ KHỞI ĐỘNG ============

if __name__ == "__main__":
    import sys

    if len(sys.argv) > 1:
        ok, port, err = validate_port(sys.argv[1])
        if not ok:
            print(f"❌ {err}")
            print("Cách dùng: python p2p_chat_v2.py [port]")
            sys.exit(1)
        if err:
            print(err)
    else:
        port = 12000

    app = ChatApp(port)
    app.mainloop()