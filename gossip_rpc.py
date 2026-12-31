"""Tiện ích RPC qua TCP socket (khung 4 byte + JSON) và bộ ghi log an toàn luồng."""

from __future__ import annotations

import json
import queue
import socket
import socketserver
import struct
import threading
import time
from typing import Any, Callable

HEADER_STRUCT = struct.Struct(">I")
MAX_FRAME_SIZE = 16 * 1024 * 1024  # 16 MiB


def find_free_port() -> int:
    """Xin hệ điều hành một cổng TCP rảnh trên localhost."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def recv_exact(conn: socket.socket, nbytes: int) -> bytes:
    """Đọc đủ nbytes từ socket TCP; báo EOFError nếu kết nối đóng sớm."""
    chunks: list[bytes] = []
    remaining = nbytes
    while remaining > 0:
        data = conn.recv(remaining)
        if not data:
            raise EOFError("Kết nối TCP bị đóng trước khi nhận đủ dữ liệu")
        chunks.append(data)
        remaining -= len(data)
    return b"".join(chunks)


def send_frame(conn: socket.socket, payload: dict[str, Any]) -> None:
    """Mã hóa dict thành JSON UTF-8 và gửi kèm tiêu đề độ dài 4 byte."""
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    if len(raw) > MAX_FRAME_SIZE:
        raise ValueError(f"Gói tin vượt giới hạn {MAX_FRAME_SIZE} byte")
    conn.sendall(HEADER_STRUCT.pack(len(raw)) + raw)


def recv_frame(conn: socket.socket) -> dict[str, Any]:
    """Đọc một khung JSON từ socket TCP."""
    header = recv_exact(conn, HEADER_STRUCT.size)
    (length,) = HEADER_STRUCT.unpack(header)
    if length <= 0 or length > MAX_FRAME_SIZE:
        raise ValueError(f"Kích thước khung tin không hợp lệ: {length}")
    raw = recv_exact(conn, length)
    return json.loads(raw.decode("utf-8"))


def send_rpc(
    host: str,
    port: int,
    request: dict[str, Any],
    timeout: float = 1.5,
) -> dict[str, Any]:
    """Gửi một yêu cầu RPC đồng bộ và trả về phản hồi JSON."""
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        send_frame(sock, request)
        return recv_frame(sock)


class _RPCHandler(socketserver.BaseRequestHandler):
    """Handler cho từng kết nối RPC đến máy chủ replica."""

    def handle(self) -> None:
        server: ThreadingRPCServer = self.server  # type: ignore[assignment]
        self.request.settimeout(5.0)
        try:
            req = recv_frame(self.request)
        except (EOFError, OSError, ValueError, json.JSONDecodeError):
            return
        try:
            resp = server.dispatcher(req)
        except Exception as exc:  # pragma: no cover - bảo vệ kết nối khi lỗi bất ngờ
            resp = {"ok": False, "error": str(exc)}
        try:
            send_frame(self.request, resp)
        except OSError:
            return


class ThreadingRPCServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    """Máy chủ TCP đa luồng phục vụ các yêu cầu Quorum và Anti-Entropy Gossip."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(
        self,
        address: tuple[str, int],
        dispatcher: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> None:
        self.dispatcher = dispatcher
        super().__init__(address, _RPCHandler)
        self._thread = threading.Thread(target=self.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self.shutdown()
        self.server_close()
        self._thread.join(timeout=2.0)


class QueueLogger:
    """Bộ ghi nhật ký an toàn luồng, dùng queue nền để tránh xen chữ trên console."""

    def __init__(self, echo: bool = True) -> None:
        self.echo = echo
        self._queue: queue.Queue[str | None] = queue.Queue()
        self._lines: list[str] = []
        self._lock = threading.Lock()
        self._worker = threading.Thread(target=self._drain, daemon=True)
        self._worker.start()

    def log(self, message: str) -> None:
        with self._lock:
            self._lines.append(message)
        self._queue.put(message)

    def _drain(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                self._queue.task_done()
                break
            if self.echo:
                print(item, flush=True)
            self._queue.task_done()

    def flush(self) -> None:
        self._queue.join()

    def snapshot(self) -> list[str]:
        self.flush()
        with self._lock:
            return list(self._lines)

    def close(self) -> None:
        self._queue.put(None)
        self._worker.join(timeout=2.0)
        # Đảm bảo không bị sót dòng log sau khi đóng
        time.sleep(0.0)
