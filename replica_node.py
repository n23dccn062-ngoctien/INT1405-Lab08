"""Mô phỏng nút Replica (S1..S5) giao tiếp TCP với Push-Pull Anti-Entropy Gossip và Tombstone."""

from __future__ import annotations

import copy
import json
import random
import threading
from typing import Any

from gossip_rpc import QueueLogger, ThreadingRPCServer, send_rpc

Entry = dict[str, Any]  # {"value": Any, "version_number": int, "is_tombstone": bool}


def is_newer_entry(candidate: Entry, current: Entry | None) -> bool:
    """So sánh hai phiên bản bản ghi để hợp nhất Anti-Entropy.

    Ưu tiên version_number lớn hơn. Nếu bằng version (hiếm gặp khi xung đột ghi/xóa),
    tombstone được ưu tiên tất định để tránh phục sinh dữ liệu đã bị xóa.
    """
    if current is None:
        return True
    cand_ver = int(candidate["version_number"])
    curr_ver = int(current["version_number"])
    if cand_ver != curr_ver:
        return cand_ver > curr_ver
    if candidate["is_tombstone"] != current["is_tombstone"]:
        return candidate["is_tombstone"]
    # Hai lần ghi đồng thời có thể chọn cùng phiên bản. Dùng chung thứ tự
    # JSON cho quorum read và cả hai chiều gossip, kể cả với giá trị object.
    return value_order(candidate["value"]) > value_order(current["value"])


def value_order(value: Any) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=True, separators=(",", ":"))


def format_entry(key: str, entry: Entry | None) -> str:
    """Định dạng ngắn gọn trạng thái một khóa phục vụ nhật ký console."""
    if entry is None:
        return f"key='{key}' <empty> (Ver 0)"
    if entry["is_tombstone"]:
        return f"key='{key}' TOMBSTONE (Ver {entry['version_number']})"
    return f"key='{key}' val={entry['value']!r} (Ver {entry['version_number']})"


class ReplicaNode:
    """Một máy chủ Replica trong cụm Key-Value phân tán.

    Cấu trúc bộ nhớ: key -> {"value": ..., "version_number": int, "is_tombstone": bool}.
    Mỗi chu kỳ gossip_interval giây (mặc định 2.0s), nút chọn ngẫu nhiên một peer
    đang biết để trao đổi Push-Pull Anti-Entropy qua TCP socket.
    """

    def __init__(
        self,
        node_id: str,
        host: str = "127.0.0.1",
        port: int | None = None,
        gossip_interval: float = 2.0,
        logger: QueueLogger | None = None,
        rpc_timeout: float = 0.8,
        seed: int | None = None,
    ) -> None:
        self.node_id = node_id
        self.host = host
        self.port = 0 if port is None else port
        self.gossip_interval = gossip_interval
        self.logger = logger
        self.rpc_timeout = rpc_timeout
        self._rng = random.Random(seed)

        self._lock = threading.Lock()
        self._store: dict[str, Entry] = {}
        self._peers: dict[str, tuple[str, int]] = {}
        self._server: ThreadingRPCServer | None = None
        self._alive = False

        self._gossip_stop = threading.Event()
        self._gossip_enabled = threading.Event()
        self._gossip_thread: threading.Thread | None = None
        self.gossip_rounds = 0
        self.updates_applied = 0

    def _log(self, msg: str) -> None:
        if self.logger is not None:
            self.logger.log(msg)

    @property
    def address(self) -> tuple[str, int]:
        return (self.host, self.port)

    @property
    def is_alive(self) -> bool:
        with self._lock:
            return self._alive

    def set_peers(self, peers: dict[str, tuple[str, int]]) -> None:
        with self._lock:
            self._peers = {pid: addr for pid, addr in peers.items() if pid != self.node_id}

    def start(self, enable_gossip: bool = True) -> None:
        """Mở TCP socket lắng nghe và khởi chạy luồng Anti-Entropy định kỳ."""
        with self._lock:
            if self._alive:
                return
            self._server = ThreadingRPCServer((self.host, self.port), self._handle_rpc)
            self.port = self._server.server_address[1]
            self._server.start()
            self._alive = True

        self._gossip_stop.clear()
        if enable_gossip:
            self._gossip_enabled.set()
        else:
            self._gossip_enabled.clear()
        self._gossip_thread = threading.Thread(
            target=self._gossip_loop,
            name=f"gossip-{self.node_id}",
            daemon=True,
        )
        self._gossip_thread.start()

    def stop(self) -> None:
        """Dừng luồng gossip và đóng TCP socket (mô phỏng sập nút hoặc tắt cụm)."""
        self._gossip_stop.set()
        self._gossip_enabled.set()
        if self._gossip_thread is not None:
            self._gossip_thread.join(timeout=2.0)
            self._gossip_thread = None
        with self._lock:
            server = self._server
            self._server = None
            self._alive = False
        if server is not None:
            server.stop()

    def enable_gossip(self) -> None:
        self._gossip_enabled.set()

    def pause_gossip(self) -> None:
        self._gossip_enabled.clear()

    def get_entry(self, key: str) -> Entry | None:
        with self._lock:
            entry = self._store.get(key)
            return copy.deepcopy(entry) if entry is not None else None

    def get_version(self, key: str) -> int:
        with self._lock:
            entry = self._store.get(key)
            return int(entry["version_number"]) if entry is not None else 0

    def get_store_snapshot(self) -> dict[str, Entry]:
        with self._lock:
            return copy.deepcopy(self._store)

    def _apply_entry_unlocked(
        self,
        key: str,
        entry: Entry,
        source: str,
        log_update: bool = True,
    ) -> bool:
        current = self._store.get(key)
        if not is_newer_entry(entry, current):
            return False
        self._store[key] = {
            "value": None if entry["is_tombstone"] else entry["value"],
            "version_number": int(entry["version_number"]),
            "is_tombstone": bool(entry["is_tombstone"]),
        }
        self.updates_applied += 1
        if log_update:
            self._log(
                f"[{self.node_id}] Memory State Updated -> "
                f"{format_entry(key, self._store[key])} (from {source})"
            )
        return True

    def _handle_rpc(self, req: dict[str, Any]) -> dict[str, Any]:
        action = req.get("action")
        if action == "PING":
            return {"ok": True, "node_id": self.node_id}

        if action == "READ":
            key = str(req["key"])
            entry = self.get_entry(key)
            return {"ok": True, "node_id": self.node_id, "key": key, "entry": entry}

        if action in ("WRITE", "DELETE"):
            key = str(req["key"])
            is_tombstone = action == "DELETE" or bool(req.get("is_tombstone", False))
            version = int(req["version_number"])
            value = None if is_tombstone else req.get("value")
            incoming: Entry = {
                "value": value,
                "version_number": version,
                "is_tombstone": is_tombstone,
            }
            with self._lock:
                updated = self._apply_entry_unlocked(
                    key, incoming, source="CLIENT", log_update=False
                )
                current = copy.deepcopy(self._store[key])
                accepted = not is_newer_entry(current, incoming)
            return {
                "ok": True,
                "node_id": self.node_id,
                "updated": updated,
                "accepted": accepted,
                "entry": current,
            }

        if action == "PUSH_PULL_SYNC":
            sender_id = str(req["sender_id"])
            peer_state: dict[str, Entry] = req.get("state", {})
            pull_updates: dict[str, Entry] = {}
            applied_keys: list[str] = []

            with self._lock:
                # Chiều PUSH: nhận các khóa mới hơn (hoặc tombstone) từ sender
                for key, remote_entry in peer_state.items():
                    if self._apply_entry_unlocked(
                        key, remote_entry, source=sender_id, log_update=True
                    ):
                        applied_keys.append(key)

                # Chiều PULL: gửi lại cho sender những khóa mà nút này đang giữ phiên bản mới hơn
                for key, local_entry in self._store.items():
                    remote_entry = peer_state.get(key)
                    if is_newer_entry(local_entry, remote_entry):
                        pull_updates[key] = copy.deepcopy(local_entry)

            return {
                "ok": True,
                "node_id": self.node_id,
                "applied_keys": applied_keys,
                "pull_updates": pull_updates,
            }

        if action == "GET_STORE":
            return {"ok": True, "node_id": self.node_id, "store": self.get_store_snapshot()}

        return {"ok": False, "error": f"Unknown action: {action}"}

    def _gossip_loop(self) -> None:
        while not self._gossip_stop.is_set():
            if not self._gossip_stop.wait(self.gossip_interval):
                if self._gossip_enabled.is_set() and self.is_alive:
                    self.gossip_sync_once()

    def gossip_sync_once(self, target_id: str | None = None, log_idle: bool = True) -> dict[str, Any]:
        """Thực hiện một vòng Push-Pull Anti-Entropy với một peer ngẫu nhiên (hoặc chỉ định)."""
        with self._lock:
            if not self._alive or not self._peers:
                return {"ok": False, "reason": "no_peers"}
            if target_id is not None:
                if target_id not in self._peers:
                    return {"ok": False, "reason": "unknown_peer"}
                peer_id = target_id
            else:
                peer_id = self._rng.choice(sorted(self._peers.keys()))
            host, port = self._peers[peer_id]
            local_snapshot = copy.deepcopy(self._store)

        if log_idle:
            self._log(
                f"[GOSSIP] {self.node_id} initiates Push-Pull Anti-Entropy with {peer_id}..."
            )

        try:
            resp = send_rpc(
                host,
                port,
                {
                    "action": "PUSH_PULL_SYNC",
                    "sender_id": self.node_id,
                    "state": local_snapshot,
                },
                timeout=self.rpc_timeout,
            )
        except (OSError, EOFError):
            return {"ok": False, "peer_id": peer_id, "reason": "unreachable"}

        if not resp.get("ok"):
            return {"ok": False, "peer_id": peer_id, "reason": resp.get("error", "rpc_error")}

        pull_updates: dict[str, Entry] = resp.get("pull_updates", {})
        pulled_keys: list[str] = []
        with self._lock:
            self.gossip_rounds += 1
            for key, remote_entry in pull_updates.items():
                if self._apply_entry_unlocked(
                    key, remote_entry, source=peer_id, log_update=True
                ):
                    pulled_keys.append(key)

        return {
            "ok": True,
            "peer_id": peer_id,
            "pushed_keys": resp.get("applied_keys", []),
            "pulled_keys": pulled_keys,
        }


class GossipCluster:
    """Quản lý vòng đời cụm N máy chủ Replica (mặc định S1..S5) trên TCP localhost."""

    def __init__(
        self,
        num_nodes: int = 5,
        gossip_interval: float = 2.0,
        logger: QueueLogger | None = None,
        enable_gossip: bool = True,
        seed: int = 42,
    ) -> None:
        self.logger = logger
        self.node_ids = [f"S{i}" for i in range(1, num_nodes + 1)]
        self.nodes: dict[str, ReplicaNode] = {}
        for idx, nid in enumerate(self.node_ids):
            self.nodes[nid] = ReplicaNode(
                node_id=nid,
                gossip_interval=gossip_interval,
                logger=logger,
                seed=seed + idx * 17,
            )
        self._address_book = {}
        self._initial_gossip = enable_gossip

    @property
    def address_book(self) -> dict[str, tuple[str, int]]:
        return dict(self._address_book)

    def start(self) -> None:
        for nid in self.node_ids:
            self.nodes[nid].start(enable_gossip=False)
        self._address_book = {nid: node.address for nid, node in self.nodes.items()}
        for node in self.nodes.values():
            node.set_peers(self._address_book)
        if self._initial_gossip:
            self.enable_all_gossip()

    def stop(self) -> None:
        for nid in self.node_ids:
            self.nodes[nid].stop()

    def pause_all_gossip(self) -> None:
        for node in self.nodes.values():
            node.pause_gossip()

    def enable_all_gossip(self) -> None:
        for node in self.nodes.values():
            node.enable_gossip()

    def crash_node(self, node_id: str) -> None:
        self.nodes[node_id].stop()

    def restart_node(self, node_id: str, enable_gossip: bool = True) -> None:
        # Khởi động lại trên cùng cổng để các peer và proxy giữ nguyên bảng địa chỉ
        self.nodes[node_id].start(enable_gossip=enable_gossip)

    def all_converged(self, key: str, expected_version: int, expected_tombstone: bool) -> bool:
        entries = [node.get_entry(key) for node in self.nodes.values()]
        first = entries[0]
        return (first is not None and first["version_number"] == expected_version
                and first["is_tombstone"] == expected_tombstone
                and all(entry is not None and entry["version_number"] == expected_version
                        and entry["is_tombstone"] == expected_tombstone
                        and value_order(entry["value"]) == value_order(first["value"])
                        for entry in entries))

    def state_summary(self, key: str) -> str:
        parts = []
        for nid in self.node_ids:
            entry = self.nodes[nid].get_entry(key)
            if entry is None:
                parts.append(f"{nid}:Ver0")
            elif entry["is_tombstone"]:
                parts.append(f"{nid}:TOMB(Ver{entry['version_number']})")
            else:
                parts.append(f"{nid}:{entry['value']}(Ver{entry['version_number']})")
        return " | ".join(parts)

    def __enter__(self) -> GossipCluster:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.stop()
