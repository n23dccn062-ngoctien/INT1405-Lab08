"""Client Proxy thực thi quy tắc Gifford Quorum Voting (NR, NW) qua TCP socket."""

from __future__ import annotations

from typing import Any

from gossip_rpc import QueueLogger, send_rpc
from replica_node import Entry, is_newer_entry


class QuorumError(RuntimeError):
    """Ném ra khi không thu đủ số phiếu NR hoặc NW để hoàn tất thao tác Quorum."""


def validate_quorum(n: int, nr: int, nw: int, strict: bool = True) -> dict[str, Any]:
    """Kiểm tra hai bất đẳng thức Gifford Quorum và tính khả năng chịu lỗi.

    Quy tắc 1 (Read-Write Overlap): NR + NW > N
    Quy tắc 2 (Write-Write Overlap): NW > N / 2
    """
    if any(type(v) is not int for v in (n, nr, nw)):
        raise ValueError("N, NR and NW must be integers")
    bounds_ok = n >= 1 and 1 <= nr <= n and 1 <= nw <= n
    rule_rw = (nr + nw) > n
    rule_ww = nw > (n / 2.0)
    valid = bounds_ok and rule_rw and rule_ww

    result = {
        "N": n,
        "NR": nr,
        "NW": nw,
        "bounds_ok": bounds_ok,
        "rule_rw_overlap": rule_rw,
        "rule_ww_overlap": rule_ww,
        "valid": valid,
        "read_fault_tolerance": max(0, n - nr),
        "write_fault_tolerance": max(0, n - nw),
    }
    if strict and not valid:
        reasons = []
        if not bounds_ok:
            reasons.append(f"bounds invalid (N={n}, NR={nr}, NW={nw})")
        if not rule_rw:
            reasons.append(f"NR + NW = {nr + nw} <= N ({n})")
        if not rule_ww:
            reasons.append(f"NW = {nw} <= N/2 ({n / 2.0})")
        raise ValueError("Cấu hình Gifford Quorum không hợp lệ: " + "; ".join(reasons))
    return result


class QuorumClientProxy:
    """Proxy gửi thao tác Read, Write, Delete tới cụm Replica theo ngưỡng (NR, NW)."""

    def __init__(
        self,
        address_book: dict[str, tuple[str, int]],
        nr: int = 3,
        nw: int = 3,
        strict_gifford: bool = True,
        logger: QueueLogger | None = None,
        rpc_timeout: float = 0.8,
    ) -> None:
        self.address_book = dict(address_book)
        self.n = len(self.address_book)
        self.strict_gifford = strict_gifford
        self.logger = logger
        self.rpc_timeout = rpc_timeout
        self.nr = nr
        self.nw = nw
        validate_quorum(self.n, nr, nw, strict=strict_gifford)

    def _log(self, msg: str) -> None:
        if self.logger is not None:
            self.logger.log(msg)

    def set_quorum(self, nr: int, nw: int, strict: bool | None = None) -> dict[str, Any]:
        """Cập nhật ngưỡng NR, NW tại thời gian chạy."""
        use_strict = self.strict_gifford if strict is None else strict
        info = validate_quorum(self.n, nr, nw, strict=use_strict)
        self.nr = nr
        self.nw = nw
        return info

    def _ordered_nodes(self, target_order: list[str] | None) -> list[str]:
        all_ids = sorted(self.address_book.keys())
        if not target_order:
            return all_ids
        if any(nid not in self.address_book for nid in target_order):
            raise ValueError("Unknown replica in target_order")
        if len(set(target_order)) != len(target_order):
            raise ValueError("Each replica has only one vote")
        ordered = list(target_order)
        for nid in all_ids:
            if nid not in ordered:
                ordered.append(nid)
        return ordered

    def _probe_max_version(self, key: str, need: int, target_order: list[str] | None) -> tuple[int, dict[str, int]]:
        """Đọc phiên bản hiện có từ ít nhất `need` nút để chọn version_number tiếp theo."""
        versions: dict[str, int] = {}
        max_ver = 0
        for nid in self._ordered_nodes(target_order):
            host, port = self.address_book[nid]
            try:
                resp = send_rpc(host, port, {"action": "READ", "key": key}, timeout=self.rpc_timeout)
            except (OSError, EOFError):
                continue
            if not resp.get("ok"):
                continue
            entry: Entry | None = resp.get("entry")
            ver = int(entry["version_number"]) if entry is not None else 0
            versions[nid] = ver
            if ver > max_ver:
                max_ver = ver
            if len(versions) >= need:
                break
        if len(versions) < need:
            raise QuorumError(
                f"Không đủ nút sống để xác định phiên bản cho key='{key}': "
                f"nhận {len(versions)}/{need} phản hồi"
            )
        return max_ver, versions

    def write(
        self,
        key: str,
        value: Any,
        nw: int | None = None,
        nr: int | None = None,
        target_order: list[str] | None = None,
    ) -> dict[str, Any]:
        """Ghi key=value với số phiếu ghi NW (mặc định self.nw)."""
        eff_nr = self.nr if nr is None else nr
        eff_nw = self.nw if nw is None else nw
        validate_quorum(self.n, eff_nr, eff_nw, strict=self.strict_gifford)

        self._log(f"[CLIENT] Write key='{key}' val={value!r} (NW={eff_nw})")
        max_ver, _ = self._probe_max_version(key, eff_nw, target_order)
        next_ver = max_ver + 1

        acked: list[str] = []
        ack_parts: list[str] = []
        for nid in self._ordered_nodes(target_order):
            host, port = self.address_book[nid]
            try:
                resp = send_rpc(
                    host,
                    port,
                    {
                        "action": "WRITE",
                        "key": key,
                        "value": value,
                        "version_number": next_ver,
                        "is_tombstone": False,
                    },
                    timeout=self.rpc_timeout,
                )
            except (OSError, EOFError):
                continue
            if resp.get("ok") and resp["accepted"]:
                acked.append(nid)
                ack_parts.append(f"[{nid}] Write ACK Ver {next_ver}")
                if len(acked) >= eff_nw:
                    break

        if len(acked) < eff_nw:
            raise QuorumError(
                f"Write Quorum thất bại cho key='{key}': chỉ đạt {len(acked)}/{eff_nw} ACK"
            )

        self._log(" | ".join(ack_parts))
        stale = [nid for nid in sorted(self.address_book.keys()) if nid not in acked]
        if stale:
            stale_str = ", ".join(stale)
            self._log(
                f"[SYSTEM] Write Committed. {stale_str} were outside the ACK quorum."
            )
        else:
            self._log(f"[SYSTEM] Write Committed on all {self.n} replicas (Ver {next_ver}).")

        return {
            "key": key,
            "value": value,
            "version_number": next_ver,
            "is_tombstone": False,
            "acked": acked,
            "stale": stale,
        }

    def delete(
        self,
        key: str,
        nw: int | None = None,
        nr: int | None = None,
        target_order: list[str] | None = None,
    ) -> dict[str, Any]:
        """Xóa phân tán bằng Death Certificate (Tombstone) với phiên bản tăng dần."""
        eff_nr = self.nr if nr is None else nr
        eff_nw = self.nw if nw is None else nw
        validate_quorum(self.n, eff_nr, eff_nw, strict=self.strict_gifford)

        max_ver, _ = self._probe_max_version(key, eff_nw, target_order)
        next_ver = max_ver + 1
        self._log(
            f"[CLIENT] Delete key='{key}' -> Written as Tombstone (Ver {next_ver}, NW={eff_nw})"
        )

        acked: list[str] = []
        ack_parts: list[str] = []
        for nid in self._ordered_nodes(target_order):
            host, port = self.address_book[nid]
            try:
                resp = send_rpc(
                    host,
                    port,
                    {
                        "action": "DELETE",
                        "key": key,
                        "version_number": next_ver,
                        "is_tombstone": True,
                    },
                    timeout=self.rpc_timeout,
                )
            except (OSError, EOFError):
                continue
            if resp.get("ok") and resp["accepted"]:
                acked.append(nid)
                ack_parts.append(f"[{nid}] Tombstone ACK Ver {next_ver}")
                if len(acked) >= eff_nw:
                    break

        if len(acked) < eff_nw:
            raise QuorumError(
                f"Delete Quorum thất bại cho key='{key}': chỉ đạt {len(acked)}/{eff_nw} ACK"
            )

        self._log(" | ".join(ack_parts))
        stale = [nid for nid in sorted(self.address_book.keys()) if nid not in acked]
        if stale:
            self._log(
                f"[SYSTEM] Delete Committed (Tombstone Ver {next_ver}). "
                f"Pending gossip to: {', '.join(stale)}."
            )
        return {
            "key": key,
            "value": None,
            "version_number": next_ver,
            "is_tombstone": True,
            "acked": acked,
            "stale": stale,
        }

    def read(
        self,
        key: str,
        nr: int | None = None,
        nw: int | None = None,
        target_order: list[str] | None = None,
    ) -> dict[str, Any]:
        """Đọc từ NR nút và chọn bản ghi có version_number cao nhất."""
        eff_nr = self.nr if nr is None else nr
        eff_nw = self.nw if nw is None else nw
        validate_quorum(self.n, eff_nr, eff_nw, strict=self.strict_gifford)

        responses: dict[str, Entry | None] = {}
        best_entry: Entry | None = None
        best_node: str | None = None

        for nid in self._ordered_nodes(target_order):
            host, port = self.address_book[nid]
            try:
                resp = send_rpc(host, port, {"action": "READ", "key": key}, timeout=self.rpc_timeout)
            except (OSError, EOFError):
                continue
            if not resp.get("ok"):
                continue
            entry: Entry | None = resp.get("entry")
            responses[nid] = entry
            if entry is not None and is_newer_entry(entry, best_entry):
                best_entry = entry
                best_node = nid
            if len(responses) >= eff_nr:
                break

        if len(responses) < eff_nr:
            raise QuorumError(
                f"Read Quorum thất bại cho key='{key}': chỉ đạt {len(responses)}/{eff_nr} phản hồi"
            )

        summary = ", ".join(
            f"{nid}:Ver{e['version_number']}{'*' if e['is_tombstone'] else ''}"
            if e is not None
            else f"{nid}:Ver0"
            for nid, e in responses.items()
        )
        if best_entry is None:
            self._log(f"[CLIENT] Read key='{key}' (NR={eff_nr}) [{summary}] -> NOT_FOUND")
            return {
                "key": key,
                "found": False,
                "value": None,
                "version_number": 0,
                "is_tombstone": False,
                "winner_node": None,
                "responses": responses,
            }

        if best_entry["is_tombstone"]:
            self._log(
                f"[CLIENT] Read key='{key}' (NR={eff_nr}) [{summary}] "
                f"-> DELETED (Tombstone Ver {best_entry['version_number']} from {best_node})"
            )
            return {
                "key": key,
                "found": False,
                "value": None,
                "version_number": int(best_entry["version_number"]),
                "is_tombstone": True,
                "winner_node": best_node,
                "responses": responses,
            }

        self._log(
            f"[CLIENT] Read key='{key}' (NR={eff_nr}) [{summary}] "
            f"-> val={best_entry['value']!r} (Ver {best_entry['version_number']} from {best_node})"
        )
        return {
            "key": key,
            "found": True,
            "value": best_entry["value"],
            "version_number": int(best_entry["version_number"]),
            "is_tombstone": False,
            "winner_node": best_node,
            "responses": responses,
        }
