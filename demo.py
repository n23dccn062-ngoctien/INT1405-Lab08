"""Kịch bản trình diễn Lab 08: Distributed Gossip & Quorum Key-Value Store."""

from __future__ import annotations

import json
import math
import os
import random
import time
from pathlib import Path

from process_demo import process_demo
from gossip_rpc import QueueLogger
from quorum_proxy import QuorumClientProxy, QuorumError, validate_quorum
from replica_node import GossipCluster


def simulate_gossip_rounds(
    num_nodes: int,
    mode: str,
    trials: int = 50,
    seed: int = 2026,
) -> float:
    """Mô phỏng đồng bộ theo vòng (synchronous rounds) để so sánh Push-only và Push-Pull."""
    rng = random.Random(seed)
    total_rounds = 0
    for _ in range(trials):
        infected = [False] * num_nodes
        infected[0] = True
        infected_count = 1
        rounds = 0
        while infected_count < num_nodes:
            rounds += 1
            new_infected = list(infected)
            for i in range(num_nodes):
                if mode == "push_only":
                    if not infected[i]:
                        continue
                    peer = rng.randrange(num_nodes - 1)
                    if peer >= i:
                        peer += 1
                    if not new_infected[peer]:
                        new_infected[peer] = True
                elif mode == "push_pull":
                    peer = rng.randrange(num_nodes - 1)
                    if peer >= i:
                        peer += 1
                    if infected[i] and not infected[peer]:
                        new_infected[peer] = True
                    elif infected[peer] and not infected[i]:
                        new_infected[i] = True
                else:
                    raise ValueError(f"Unsupported mode: {mode}")
            infected = new_infected
            infected_count = sum(infected)
        total_rounds += rounds
    return total_rounds / trials


def wait_for_convergence(
    cluster: GossipCluster,
    key: str,
    expected_version: int,
    expected_tombstone: bool,
    timeout: float = 30.0,
) -> float:
    """Chờ luồng Push-Pull định kỳ 2s đưa cả cụm về cùng phiên bản."""
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        if cluster.all_converged(key, expected_version, expected_tombstone):
            return time.monotonic() - start
        time.sleep(0.2)
    raise TimeoutError(
        f"Cluster chưa hội tụ sau {timeout}s cho key='{key}': {cluster.state_summary(key)}"
    )


def main() -> None:
    results_dir = Path("results")
    results_dir.mkdir(exist_ok=True)
    logger = QueueLogger(echo=True)

    try:
        logger.log("=" * 72)
        logger.log("LAB 08: DISTRIBUTED GOSSIP & QUORUM KEY-VALUE STORE SIMULATOR")
        logger.log("=" * 72)

        # ---- Kịch bản 1: Kiểm chứng toán học Gifford Quorum ----
        logger.log("\n--- SCENARIO 1: Gifford Quorum Validation ---")
        configs = [
            (5, 3, 3, "Balanced (Lab 5 nodes)"),
            (5, 2, 4, "Read-Heavy (N=5)"),
            (5, 1, 5, "Fastest Read (NR=1, NW=N)"),
            (7, 3, 5, "Lecture 08 Review Problem"),
            (5, 2, 2, "Invalid (violates both rules)"),
        ]
        for n, nr, nw, label in configs:
            info = validate_quorum(n, nr, nw, strict=False)
            status = "PASS" if info["valid"] else "REJECT"
            logger.log(
                f"[{status}] {label}: N={n}, NR={nr}, NW={nw} | "
                f"NR+NW={nr+nw} (> {n}: {info['rule_rw_overlap']}) | "
                f"NW > {n/2:.1f}: {info['rule_ww_overlap']} | "
                f"RFT={info['read_fault_tolerance']}, WFT={info['write_fault_tolerance']}"
            )

        # ---- Kịch bản 2..4: Cụm 5 máy chủ TCP S1..S5 với gossip định kỳ 2.0s ----
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=logger, enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book, nr=3, nw=3, logger=logger)

            logger.log("\n--- SCENARIO 2: Quorum Write (NW=3) & 2s Push-Pull Anti-Entropy ---")
            # Ghi lên đúng S1, S2, S3 để giữ S4, S5 ở trạng thái cũ (Ver 0)
            proxy.write("user1", "Bob", target_order=["S1", "S2", "S3"])
            logger.log(f"[STATE] After write : {cluster.state_summary('user1')}")
            # Kiểm chứng đọc Quorum NR=3 chạm [S3, S4, S5] vẫn đọc đúng Ver 1 trước khi gossip chạy
            proxy.read("user1", nr=3, target_order=["S4", "S5", "S3"])

            logger.log("[SYSTEM] Starting periodic 2.0s Push-Pull Anti-Entropy gossip threads...")
            cluster.enable_all_gossip()
            elapsed = wait_for_convergence(cluster, "user1", expected_version=1, expected_tombstone=False)
            logger.log(
                f"[SYSTEM] All 5 nodes converged to user1='Bob' (Ver 1) in {elapsed:.2f}s."
            )
            logger.log(f"[STATE] Converged   : {cluster.state_summary('user1')}")

            logger.log("\n--- SCENARIO 3: Tombstone Deletion & Erasure Paradox Prevention ---")
            cluster.pause_all_gossip()
            proxy.delete("user1", target_order=["S1", "S2", "S3"])
            logger.log(f"[STATE] After delete: {cluster.state_summary('user1')}")

            # Đọc Quorum trên [S4, S5, S3] (2 nút cũ Ver 1 + 1 nút Tombstone Ver 2)
            res = proxy.read("user1", nr=3, target_order=["S4", "S5", "S3"])
            assert res["is_tombstone"] is True and res["value"] is None

            # Chứng minh Erasure Paradox được xử lý khi nút cũ S4 (Ver 1) chủ động đồng bộ với S1 (Tombstone Ver 2)
            logger.log("[CHECK] Stale S4 (Ver 1 live) initiates Push-Pull with S1 (Tombstone Ver 2)...")
            cluster.nodes["S4"].gossip_sync_once(target_id="S1")
            logger.log(
                f"[CHECK] After S4<->S1 sync: S1={cluster.nodes['S1'].get_entry('user1')} | "
                f"S4={cluster.nodes['S4'].get_entry('user1')}"
            )

            # Bật lại gossip định kỳ 2.0s để S5 tự nhận Tombstone Ver 2
            cluster.enable_all_gossip()
            elapsed_del = wait_for_convergence(cluster, "user1", expected_version=2, expected_tombstone=True)
            logger.log(
                f"[SYSTEM] All nodes successfully converged via Tombstone gossip ({elapsed_del:.2f}s)."
            )
            logger.log(f"[STATE] After T-sync: {cluster.state_summary('user1')}")

            logger.log("\n--- SCENARIO 4: Fault Tolerance (N=5, NR=3, NW=3) ---")
            cluster.pause_all_gossip()
            logger.log("[FAULT] Stopping S4 and S5 (2 crashes = max tolerance for NW=3, NR=3)...")
            cluster.crash_node("S4")
            cluster.crash_node("S5")
            proxy.write("profile", "Alice")
            proxy.read("profile")

            logger.log("[FAULT] Stopping S3 (3 crashes > tolerance 2)...")
            cluster.crash_node("S3")
            try:
                proxy.write("profile", "Eve")
            except QuorumError as exc:
                logger.log(f"[EXPECTED] QuorumError caught: {exc}")
            else:
                raise AssertionError("Write succeeded without NW distinct replicas")

            logger.log("[RECOVER] Restarting S3, S4, S5 with 2.0s Push-Pull gossip...")
            cluster.restart_node("S3", enable_gossip=True)
            cluster.restart_node("S4", enable_gossip=True)
            cluster.restart_node("S5", enable_gossip=True)
            cluster.enable_all_gossip()
            elapsed_rec = wait_for_convergence(cluster, "profile", expected_version=1, expected_tombstone=False)
            logger.log(f"[SYSTEM] Recovered cluster converged for 'profile' in {elapsed_rec:.2f}s.")
            logger.log(f"[STATE] Final prof  : {cluster.state_summary('profile')}")

        # ---- Kịch bản 5: So sánh Push-only và Push-Pull (50 lần lặp mỗi N) ----
        logger.log("\n--- SCENARIO 5: Convergence Benchmark (Push-Only vs Push-Pull, 50 trials) ---")
        logger.log(f"{'N':>6} | {'log2(N)':>8} | {'Push-only':>10} | {'Push-Pull':>10} | {'Speedup':>9}")
        logger.log("-" * 55)
        bench_rows = []
        for n_val in (8, 16, 32, 64, 128):
            push_avg = simulate_gossip_rounds(n_val, "push_only", trials=50, seed=100 + n_val)
            pp_avg = simulate_gossip_rounds(n_val, "push_pull", trials=50, seed=100 + n_val)
            log2_n = math.log2(n_val)
            speedup = (push_avg - pp_avg) / push_avg * 100.0
            bench_rows.append(
                {
                    "N": n_val,
                    "log2_N": round(log2_n, 2),
                    "push_only_avg_rounds": round(push_avg, 2),
                    "push_pull_avg_rounds": round(pp_avg, 2),
                    "speedup_pct": round(speedup, 1),
                }
            )
            logger.log(
                f"{n_val:>6} | {log2_n:>8.2f} | {push_avg:>10.2f} | {pp_avg:>10.2f} | {speedup:>8.1f}%"
            )

        # Thêm dòng tham chiếu lý thuyết N=1024 trong tài liệu Lecture 08
        bench_path = results_dir / "gossip_benchmark.json"
        bench_path.write_text(
            json.dumps(
                {
                    "trials_per_n": 50,
                    "rows": bench_rows,
                    "lecture_reference": {"N": 1024, "log2_N": 10},
                },
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        logger.log(f"\n[SAVED] Benchmark written to {bench_path}")

        process_demo(logger.log)

        trace_path = results_dir / "demo_trace.txt"
        logger.flush()
        trace_path.write_text("\n".join(logger.snapshot()) + "\n", encoding="utf-8")
        logger.log(f"[SAVED] Console trace written to {trace_path}")
        logger.flush()
        # Cập nhật lại file để chứa dòng SAVED đầy đủ
        trace_path.write_text("\n".join(logger.snapshot()) + "\n", encoding="utf-8")
    finally:
        logger.close()


if __name__ == "__main__":
    os.environ.setdefault("PYTHONIOENCODING", "utf-8")
    main()
