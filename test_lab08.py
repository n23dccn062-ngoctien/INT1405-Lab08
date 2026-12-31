"""Bộ kiểm thử tích hợp cho Lab 08: Gifford Quorum, Push-Pull Anti-Entropy & Tombstone."""

from __future__ import annotations

import time
import unittest
from unittest.mock import patch

from process_demo import process_demo

from demo import simulate_gossip_rounds
from gossip_rpc import QueueLogger, send_rpc
from quorum_proxy import QuorumClientProxy, QuorumError, validate_quorum
from replica_node import GossipCluster, is_newer_entry


class TestLab08GossipQuorum(unittest.TestCase):
    def setUp(self) -> None:
        self.logger = QueueLogger(echo=False)

    def tearDown(self) -> None:
        self.logger.close()

    def test_tc01_gifford_quorum_validation(self) -> None:
        ok5 = validate_quorum(5, 3, 3)
        self.assertTrue(ok5["valid"])
        self.assertEqual(ok5["read_fault_tolerance"], 2)
        self.assertEqual(ok5["write_fault_tolerance"], 2)

        ok7 = validate_quorum(7, 3, 5)
        self.assertTrue(ok7["valid"])
        self.assertEqual(ok7["read_fault_tolerance"], 4)
        self.assertEqual(ok7["write_fault_tolerance"], 2)

        # Vi phạm cả NR + NW > N lẫn NW > N/2
        with self.assertRaises(ValueError):
            validate_quorum(5, 2, 2)
        # Vi phạm NW > N/2 dù NR + NW > N
        with self.assertRaises(ValueError):
            validate_quorum(5, 4, 2)
        # Vi phạm NR + NW > N dù NW > N/2
        with self.assertRaises(ValueError):
            validate_quorum(5, 2, 3)

    def test_tc02_configurable_nr_nw_profiles(self) -> None:
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book, nr=1, nw=5, logger=self.logger)
            w = proxy.write("cfg", "read_heavy")
            self.assertEqual(len(w["acked"]), 5)
            self.assertEqual(w["stale"], [])
            r = proxy.read("cfg", nr=1, target_order=["S5"])
            self.assertTrue(r["found"])
            self.assertEqual(r["value"], "read_heavy")

            # Đổi sang cấu hình NR=2, NW=4 lúc đang chạy
            proxy.set_quorum(2, 4)
            w2 = proxy.write("cfg", "v2", target_order=["S1", "S2", "S3", "S4"])
            self.assertEqual(w2["version_number"], 2)
            self.assertEqual(w2["stale"], ["S5"])
            r2 = proxy.read("cfg", target_order=["S5", "S2"])
            self.assertEqual(r2["value"], "v2")
            self.assertEqual(r2["version_number"], 2)

    def test_tc03_highest_version_read_resolution(self) -> None:
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            # Tiêm trực tiếp 3 phiên bản khác nhau vào S1, S2, S3
            for nid, val, ver in (("S1", "old", 1), ("S2", "newest", 3), ("S3", "mid", 2)):
                h, p = cluster.address_book[nid]
                send_rpc(h, p, {"action": "WRITE", "key": "k", "value": val, "version_number": ver})

            proxy = QuorumClientProxy(cluster.address_book, nr=3, nw=3, logger=self.logger)
            res = proxy.read("k", target_order=["S1", "S3", "S2"])
            self.assertTrue(res["found"])
            self.assertEqual(res["value"], "newest")
            self.assertEqual(res["version_number"], 3)
            self.assertEqual(res["winner_node"], "S2")

    def test_tc04_periodic_2s_push_pull_convergence(self) -> None:
        # Kiểm chứng luồng nền chạy thật mỗi 2.0 giây đưa S4, S5 từ Ver 0 lên Ver 1
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book, nr=3, nw=3, logger=self.logger)
            proxy.write("user1", "Bob", target_order=["S1", "S2", "S3"])
            self.assertEqual(cluster.nodes["S4"].get_version("user1"), 0)
            self.assertEqual(cluster.nodes["S5"].get_version("user1"), 0)

            cluster.enable_all_gossip()
            deadline = time.monotonic() + 25.0
            while time.monotonic() < deadline:
                if cluster.all_converged("user1", 1, False):
                    break
                time.sleep(0.2)

            self.assertTrue(
                cluster.all_converged("user1", 1, False),
                f"Cụm chưa hội tụ sau 25s: {cluster.state_summary('user1')}",
            )
            self.assertEqual(cluster.nodes["S4"].get_entry("user1")["value"], "Bob")
            self.assertEqual(cluster.nodes["S5"].get_entry("user1")["value"], "Bob")

    def test_tc05_push_pull_bidirectional_exchange(self) -> None:
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            h1, p1 = cluster.address_book["S1"]
            h2, p2 = cluster.address_book["S2"]
            send_rpc(h1, p1, {"action": "WRITE", "key": "a", "value": "from_s1", "version_number": 1})
            send_rpc(h2, p2, {"action": "WRITE", "key": "b", "value": "from_s2", "version_number": 1})

            sync = cluster.nodes["S1"].gossip_sync_once(target_id="S2")
            self.assertTrue(sync["ok"])
            self.assertIn("a", sync["pushed_keys"])
            self.assertIn("b", sync["pulled_keys"])
            self.assertEqual(cluster.nodes["S2"].get_entry("a")["value"], "from_s1")
            self.assertEqual(cluster.nodes["S1"].get_entry("b")["value"], "from_s2")

    def test_tc06_tombstone_delete_and_quorum_read(self) -> None:
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book, nr=3, nw=3, logger=self.logger)
            proxy.write("user1", "Bob", target_order=["S1", "S2", "S3"])
            for nid in ("S4", "S5"):
                h, p = cluster.address_book[nid]
                send_rpc(h, p, {"action": "WRITE", "key": "user1", "value": "Bob", "version_number": 1})

            d = proxy.delete("user1", target_order=["S1", "S2", "S3"])
            self.assertTrue(d["is_tombstone"])
            self.assertEqual(d["version_number"], 2)
            # S4 và S5 vẫn còn bản ghi sống Ver 1 nhưng Quorum Read chạm S3 (Ver 2 tombstone)
            r = proxy.read("user1", nr=3, target_order=["S4", "S5", "S3"])
            self.assertFalse(r["found"])
            self.assertIsNone(r["value"])
            self.assertTrue(r["is_tombstone"])
            self.assertEqual(r["version_number"], 2)

    def test_tc07_erasure_paradox_prevented_and_recreate(self) -> None:
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book, nr=3, nw=3, logger=self.logger)
            proxy.write("user1", "Bob", target_order=["S1", "S2", "S3"])
            # Đồng bộ lên S4, S5 trước khi xóa
            for nid in ("S4", "S5"):
                cluster.nodes[nid].gossip_sync_once(target_id="S1")

            proxy.delete("user1", target_order=["S1", "S2", "S3"])
            # S4 cũ (Ver 1 live) chủ động sync với S1 (Ver 2 tombstone) -> S1 không được hồi sinh 'Bob'
            cluster.nodes["S4"].gossip_sync_once(target_id="S1")
            self.assertTrue(cluster.nodes["S1"].get_entry("user1")["is_tombstone"])
            self.assertEqual(cluster.nodes["S1"].get_entry("user1")["version_number"], 2)
            self.assertTrue(cluster.nodes["S4"].get_entry("user1")["is_tombstone"])
            self.assertEqual(cluster.nodes["S4"].get_entry("user1")["version_number"], 2)

            # Ghi lại cùng khóa user1 sau khi đã xóa -> lên Ver 3 live
            w = proxy.write("user1", "Charlie", target_order=["S1", "S2", "S3"])
            self.assertEqual(w["version_number"], 3)
            self.assertFalse(w["is_tombstone"])
            cluster.nodes["S4"].gossip_sync_once(target_id="S1")
            cluster.nodes["S5"].gossip_sync_once(target_id="S2")
            self.assertTrue(cluster.all_converged("user1", 3, False))
            self.assertEqual(cluster.nodes["S5"].get_entry("user1")["value"], "Charlie")

    def test_tc08_crash_tolerance_and_recovery(self) -> None:
        with GossipCluster(num_nodes=5, gossip_interval=2.0, logger=self.logger, enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book, nr=3, nw=3, logger=self.logger)
            cluster.crash_node("S4")
            cluster.crash_node("S5")
            w = proxy.write("k", "survives_2_crashes")
            self.assertEqual(w["version_number"], 1)
            r = proxy.read("k")
            self.assertEqual(r["value"], "survives_2_crashes")

            # Sập thêm nút thứ 3 -> vượt ngưỡng chịu lỗi (N - NW = 2)
            cluster.crash_node("S3")
            with self.assertRaises(QuorumError):
                proxy.write("k", "should_fail")
            with self.assertRaises(QuorumError):
                proxy.read("k")

            # Khởi động lại S3, S4, S5 và kiểm tra đồng bộ bắt kịp dữ liệu
            for nid in ("S3", "S4", "S5"):
                cluster.restart_node(nid, enable_gossip=False)
                cluster.nodes[nid].gossip_sync_once(target_id="S1")
            self.assertTrue(cluster.all_converged("k", 1, False))

    def test_tc09_tie_break_and_push_pull_advantage(self) -> None:
        live = {"value": "x", "version_number": 2, "is_tombstone": False}
        tomb = {"value": None, "version_number": 2, "is_tombstone": True}
        self.assertTrue(is_newer_entry(tomb, live))
        self.assertFalse(is_newer_entry(live, tomb))

        push_avg = simulate_gossip_rounds(64, "push_only", trials=30, seed=77)
        pp_avg = simulate_gossip_rounds(64, "push_pull", trials=30, seed=77)
        self.assertLess(pp_avg, push_avg)

    def test_tc10_distinct_votes_and_integer_thresholds(self):
        for nr in (True, 3.5, "3"):
            with self.subTest(nr=nr), self.assertRaises(ValueError):
                validate_quorum(5, nr, 3)
        with GossipCluster(enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book)
            for order in (["S1", "S1", "S1"], ["S9"]):
                with self.assertRaises(ValueError):
                    proxy.write("k", 1, target_order=order)
            self.assertTrue(all(n.get_entry("k") is None for n in cluster.nodes.values()))

    def test_tc11_rejected_versions_do_not_count_as_acks(self):
        with GossipCluster(enable_gossip=False) as cluster:
            proxy = QuorumClientProxy(cluster.address_book)
            proxy.write("k", "v1", nw=5)
            proxy.write("k", "v2", nw=5)
            # Giả lập một proxy khác đã ghi v2 sau lần thăm dò cũ.
            with patch.object(proxy, "_probe_max_version", return_value=(0, {})):
                with self.assertRaises(QuorumError):
                    proxy.write("k", "stale")
                with self.assertRaises(QuorumError):
                    proxy.delete("k")
            self.assertEqual(proxy.read("k")["value"], "v2")

    def test_tc12_equal_versions_converge_and_delete_wins(self):
        with GossipCluster(enable_gossip=False) as cluster:
            for node, value in (("S1", True), ("S2", 1), ("S3", 1), ("S4", 1), ("S5", 1)):
                send_rpc(*cluster.address_book[node], {"action": "WRITE", "key": "k",
                         "value": value, "version_number": 1})
            self.assertFalse(cluster.all_converged("k", 1, False))
            for node in ("S2", "S3", "S4", "S5"):
                cluster.nodes[node].gossip_sync_once("S1")
            self.assertTrue(cluster.all_converged("k", 1, False))
            send_rpc(*cluster.address_book["S2"], {"action": "DELETE", "key": "k", "version_number": 1})
            cluster.nodes["S1"].gossip_sync_once("S2")
            self.assertTrue(cluster.nodes["S1"].get_entry("k")["is_tombstone"])

    def test_tc13_processes_and_disconnected_replica(self):
        count, entries = process_demo(lambda _: None)
        self.assertEqual(count, 5)
        self.assertTrue(all(e["is_tombstone"] for e in entries))


if __name__ == "__main__":
    unittest.main(verbosity=2)
