"""Cụm năm tiến trình: điều khiển lỗi qua Pipe, trao đổi dữ liệu qua TCP."""
import multiprocessing as mp
import os
import time
from contextlib import ExitStack

from gossip_rpc import send_rpc
from quorum_proxy import QuorumClientProxy
from replica_node import ReplicaNode


def serve(node_id, pipe):
    node = ReplicaNode(node_id, seed=40 + int(node_id[1:]))
    node.start(enable_gossip=False)
    try:
        pipe.send((os.getpid(), node.address))
        node.set_peers(pipe.recv())
        pipe.send("ready")
        while True:
            cmd, arg = pipe.recv()
            if cmd == "shutdown":
                break
            if cmd == "sync":
                result = node.gossip_sync_once(arg)
            elif cmd == "disconnect":
                result = node.stop()
            elif cmd == "reconnect":
                result = node.start(enable_gossip=False)
            elif cmd == "enable":
                result = node.enable_gossip()
            else:
                raise ValueError(cmd)
            pipe.send(result)
    except EOFError:
        pass
    finally:
        node.stop()
        pipe.close()


def receive(pipe):
    if not pipe.poll(10):
        raise TimeoutError("Replica control channel timed out")
    return pipe.recv()


def close_worker(proc, pipe):
    try:
        if proc.is_alive():
            pipe.send(("shutdown", None))
            proc.join(2)
    except (BrokenPipeError, EOFError, OSError):
        pass
    finally:
        if proc.is_alive():
            proc.terminate()
        proc.join()
        pipe.close()
        proc.close()


def process_demo(log=print):
    ctx = mp.get_context("spawn")
    book, pipes, pids = {}, {}, set()
    with ExitStack() as cleanup:
        log("\n--- SCENARIO 6: Five OS processes, two-way exchange and equal versions ---")
        for i in range(1, 6):
            name = f"S{i}"
            parent, child = ctx.Pipe()
            proc = ctx.Process(target=serve, args=(name, child))
            proc.start()
            child.close()
            cleanup.callback(close_worker, proc, parent)
            pid, book[name] = receive(parent)
            pipes[name] = parent
            pids.add(pid)
            log(f"{name}: PID={pid}, TCP={book[name]}")
        assert len(pids) == 5
        for pipe in pipes.values():
            pipe.send(book)
            if receive(pipe) != "ready":
                raise RuntimeError("Replica initialization failed")

        def control(name, cmd, arg=None):
            pipes[name].send((cmd, arg))
            return receive(pipes[name])

        def rpc(name, action, key, **fields):
            return send_rpc(*book[name], {"action": action, "key": key, **fields})

        for name, key, value in (("S1", "left", 1), ("S4", "right", 4),
                                 ("S1", "colour", "blue"), ("S4", "colour", "red")):
            rpc(name, "WRITE", key, value=value, version_number=1)
        exchange = control("S1", "sync", "S4")
        log(f"S1 -> S4 pushed={exchange['pushed_keys']}, pulled={exchange['pulled_keys']}")
        assert set(exchange["pulled_keys"]) == {"right", "colour"} and exchange["pushed_keys"] == ["left"]
        for name in ("S1", "S4"):
            value = rpc(name, "READ", "colour")["entry"]["value"]
            log(f"{name}: colour={value!r} (Ver 1)")
            assert value == "red"

        log("\n--- SCENARIO 7: S5 misses deletion, rejoins with a stale live value ---")
        proxy = QuorumClientProxy(book)
        proxy.write("ticket", "open", target_order=["S3", "S4", "S5"])
        control("S5", "disconnect")
        log("S5 disconnected with ticket='open' (Ver 1)")
        deletion = proxy.delete("ticket", target_order=["S1", "S2", "S3"])
        assert deletion["version_number"] == 2
        control("S5", "reconnect")
        stale = rpc("S5", "READ", "ticket")["entry"]
        assert stale["value"] == "open" and not stale["is_tombstone"]
        read = proxy.read("ticket", target_order=["S5", "S4", "S3"])
        assert not read["found"] and read["is_tombstone"]
        log(f"Read S5/S4/S3: winner={read['winner_node']}, TOMBSTONE Ver {read['version_number']}")
        start = time.monotonic()
        for name in book:
            control(name, "enable")
        while True:
            entries = [rpc(name, "READ", "ticket")["entry"] for name in book]
            if all(e == {"value": None, "version_number": 2, "is_tombstone": True} for e in entries):
                break
            if time.monotonic() - start > 35:
                raise TimeoutError(f"Periodic gossip did not converge: {entries}")
            time.sleep(0.1)
        log(f"Periodic 2s push-pull: all 5 replicas hold TOMBSTONE Ver 2 after {time.monotonic()-start:.2f}s")
        return len(pids), entries


if __name__ == "__main__":
    process_demo()
