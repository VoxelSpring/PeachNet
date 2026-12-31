"""Validate the workload matrix and compare deterministic virtual replays."""
import argparse
import json
from pathlib import Path


def require(condition, context):
    if not condition:
        raise ValueError(context)


def verify(report, platform, commit):
    require(report["schema"] == "peach-net.arena/1", "unsupported report schema")
    require(report["os"] == platform and report["commit"] == commit, "wrong build")
    require(report["hz"] == 60 and report["inputs_per_player"] == 120, "wrong load")
    require(report["humans"] == 0, "unexpected human input")
    live = {
        (network, players, mode, inputs)
        for network, players in [("ipv4_loopback", 16), ("ipv4_loopback", 128),
                                 ("impaired_loopback", 16)]
        for mode, inputs in [("quic", "single_event"), ("kcp_over_quic", "single_event"),
                             ("quic", "pending_window")]
    }
    virtual = {(players, rtt, loss) for players in (16, 128)
               for rtt, loss in [(80, 20), (100, 50), (150, 50)]}
    deterministic = {}
    for run in report["runs"]:
        network, players = run["network"], run["players"]
        context = (platform, network, players, run.get("mode"), run["inputs"])
        checks = run["checks"]
        require(checks["converged_players"] == players, context)
        require(checks["inputs_acked"] == players * 120, context)
        require(checks["input_ack_us"]["samples"] == players * 120, context)
        require(checks["recovery_us"]["samples"] == players, context)
        require(checks["correction_units"]["samples"] == players, context)
        require(30 <= checks["first_divergence_tick"] <= run["ticks"], context)
        if network == "virtual_datagrams":
            key = (players, run["base_rtt_ms"], run["loss_per_mille"])
            require(key in virtual and run["connections"] == 0, context)
            require(run["inputs"] == "pending_window" and run["queue_dropped"] == 0, context)
            virtual.remove(key)
            deterministic[key] = {k: v for k, v in run.items() if k != "process_cpu_us"}
        else:
            key = (network, players, run["mode"], run["inputs"])
            require(key in live and run["connections"] == players, context)
            require(run["server_step_us"]["samples"] == run["ticks"], context)
            live.remove(key)
            if network == "impaired_loopback":
                path = run["impairment"]
                require(path["base_rtt_ms"] == 100 and path["loss_per_mille"] == 50, context)
                require(0 < path["dropped"] < path["packets"], context)
    require(not live and not virtual, (platform, "missing workloads", live, virtual))
    return deterministic


def verify_scheduling(report, platform, commit):
    require(report["schema"] == "peach-net.scheduling/1", "wrong scheduling schema")
    require(report["commit"] == commit and report["os"] == platform, "wrong scheduling build")
    seen = set()
    pairs = {}
    for run in report["replication_cpu"]:
        candidates, strategy = run["candidates"], run["strategy"]
        key = (candidates, strategy)
        require(candidates in (4096, 16384) and strategy in ("per_batch_scan", "window_scan") and key not in seen, key)
        seen.add(key)
        require(run["observers"] == run["converged_observers"] == 16 and run["rounds"] == 3, run)
        require(run["changed_per_round"] == candidates // 100, run)
        require(run["payload_bytes"] == 16 and run["batch_budget"] == 256 and run["window"] == 64, run)
        batches = (candidates // 100 + 8) // 9
        require(run["batches"] == batches * 16 * 3 and run["generation_ns"] > 0, run)
        calls = batches + 2 if strategy == "per_batch_scan" else 2
        require(run["preparation_calls"] == calls * 16 * 3, run)
        pairs[key] = run
    require(len(seen) == 4, "missing scheduling CPU workloads")
    for candidates in (4096, 16384):
        before, after = (pairs[(candidates, mode)] for mode in ("per_batch_scan", "window_scan"))
        require(before["wire_payload_bytes"] == after["wire_payload_bytes"], "batching changed payload")
        print(platform, candidates, "candidate generation speedup:", round(before["generation_ns"] / after["generation_ns"], 2))
    chunks = report["chunk_loopback"]
    require([r["strategy"] for r in chunks] == ["per_transfer_budget", "session_budget"], "missing bulk workloads")
    for run in chunks:
        require(run["transfers"] == run["verified_chunks"] == 4 and run["chunk_bytes"] == 16384, run)
        require(run["total_payload_bytes"] == run["rate_bytes_per_second"] == 65536, run)
        require(run["controls_verified"] == 12 and run["elapsed_us"] > 0, run)
    require(chunks[0]["scheduled_bytes"] is None and chunks[0]["peak_active_transfers"] is None, chunks[0])
    require(chunks[1]["scheduled_bytes"] == 65536 and chunks[1]["peak_active_transfers"] == 2, chunks[1])
    require(chunks[1]["elapsed_us"] >= 1_000_000, "aggregate payload exceeded configured admission rate")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("commit")
    args = parser.parse_args()
    replays = []
    for platform in ("Linux", "Windows"):
        path = args.directory / f"probe-{platform}" / "arena.json"
        report = json.loads(path.read_text(encoding="utf-8"))
        replays.append(verify(report, platform.lower(), args.commit))
        replication = json.loads((path.parent / "replication.json").read_text(encoding="utf-8"))
        require(replication["schema"] == "peach-net.replication/1", "wrong replication schema")
        require(replication["commit"] == args.commit and replication["os"] == platform.lower(), "wrong replication build")
        require(replication["network"] == "impaired_loopback", "wrong replication network")
        require([run["window"] for run in replication["runs"]] == [1, 16], "missing replication windows")
        for run in replication["runs"]:
            require(run["base_rtt_ms"] == 100 and run["loss_per_mille"] == 0, run)
            require(run["entity_count"] == run["converged_entities"] == 128, run)
            require(run["payload_bytes"] == 64 and run["batch_budget"] == 256, run)
            require(run["batches"] == run["acknowledged"] == 43, run)
            require(run["max_in_flight"] == run["window"] and run["elapsed_us"] > 0, run)
        require(replication["runs"][0]["wire_payload_bytes"] == replication["runs"][1]["wire_payload_bytes"], "replication payload changed")
        # Timing is evidence, not a platform-dependent pass/fail threshold.
        print(platform, "replication window speedup:", round(replication["runs"][0]["elapsed_us"] / replication["runs"][1]["elapsed_us"], 2))
        scheduling = json.loads((path.parent / "scheduling.json").read_text(encoding="utf-8"))
        verify_scheduling(scheduling, platform.lower(), args.commit)
    for key, expected in replays[0].items():
        actual = replays[1][key]
        require(expected == actual, ("replay mismatch", key, expected, actual))
    print("30 workloads validated, 6 virtual replays match across Linux and Windows")


if __name__ == "__main__":
    main()
