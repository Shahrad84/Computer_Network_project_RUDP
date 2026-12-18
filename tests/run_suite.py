#!/usr/bin/env python3
"""End-to-end RUDP regression suite. Run from any directory with Python 3."""
from __future__ import annotations
import argparse, hashlib, json, os, random, shutil, socket, subprocess, sys, time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "test_runs"
PYTHON = sys.executable


def free_port():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); p = s.getsockname()[1]; s.close(); return p


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_cases():
    # Arguments are applied to client and/or server as indicated. Scenario indices are 1-based.
    return [
        ("01_clean", {}, "success"),
        ("02_large_payload", {"payload-size": "256"}, "success"),
        ("03_drop_data_3", {"drop-data-index": "3"}, "success"),
        ("04_drop_ack_3", {"server:drop-ack-index": "3"}, "success"),
        ("05_drop_data_3_three_times", {"drop-data-index": "3", "drop-data-attempts": "3"}, "success"),
        ("06_duplicate_data_2", {"duplicate-data-index": "2"}, "success"),
        ("07_duplicate_ack_2", {"server:duplicate-ack-index": "2"}, "success"),
        ("08_corrupt_data_3", {"corrupt-data-index": "3"}, "success"),
        ("09_corrupt_ack_3", {"server:corrupt-ack-index": "3"}, "success"),
        ("10_delay_data_3_1_5_timeout", {"delay-data-index": "3", "delay-ms": "450"}, "success"),
        ("11_drop_start_and_end", {"drop-start-first": None, "drop-end-first": None}, "success"),
        ("12_temporary_outage_both_directions", {"outage-after-data-index": "3", "outage-duration-ms": "900", "server:outage-after-data-index": "3", "server:outage-duration-ms": "900"}, "success"),
        ("13_permanent_outage", {"permanent-outage-after-data-index": "3"}, "failure"),
        ("14_random_loss_10pct_both_directions", {"loss": "0.10", "ack-loss": "0.10", "server:loss": "0.10", "server:ack-loss": "0.10"}, "success"),
    ]


def cli_args(options, role):
    args = []
    for key, value in options.items():
        target, _, name = key.partition(":")
        if target in ("server", "client"):
            if target != role: continue
        else:
            if role != "client": continue
            name = key
        flag = "--" + name
        args.append(flag)
        if value is not None: args.append(str(value))
    return args


def run_one(name, options, expected, kind, timeout_s=18):
    run_dir = RESULTS / name / kind
    if run_dir.exists(): shutil.rmtree(run_dir)
    run_dir.mkdir(parents=True)
    port = free_port()
    timeout_ms = 300
    common = ["--timeout", str(timeout_ms), "--max-retries", "10", "--payload-size", "256"]
    server_cmd = [PYTHON, str(ROOT / "server.py"), "--port", str(port), *common, "--seed", "42",
                  *cli_args(options, "server")]
    client_cmd = [PYTHON, str(ROOT / "client.py"), "--server-ip", "127.0.0.1",
                  "--server-port", str(port), *common, "--seed", "42",
                  *cli_args(options, "client")]

    rng = random.Random(20261208)
    payload = (b"RUDP-TEST-" + kind.encode() + b"-")
    payload = (payload * ((1800 // len(payload)) + 1))[:1800]
    if name == "02_large_payload": payload = (bytes(range(256)) * 4096)[:1024 * 1024] if kind == "file" else ("large-text-" * 1100).encode()[:12000]
    if kind == "text":
        # ASCII avoids shell/terminal encoding ambiguity in the interactive CLI.
        text = payload.decode("ascii", errors="ignore") or "automated test payload"
        command = "text " + text + "\nexit\n"
        expected_bytes = text.encode()
    else:
        src = run_dir / "source.bin"
        src.write_bytes(payload)
        command = f"file {src}\nexit\n"
        expected_bytes = payload

    started = time.monotonic()
    server_console = (run_dir / "server.console.txt").open("w", encoding="utf-8")
    client_console = (run_dir / "client.console.txt").open("w", encoding="utf-8")
    server = subprocess.Popen(server_cmd, cwd=run_dir, stdin=subprocess.DEVNULL,
                              stdout=server_console, stderr=subprocess.STDOUT, text=True)
    server_out = ""
    client_out = ""
    client_rc = None
    error = None
    try:
        # Wait until server has bound its UDP socket.
        ready_deadline = time.monotonic() + 4
        while time.monotonic() < ready_deadline:
            if server.poll() is not None: raise RuntimeError("server exited before client startup")
            time.sleep(0.05)
            # UDP bind is complete once process has entered its main loop; allow a short startup grace.
            if time.monotonic() - started > 0.35: break
        client = subprocess.Popen(client_cmd, cwd=run_dir, stdin=subprocess.PIPE,
                                  stdout=client_console, stderr=subprocess.STDOUT, text=True)
        try:
            client.communicate(command, timeout=timeout_s)
            client_rc = client.returncode
        except subprocess.TimeoutExpired:
            client.kill(); client.communicate(); client_rc = client.returncode
            error = "client process timed out"
    except Exception as exc:
        error = repr(exc)
    finally:
        if server.poll() is None:
            server.terminate()
            try: server_out, _ = server.communicate(timeout=2)
            except subprocess.TimeoutExpired:
                server.kill(); server_out, _ = server.communicate()
        else:
            server.wait()
        server_console.close(); client_console.close()
        server_out = (run_dir / "server.console.txt").read_text(encoding="utf-8", errors="replace")
        client_out = (run_dir / "client.console.txt").read_text(encoding="utf-8", errors="replace")

    received = []
    rec_dir = run_dir / "received"
    if rec_dir.exists():
        received = [p for p in rec_dir.iterdir() if p.is_file()]
    matched = (any(p.read_bytes() == expected_bytes for p in received) if kind == "file"
               else expected_bytes.decode("ascii", errors="ignore") in server_out)
    combined = client_out + "\n" + server_out
    if expected == "success":
        passed = (client_rc == 0 and matched and "[TRANSFER FAILED]" not in client_out
                  and "[SERVER RESPONSE]" in client_out)
    else:
        passed = ("[TRANSFER FAILED]" in client_out or "Retry limit reached" in combined)
    elapsed = time.monotonic() - started
    (run_dir / "client.log.txt").write_text(client_out, encoding="utf-8")
    (run_dir / "server.log.txt").write_text(server_out, encoding="utf-8")
    result = {"test": name, "kind": kind, "expected": expected, "passed": bool(passed),
              "client_return_code": client_rc, "payload_bytes": len(expected_bytes),
              "payload_sha256": sha(expected_bytes), "received_match": matched,
              "elapsed_seconds": round(elapsed, 3), "error": error,
              "run_directory": str(run_dir.relative_to(ROOT))}
    (run_dir / "result.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    return result


def main():
    parser = argparse.ArgumentParser(description="Run automated RUDP end-to-end regression tests")
    parser.add_argument("--quick", action="store_true", help="Run only clean, loss, corruption and duplicate smoke tests")
    parser.add_argument("--kind", choices=("both", "text", "file"), default="both")
    parser.add_argument("--timeout", type=int, default=12, help="Per-test client timeout in seconds")
    args = parser.parse_args()
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    RESULTS.mkdir(parents=True, exist_ok=True)
    cases = build_cases()
    if args.quick:
        keep = {"01_clean", "03_drop_data_3", "07_duplicate_ack_2", "08_corrupt_data_3"}
        cases = [c for c in cases if c[0] in keep]
    kinds = ("text", "file") if args.kind == "both" else (args.kind,)
    results = []
    print("[RUN] unit tests", flush=True)
    unit = subprocess.run([PYTHON, "-m", "unittest", "discover", "-s", str(ROOT / "tests"), "-v"],
                         cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                         text=True, timeout=30)
    unit_dir = RESULTS / "unit_tests"
    unit_dir.mkdir(parents=True, exist_ok=True)
    (unit_dir / "unittest.log.txt").write_text(unit.stdout, encoding="utf-8")
    unit_result = {"test": "unit_tests", "kind": "unit", "expected": "success",
                   "passed": unit.returncode == 0, "client_return_code": unit.returncode,
                   "error": None if unit.returncode == 0 else "unittest returned non-zero"}
    results.append(unit_result)
    print(f"[{'PASS' if unit_result['passed'] else 'FAIL'}] unit tests", flush=True)
    for name, options, expected in cases:
        for kind in kinds:
            print(f"[RUN] {name} / {kind}", flush=True)
            try: item = run_one(name, options, expected, kind, args.timeout)
            except Exception as exc:
                item = {"test": name, "kind": kind, "expected": expected, "passed": False, "error": repr(exc)}
            results.append(item)
            print(f"[{'PASS' if item.get('passed') else 'FAIL'}] {name} / {kind}", flush=True)
    report = {"suite": "RUDP Phase 1 End-to-End Regression", "created_at": stamp,
              "total": len(results), "passed": sum(bool(x.get("passed")) for x in results),
              "failed": sum(not bool(x.get("passed")) for x in results), "results": results}
    json_path = RESULTS / f"summary_{stamp}.json"
    md_path = RESULTS / f"summary_{stamp}.md"
    json_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    lines = ["# RUDP Phase 1 — Automated Test Report", "", f"- Created: `{stamp}`",
             f"- Total: **{report['total']}**", f"- Passed: **{report['passed']}**",
             f"- Failed: **{report['failed']}**", "", "| Test | Type | Expected | Result | Time (s) | Notes |",
             "|---|---|---|---:|---:|---|"]
    for x in results:
        lines.append(f"| {x.get('test')} | {x.get('kind')} | {x.get('expected')} | {'PASS' if x.get('passed') else 'FAIL'} | {x.get('elapsed_seconds','-')} | {x.get('error') or ('received-match=' + str(x.get('received_match')))} |")
    lines += ["", "## Per-test artifacts", "Each test directory contains `client.log.txt`, `server.log.txt`, and `result.json`.",
              "", "## Interpretation", "A PASS means the observed outcome matched this runner's expected outcome; it is not proof of full protocol compliance. Review logs and compare them with the project specification."]
    md_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\nSUMMARY: {report['passed']}/{report['total']} passed; {report['failed']} failed")
    print(f"JSON: {json_path}\nMarkdown: {md_path}")
    return 0 if report["failed"] == 0 else 1

if __name__ == "__main__":
    raise SystemExit(main())
