#!/usr/bin/env python3
"""Extract allowlisted daemon frames and join them to bounded Lab observations.

Input to --extract is a single daemon process's stdout/stderr (no timestamp
prefix); unrecognized log lines are never retained. The join reports only
positive milestones and per-process durations, not causal cross-clock times.
"""
import argparse
import collections
import json
import re
import sys

PREFIX = b"MYCEL_COMMIT_DIAG_V1 "
MAX_ROWS = 32768
MAX_BYTES = 64 * 1024 * 1024
TAG = re.compile(r"[0-9a-f]{32}")
TX_STAGES = {"client-ingress", "peer-ingress", "peer-invoke", "home-commit"}
COMMAND_STAGES = {"graph-propose", "raft-submit", "raft-wait"}
BUDGET_STAGES = ("dial-or-login", "session-open", "begin", "stage", "final-stage", "commit-window", "commit-rpc", "transaction-close", "session-close")
RESULTS = {"ok", "context-deadline", "context-canceled", "grpc", "local-error"}


class EvidenceError(ValueError):
    pass


def require(ok):
    if not ok:
        raise EvidenceError("malformed or out-of-bounds commit diagnostic evidence")


def is_int(v, lower=0, upper=(1 << 63) - 1):
    return type(v) is int and lower <= v <= upper


def is_tag(v):
    return isinstance(v, str) and TAG.fullmatch(v) is not None


def json_load(data):
    def unique(pairs):
        out = dict(pairs)
        require(len(out) == len(pairs))
        return out

    return json.loads(data, object_pairs_hook=unique)


def validate_row(row):
    require(isinstance(row, dict))
    base = {"process", "seq", "offsetUs", "unixUs", "event"}
    require(base <= row.keys() and is_tag(row["process"]))
    require(is_int(row["seq"], 1) and is_int(row["offsetUs"]) and is_int(row["unixUs"], 1))
    event = row["event"]
    if event == "start":
        require(row.keys() == base and row["seq"] == 1)
        return
    if event == "stop":
        require(row.keys() == base | {"lost"} and is_int(row["lost"]))
        return
    required = base | {"stage", "span", "remainingUs"}
    if event == "end":
        required.add("code")
        require(is_int(row.get("code"), -3, 16))
    require(event in ("begin", "end") and required <= row.keys())
    require(row.keys() <= required | {"parent", "tx", "command", "replay"})
    require(is_int(row["span"], 1) and is_int(row["remainingUs"], -1))
    require((row["span"] == row["seq"]) if event == "begin" else row["span"] < row["seq"])
    if "parent" in row:
        require(is_int(row["parent"], 1, row["span"] - 1))
    stage = row["stage"]
    require(isinstance(stage, str))
    if stage in TX_STAGES:
        require(is_tag(row.get("tx")) and "command" not in row and "replay" not in row)
    elif stage in COMMAND_STAGES:
        require(is_tag(row.get("tx")) and is_tag(row.get("command")) and "replay" not in row)
    else:
        require(stage == "graph-apply" and is_tag(row.get("command")) and "tx" not in row and "parent" not in row)
        require("replay" not in row or row["replay"] is True)


def read_stream(source, *, mixed_logs=False):
    rows, size = [], 0
    while line := source.readline(65537):
        size += len(line)
        require(size <= MAX_BYTES and len(line) <= 65536 and line.endswith(b"\n"))
        if mixed_logs and not line.startswith(PREFIX):
            continue
        require(line.startswith(PREFIX) and len(line) <= 1024 and len(rows) < MAX_ROWS + 1)
        row = json_load(line[len(PREFIX):])
        validate_row(row)
        if rows:
            prev = rows[-1]
            require(row["process"] == prev["process"] and row["seq"] > prev["seq"])
            require(row["offsetUs"] >= prev["offsetUs"] and prev["event"] != "stop")
        rows.append(row)
    return rows


def summarize_stream(rows):
    if not rows:
        return {"complete": False, "lost": None, "frameCount": 0}, []
    started = rows[0]["event"] == "start"
    stopped = rows[-1]["event"] == "stop"
    complete = started and stopped and rows[-1]["lost"] == 0 and rows[-1]["seq"] == len(rows)
    pending, spans, ended = {}, {}, set()
    for r in rows:
        key = r.get("span")
        if r["event"] == "begin":
            pending[key] = r
            spans[key] = {k: r[k] for k in ("stage", "tx", "command", "replay", "parent") if k in r}
            spans[key].update(span=key, started=True, elapsedUs=None, code=None, remainingInUs=r["remainingUs"])
        if r["event"] == "end":
            require(key not in ended)
            ended.add(key)
            begin = pending.pop(key, None)
            identity = ("stage", "tx", "command", "replay", "parent")
            if begin is not None:
                require(all(begin.get(k) == r.get(k) for k in identity))
                spans[key]["elapsedUs"] = r["offsetUs"] - begin["offsetUs"]
            else:
                complete = False
                spans[key] = {k: r[k] for k in identity if k in r}
                spans[key].update(span=key, started=False, elapsedUs=None, remainingInUs=None)
            spans[key].update(code=r["code"], remainingOutUs=r["remainingUs"])
    complete = complete and not pending
    for span in spans.values():
        if "parent" in span:
            parent = spans.get(span["parent"])
            if parent is None:
                complete = False
            else:
                require(span["tx"] == parent.get("tx"))
    return {"complete": complete, "lost": rows[-1].get("lost"), "frameCount": len(rows)}, list(spans.values())


def extract_lab(report):
    # Accept either an isolated trace object or the inherited wrapper report.
    trace = report.get("trace", report)
    samples, probes = trace.get("samples"), trace.get("probes") or []
    require(isinstance(samples, list) and len(samples) <= 4096 and isinstance(probes, list) and len(probes) <= 8)
    positive, probed = set(), set()
    for p in probes:
        seq = p["sequence"]
        require(is_int(seq, 1, 4096) and seq not in probed)
        probed.add(seq)
        if p["outcome"] == "committed-event-match":
            require(any(check.get("outcome") == "committed-event-match" for check in p.get("checks") or []))
            positive.add(seq)
    observed, seen, seen_tx, controls = [], set(), set(), set()
    totals = collections.Counter()
    for sample in samples:
        seq = sample["sequence"]
        require(is_int(seq, 1, 4096) and seq not in seen and type(sample["unresolved"]) is bool)
        seen.add(seq)
        steps, transport = sample.get("steps"), sample.get("transport") or []
        require(isinstance(steps, list) and len(steps) <= 24 and isinstance(transport, list) and len(transport) <= 192)
        parsed = []
        for step in steps:
            stage = step["stage"]
            require(stage in BUDGET_STAGES)
            keys = ("stage", "startUs", "durationUs", "remainingInUs", "remainingOutUs")
            slim = {k: step[k] for k in keys}
            require(all(is_int(slim[k]) for k in keys[1:3]))
            require(all(is_int(slim[k], -1) for k in keys[3:]))
            r = step["result"]
            require(r["kind"] in RESULTS and is_int(r["grpcCode"], -1, 16))
            slim["result"] = {"kind": r["kind"], "grpcCode": r["grpcCode"]}
            if "tx" in step:
                require(is_tag(step["tx"]) and stage in ("final-stage", "commit-window", "commit-rpc"))
                slim["tx"] = step["tx"]
            parsed.append(slim)
        helpers = [s for s in parsed if s["stage"] == "commit-window"]
        tag = helpers[-1].get("tx") if helpers else None
        if tag is not None:
            require(tag not in seen_tx)
            seen_tx.add(tag)
            if not sample["unresolved"] and helpers[-1]["result"]["kind"] == "ok":
                controls.add(tag)
        totals.update(operations=1, withCommitHelper=bool(helpers), withCommitTag=tag is not None,
                      unresolved=sample["unresolved"], overflow=bool(sample.get("stepOverflow") or sample.get("transportOverflow")))
        if sample["unresolved"]:
            sample_start, sample_duration = sample["startUs"], sample["durationUs"]
            require(is_int(sample_start) and is_int(sample_duration))
            marked = sample.get("unresolvedAtUs")
            require(marked is None or is_int(marked, sample_start, sample_start + sample_duration + 1))
            milestones = []
            for event in transport:
                if event.get("method") != "commit" or event.get("milestone") not in ("grpc-begin", "out-message", "in-message", "in-trailer", "grpc-end"):
                    continue
                slim = {k: event[k] for k in ("rpc", "sdkAttempt", "offsetUs", "milestone")}
                require(is_int(slim["rpc"], 1) and is_int(slim["sdkAttempt"], 1) and is_int(slim["offsetUs"]))
                # stats.End is sampled before the operation seals; no clock conversion.
                milestones.append(slim)
            observed.append((tag, {"sequence": seq, "startUs": sample_start, "durationUs": sample_duration,
                                   "steps": parsed, "clientCommitMilestones": milestones, "unresolvedAtUs": marked,
                                   "probeOutcome": "confirmed-by-exact-event" if seq in positive else "inconclusive"}))
    require(probed <= {ob["sequence"] for _, ob in observed})
    coverage = {"started": trace.get("started"), "active": trace.get("active"), "dropped": trace.get("dropped"),
                "probeOverflow": trace.get("probeOverflow")}
    require(all(is_int(v) for v in coverage.values()))
    coverage.update(totals)
    coverage["complete"] = (coverage["started"] == len(samples) and not coverage["active"] and not coverage["dropped"]
                            and not totals["overflow"] and totals["withCommitHelper"] == totals["withCommitTag"])
    coverage["probeCoverageComplete"] = not coverage["probeOverflow"] and len(probed) == totals["unresolved"]
    return coverage, observed, controls


def join(report, streams):
    coverage, observations, controls = extract_lab(report)
    seen_processes, streams_status, all_spans = set(), [], []
    for stream in streams:
        if stream:
            proc = stream[0]["process"]
            require(proc not in seen_processes)
            seen_processes.add(proc)
        info, spans = summarize_stream(stream)
        info["stream"] = len(streams_status) + 1
        streams_status.append(info)
        all_spans.extend(dict(s, stream=info["stream"]) for s in spans)
    by_tx, by_command = collections.defaultdict(list), collections.defaultdict(list)
    for s in all_spans:
        if "tx" in s:
            by_tx[s["tx"]].append(s)
        elif s["stage"] == "graph-apply":
            by_command[s["command"]].append(s)
    results = []
    for tag, operation in observations:
        spans = by_tx.get(tag, [])
        commands = dict.fromkeys(s["command"] for s in spans if s["stage"] == "graph-propose")
        ordinals = {c: i for i, c in enumerate(commands, 1)}
        applies = [s for c in commands for s in by_command.get(c, [])]
        operation["daemonMilestones"] = []
        for s in spans + applies:
            slim = {k: v for k, v in s.items() if k not in ("tx", "command")}
            if s.get("command") in ordinals:
                slim["commandOrdinal"] = ordinals[s["command"]]
            operation["daemonMilestones"].append(slim)
        operation["commandCount"] = len(commands)
        operation["daemonObservation"] = "matched-transaction" if spans else "no-correlated-record-in-capture"
        operation["steps"] = [{k: v for k, v in s.items() if k != "tx"} for s in operation["steps"]]
        results.append(operation)
    control_counts = collections.Counter(acknowledgedWithTag=len(controls), terminalIngressMatch=0, liveApplyMatch=0)
    for tag in controls:
        spans = by_tx.get(tag, [])
        control_counts["terminalIngressMatch"] += any(s["stage"] == "client-ingress" and s["code"] == 0 for s in spans)
        proposed = {s["command"] for s in spans if s["stage"] == "graph-propose"}
        control_counts["liveApplyMatch"] += any(not s.get("replay") and s["code"] == 0 for key in proposed for s in by_command[key])
    return {"schemaVersion": 1, "releaseAcceptance": False, "labCoverage": coverage,
            "daemonStreamCoverage": streams_status, "successfulControlJoins": dict(control_counts), "unresolvedOperations": results,
            "crossProcessAttribution": "transaction-and-command-only; per-attempt delivery not inferred",
            "effectCriterion": "only exact read-only event match confirms the mutation; missing records or successful apply alone do not"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extract", action="store_true", help="filter one bounded mixed-log stream from stdin")
    parser.add_argument("--lab-trace", help="bounded Lab trace JSON file, for a join")
    parser.add_argument("--daemon-stream", action="append", default=[], help="previously filtered single-process frame file")
    args = parser.parse_args()
    try:
        if args.extract:
            require(not args.lab_trace and not args.daemon_stream)
            rows = read_stream(sys.stdin.buffer, mixed_logs=True)
            summarize_stream(rows)
            for row in rows:
                print(PREFIX.decode("ascii") + json.dumps(row, separators=(",", ":")))
        else:
            require(args.lab_trace and 1 <= len(args.daemon_stream) <= 12)
            with open(args.lab_trace, "rb") as f:
                body = f.read(MAX_BYTES + 1)
            require(len(body) <= MAX_BYTES)
            streams = []
            for path in args.daemon_stream:
                with open(path, "rb") as f:
                    streams.append(read_stream(f))
            print(json.dumps(join(json_load(body), streams), indent=2, sort_keys=True))
    except (ValueError, TypeError, AttributeError, KeyError, OSError, RecursionError):
        # Do not emit unvalidated input, error message or path.
        raise SystemExit("Commit trace validation failed.") from None


if __name__ == "__main__":
    main()
