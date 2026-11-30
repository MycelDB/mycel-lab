#!/usr/bin/env python3
"""Collect closed trace files from three already-mounted, owned trace claims.

This is an offline validator/exporter. It does not connect to Kubernetes. The
roster must be supplied by the orchestrator from independently observed UIDs.
It must not be inferred from the files being validated.
"""
import argparse
import hashlib
import hmac
import io
import json
import os
import re
import stat
import sys
from pathlib import Path

import join

SLOTS = ("slot-0", "slot-1", "slot-2")
FILENAME = re.compile(r"([0-9a-f]{32})\.([0-9a-f]{32})\.trace")
UID = re.compile(r"[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}")
MAX_FILES = 4  # also enforced in the instrumented daemon per claim
TRACE_LIMIT = (join.MAX_ROWS + 1) * 1024


def pod_tag(key, uid):
    join.require(type(key) is bytes and len(key) == 32 and isinstance(uid, str) and UID.fullmatch(uid))
    return hmac.digest(key, b"mycel-commit-diag-v1\x00pod\x00" + uid.encode("ascii"), "sha256")[:16].hex()


def validate_roster(roster):
    join.require(isinstance(roster, dict) and roster.keys() == set(SLOTS))
    tags = set()
    for expected in roster.values():
        join.require(isinstance(expected, list) and len(expected) == 2)
        for tag in expected:
            join.require(join.is_tag(tag) and tag not in tags)
            tags.add(tag)


def list_names(root_fd, names_cap):
    with os.scandir(root_fd) as entries:
        names = []
        for item in entries:
            join.require(len(names) < names_cap)
            names.append(item.name)
    return sorted(names)


def open_dir(path, *, at=None):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=at)
    if stat.S_IMODE(os.fstat(fd).st_mode) != 0o700:
        os.close(fd)
        raise join.EvidenceError("capture root and claims must be private")
    return fd


def read_trace(claim_fd, name):
    # NONBLOCK also protects against hanging on an unexpected FIFO.
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=claim_fd)
    with os.fdopen(fd, 'rb') as source:
        before = os.fstat(source.fileno())
        join.require(stat.S_ISREG(before.st_mode) and stat.S_IMODE(before.st_mode) == 0o600 and before.st_nlink == 1)
        join.require(before.st_size <= TRACE_LIMIT)
        body = source.read(TRACE_LIMIT + 1)
        after = os.fstat(source.fileno())
        # A growing claim cannot be finalized by this offline collector.
        join.require(len(body) == before.st_size == after.st_size and before.st_mtime_ns == after.st_mtime_ns)
    # A process killed during a write may leave a partial line. Do not
    # interpret or export it. Prefix evidence is allowed but not complete.
    partial = bool(body) and not body.endswith(b'\n')
    if partial:
        body = body[:body.rfind(b'\n') + 1]
    rows = join.read_stream(io.BytesIO(body))
    status, _ = join.summarize_stream(rows)
    return rows, dict(status, complete=status['complete'] and not partial, partialTail=partial)


def read_claims(root, roster):
    validate_roster(roster)
    fd = open_dir(root)
    captures, slots, process_tags = {}, [], set()
    try:
        join.require(list_names(fd, len(SLOTS)) == list(SLOTS))
        for slot in SLOTS:
            claim = open_dir(slot, at=fd)
            found = {}
            extras = 0
            try:
                for name in list_names(claim, MAX_FILES):
                    match = FILENAME.fullmatch(name)
                    join.require(match is not None)
                    pod, process = match.groups()
                    join.require(process not in process_tags)
                    process_tags.add(process)
                    rows, status = read_trace(claim, name)
                    join.require(not rows or rows[0]['process'] == process)
                    if pod not in roster[slot]:
                        extras += 1
                    else:
                        found.setdefault(pod, []).append((rows, status))
            finally:
                os.close(claim)
            generations = []
            for ordinal, tag in enumerate(roster[slot], 1):
                group = found.get(tag, [])
                status = {'generation': ordinal, 'files': len(group), 'complete': False}
                if len(group) == 1:
                    rows, detail = group[0]
                    status.update(detail)
                    captures[f'{slot}-generation-{ordinal}.trace'] = rows
                # Never choose between multiple processes for one expected UID.
                generations.append(status)
            slots.append({'slot': slot, 'unexpectedGenerations': extras, 'generations': generations,
                          'complete': extras == 0 and all(g['complete'] for g in generations)})
    finally:
        os.close(fd)
    return captures, {'schemaVersion': 1, 'releaseAcceptance': False, 'coverageComplete': all(s['complete'] for s in slots), 'slots': slots}


def export(root, roster, out):
    captures, review = read_claims(root, roster)
    out.mkdir(mode=0o700)  # refusing to touch or replace an existing evidence root
    for name, rows in sorted(captures.items()):
        path = out / name
        h = hashlib.sha256()
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(fd, 'wb') as f:
            for row in rows:
                line = join.PREFIX + json.dumps(row, separators=(',', ':')).encode('ascii') + b'\n'
                f.write(line)
                h.update(line)
        review.setdefault('fileSha256', {})[name] = h.hexdigest()
    fd = os.open(out / 'coverage.json', os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    with os.fdopen(fd, 'w') as f:
        json.dump(review, f, indent=2, sort_keys=True)
        f.write('\n')
    return review


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--claims', type=Path, required=True)
    parser.add_argument('--roster', type=Path, required=True, help='three slots, two previously observed Pod pseudonyms per slot')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        with args.roster.open('rb') as f:
            data = f.read(4097)
        join.require(len(data) <= 4096)
        review = export(args.claims, join.json_load(data), args.output)
    except (OSError, ValueError, AttributeError, KeyError, TypeError, RecursionError):
        # Never expose input identities, paths, or raw file data.
        print('Diagnostic capture validation failed.', file=sys.stderr)
        return 1
    return 0 if review['coverageComplete'] else 3


if __name__ == '__main__':
    sys.exit(main())
