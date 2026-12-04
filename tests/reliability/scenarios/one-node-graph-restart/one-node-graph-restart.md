# One-node graph restart

## Purpose

Diagnose single-voter durability across a graceful restart of a local `myceld`.

## What this test proves

Strong reads find all acknowledged records and the same graph digest after
restart. The usual final health, count convergence, and zero-unresolved
assertions also run. The scenario does not measure availability during the
outage or qualify a release.

## Topology

One native process with one Raft voter, one system group, and eight partition
groups from the `single-node` cluster profile. The second generation uses the
same staged binary, private data, TLS identity, and port leases.

```mermaid
flowchart LR
    Writer[Graph writer] --> First[myceld generation 1]
    First --> Data[(Private Raft data)]
    First -- SIGTERM and reap --> Second[myceld generation 2]
    Data --> Second
    Second --> Oracle[Strong readback]
```

## Scenario phases

1. `seed`: The writer must acknowledge transactions and complete reads.
2. `restart-and-verify`: Lab stops the writer and verifies the acknowledged
   graph under strong reads. It gracefully reaps the owned daemon and starts
   the next generation. Recovery requires the original admitted cluster and
   node identity and all pre-stop Raft commit fences applied. The writer stays
   stopped while Lab verifies the exact graph again.

## Actors

One existing `graph-committer` actor. It creates nodes and edges, updates node
payloads, and reads from its disposable graph scope.

## Tunable parameters

Use `--environment-option binary=/absolute/path/to/myceld` with a compatible
host build. The seed phase's duration and rate control how much data is written;
the exact restart check is bounded to 20,000 acknowledged operations.

## Evidence and artifacts

`environment/process-restart.json` reports both generations, graceful shutdown,
identity hashes, timings, and Raft fences. `oracle/process-restart-graph.json`
reports record counts, acknowledgements, and graph digests, not graph payloads,
transaction identifiers, credentials, or private endpoints.

## Common failure modes

A graceful stop timeout prevents relaunch. A changed identity, occupied port,
unapplied Raft fence, unresolved commit, or missing or changed graph record
fails the scenario rather than triggering a retry on a fresh allocation.

## When to run

Run this after `one-node-graph-smoke` when investigating restart durability on
Linux or macOS. It requires explicit confirmation and uses private, disposable
daemon state.

```sh
mycel-lab run scenario one-node-graph-restart \
  --environment-option binary=/absolute/path/to/myceld --confirm-destructive
```
