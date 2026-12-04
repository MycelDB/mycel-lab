# Three-node graph follower restart

## Purpose

Verify acknowledged graph writes across one graceful native restart of a voter
observed to be a follower of the **system** Raft group.

## What this test proves

After restart, the same admitted node has applied every pre-stop Raft commit
fence and serves a strong readback of the exact acknowledged graph. Separate,
bounded strong reads through the two surviving voters sample read service while
the selected voter is fully stopped. A failed sample is recorded independently
of durability. The samples do not prove uninterrupted service, and graph write
availability is not exercised during the restart.

## Topology

Three owned native voters with full placement for the system group and 64
partition groups. The chosen node is a follower only for the specified group;
it may lead other groups. Its replacement uses the same binary, private data,
TLS identity, and port leases. Neither surviving voter is restarted.

```mermaid
flowchart LR
    Writer[Graph writer] --> Baseline[Strong graph baseline]
    Baseline --> Observe[Agree on system leader and term]
    Observe --> Stop[Reap one observed follower]
    Stop --> Samples[Sample strong reads through both survivors]
    Samples --> Rejoin[Rejoin the same voter and apply fences]
    Rejoin --> Verify[Strong graph readback through rejoined voter]
```

## Scenario phases

1. `seed`: Require acknowledged writes and successful reads from one existing
   `graph-committer` actor.
2. `restart-and-verify`: Stop and join the writer. Verify the strong baseline.
   Agree across all three voters on the selected group's leader and term, and
   recheck the selected generation immediately before signaling it. After its
   confirmed reap, sample both surviving routes. Relaunch the same voter and
   require unchanged membership, all fixed fences applied, and an identical
   graph digest through its pinned endpoint. The writer stays stopped.

## Actors

One existing `graph-committer` actor creates and updates nodes and creates edges
in its disposable graph scope.

## Tunable parameters

The seed duration and rate control the graph size, within the 20,000-operation
restart oracle bound. The live event scope is one terminal `node-restart` of an
observed follower of an explicit Raft group. Leader restart is not enabled.

## Evidence and artifacts

- `environment/process-restart.json`: observed group, term and voter; generation
  and graceful reap; fixed commit and applied fences.
- `environment/process-restart-availability.json`: one bounded strong-read
  sample through each survivor while the old generation was reaped and the new
  one had not yet launched. No graph writes were attempted during the samples.
- `oracle/process-restart-graph.json`: acknowledged counts, integer-zero
  unresolved commits, readback voter, and before/after graph digests.

## Common failure modes

Disagreement on the group leader or term, or a changed role at recheck, stops the
scenario before signaling. Failure to reap the selected child cleanly prevents
relaunch. A changed identity, an unapplied fence, unresolved commits, or a graph
digest mismatch prevents a durability pass. Lab never picks another target or
adopts an unrelated port owner.

## When to run

Run after the three-voter smoke, using a compatible host `myceld` build with
[peer TLS support](https://github.com/MycelDB/mycel/pull/438). This is local
reliability evidence, not a release gate.

```sh
mycel-lab run scenario three-node-graph-follower-restart \
  --environment-option binary=/absolute/path/to/myceld --confirm-destructive
```
