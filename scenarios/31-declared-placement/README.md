# Scenario 31 — A declared placement constraint

**Modes:** cli  
**Cluster profile:** multi-rack (with its own `cluster.yaml`)

## What this teaches

The multi-rack brokers hold a default placement constraint (one replica per
rack). This scenario's cluster file declares another one instead, two replicas
in each rack, in `defaults.replicaPlacement.constraints`. The tool sets it as
`confluent.placement.constraints` on every topic that does not carry its own,
so a topic it creates gets four replicas. It sends no replication factor.

A topic that already exists with another constraint is a different matter:
changing the constraint moves no replicas, so the tool treats it as a gated
operation, `UpdateReplicaPlacement`. Without `--allow-destructive` `apply`
blocks it (exit 3) and still carries out the rest. With the flag the
constraint is set; the topic keeps its two replicas and new partitions follow
the new constraint.

The broker returns a constraint in its own form (for example with
`"observers":[]` added). The tool compares constraints by meaning, so `verify`
reports no drift afterwards. A topic's own constraint in `spec.config` is
changed the same way.

## Things that are easy to miss

- After an approved change the topic's existing partitions still have the old
  layout, and `verify` is clean: the tool compares the constraint, not where
  the replicas are. Moving them is left to Confluent's rebalancing tools.
- A constraint change and a partition increase in the same `apply` run in that
  order, so the new partitions follow the new constraint. Both need
  `--allow-destructive`.
- In the operator, a topic whose constraint change waits for approval does not
  get its leader distribution corrected until the change is approved.
- Removing the declared constraint from the cluster file, or going back to
  `BrokerDefault`, changes nothing on topics that already carry it.
- `import cluster` warns about a topic that has no constraint on the cluster,
  because applying its manifest would set the declared one.

The scenario uses its own `cluster.yaml`; the runner prefers it over the
profile's file for this scenario only.

## Expected outcome

- `diff` lists `CreateTopic` for `placed` and `UpdateReplicaPlacement` for
  `preexisting`.
- The first `apply` exits 3: `placed` is created with four replicas,
  `preexisting` is blocked.
- `apply --allow-destructive` sets the constraint on `preexisting`; it still
  has two replicas, and `verify` exits 0.
- `manifests-own/` gives `placed` its own constraint: blocked without the flag,
  applied with it, and `verify` exits 0.
