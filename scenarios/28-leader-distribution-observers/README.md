# Scenario 28 — Leader distribution on a topic with observers

**Modes:** cli  
**Cluster profile:** multi-rack

## What this teaches

Observers are replicas that stay out of the ISR. Confluent Server rejects an
ordinary reassignment request for a topic that has them; the request must name
the observers in a Confluent-specific tagged field. The product reads the
observers from the broker's metadata and sends them back unchanged, so it can
spread leaders on such topics too, and it never turns an observer into a leader.

The scenario checks the state after the correction: two observers per partition,
as the last two replicas, none of them a preferred leader. It does not compare
which brokers were observers before and after; that is pinned by the unit tests
of `internal/leaderdist` and by the mock broker.

That tagged field is not a documented interface. This scenario runs once per
supported Confluent Server line (the `*-rack` matrix cells) so a version that
changes the field turns CI red before it is declared supported.

## How to run

```bash
monedula-gitops apply -f manifests/ \
  --cluster-config-file ../clusters/multi-rack/cluster.yaml
```

## Expected outcome

`apply` creates `ledger` (one in-sync replica and one observer per rack) and
reports `leader distribution: topic ledger: corrected 3 partition(s) (dc1=3 dc2=3)`.
Every partition still has two observers, as its last two replicas.

## When this scenario fails on one version

- `observers of ledger`: "the broker's metadata carries no observers field" —
  the metadata tag moved or was removed.
- `apply` prints `failed: ... INVALID_REPLICA_ASSIGNMENT` — the request tag
  moved, or the broker's validation changed.

In both cases compare `common/message/MetadataResponse.json` and
`AlterPartitionReassignmentsRequest.json` in that version's
`kafka-clients-*-ce.jar` with `internal/kafka/franz/observers.go`.
