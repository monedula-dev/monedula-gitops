# Scenario 27 — Leader distribution across racks

**Modes:** cli  
**Cluster profile:** multi-rack

## What this teaches

With a placement constraint, Confluent Server puts every partition's preferred
leader in the rack the constraint lists first. On a cluster that declares
`defaults.replicaPlacement.leaderDistribution.racks`, `apply` fixes that for the
topics it creates or grows: it reorders replicas within each partition (no data
moves) and runs a preferred-leader election, so each rack leads an equal share.

## How to run

```bash
monedula-gitops apply -f manifests/ \
  --cluster-config-file ../clusters/multi-rack/cluster.yaml
```

## Expected outcome

`apply` creates `orders` with 6 partitions and reports
`leader distribution: topic orders: corrected 3 partition(s) (dc1=3 dc2=3)`.
`verify` is clean. Growing the topic to 8 partitions puts the two new preferred
leaders in `dc1`; the next `apply` reports one corrected partition and the topic
ends at 4 leaders per rack.
