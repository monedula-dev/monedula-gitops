# Scenario 30 — rebalance-leaders corrects a topic that already exists

**Modes:** cli  
**Cluster profile:** multi-rack

## What this teaches

A topic created outside the tool, here with `kafka-topics`, gets every preferred
leader in the first rack of the placement constraint. `diff` reports that as the
informational finding `LeaderDistributionSkewed` and names `rebalance-leaders`
as the way to correct it. `apply` only corrects topics it creates or grows, so
`rebalance-leaders` covers the topics that already exist.

`rebalance-leaders --dry-run` shows what would change and changes nothing. A
live run reorders the replicas within each partition so the preferred leaders
are spread across the racks, then runs a preferred leader election so that
leadership follows. The brokers holding each partition never change, so no data
moves. A second run finds the topic balanced.

## Expected outcome

`diff` prints `LeaderDistributionSkewed` with `dc1=6 dc2=0`. The dry run prints
`would correct 3 partition(s) (dc1=6 dc2=0)` and leaves the topic skewed. The
live run prints `corrected 3 partition(s) (dc1=3 dc2=3)`, and a second run
prints `balanced (dc1=3 dc2=3)`. Both the preferred leaders and the actual
leaders end up three per rack.
