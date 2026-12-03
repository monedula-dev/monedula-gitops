# Scenario 29 — Leader skew is reported, not corrected, by the CLI

**Modes:** cli  
**Cluster profile:** multi-rack

## What this teaches

A topic created outside the tool, here with `kafka-topics`, gets every preferred
leader in the first rack of the placement constraint. `diff` and `verify` report
that as the informational finding `LeaderDistributionSkewed` and `verify` still
exits 0. The CLI corrects leader distribution only for topics that `apply`
creates or grows, so `apply` leaves this topic alone. `rebalance-leaders` (see
scenario 30) or the operator corrects an existing topic.

## Expected outcome

`diff` and `verify` print `LeaderDistributionSkewed` with `dc1=6 dc2=0`. After
`apply` the topic is unchanged: all six preferred leaders are still in `dc1`.
