# Cluster profile: multi-rack

A KRaft Confluent Server cluster with one controller and four brokers, two in
rack `dc1` and two in rack `dc2`. Every node sets a default placement
constraint (`confluent.log.placement.constraints`: one replica per rack), and
Self-Balancing Clusters is off.

It exists for the leader distribution scenarios (27 and 28). It runs only under
the matrix cells that pin `profile: multi-rack`, one per supported Confluent
Server line, because leader distribution on topics with observers relies on an
undocumented Confluent wire field that must be re-verified for each version.

| Service | Role | Rack | Host port |
|---|---|---|---|
| `controller` | KRaft controller (node 9) | — | — |
| `dc1-1`, `dc1-2` | brokers 1, 2 | `dc1` | 39091, 39092 |
| `dc2-1`, `dc2-2` | brokers 3, 4 | `dc2` | 39093, 39094 |

Bring it up by hand:

```bash
docker compose -f scenarios/clusters/multi-rack/compose.yaml up -d --wait
```

Needs about 4 GB of memory for Docker.
