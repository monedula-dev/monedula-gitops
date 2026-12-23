# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- `rebalance-leaders --help` no longer lists `yaml` and `json` for `--output`.
  The command prints human output only and rejects the other formats.

### Security

- `k8s.io/client-go` and `k8s.io/api` 0.37.3 -> 0.37.4, for CVE-2026-126533
  (the metadata client did not validate resource names).
- Go 1.27.5 minimum (`go.mod`, was 1.27.4) and `golang.org/x/net` 0.63.0 ->
  0.64.0, for GO-2026-7037, GO-2026-7038, GO-2026-7039, GO-2026-7049,
  GO-2026-7051 and GO-2026-7052 (denial of service in `net/http`,
  `encoding/json` and `mime/multipart`, and HTTP/2 connection reuse through an
  HTTPS proxy).

## [1.3.0] - 2026-12-03

### Added

- `rebalance-leaders` command: spreads the preferred leaders of declared
  topics that already exist across the racks listed in
  `defaults.replicaPlacement.leaderDistribution.racks`, the same correction
  `apply` runs for topics it creates or grows. `--dry-run` shows what would
  change; `--topic` (repeatable) limits the run. Topics with a reassignment in
  flight are deferred, and topics that opted out, are not in `Enforce` mode or
  do not qualify are skipped. The command exits 2 when a topic fails.
- `defaults.replicaPlacement.constraints` accepts a Confluent placement
  constraint as JSON, next to `BrokerDefault`. The constraint is set as
  `confluent.placement.constraints` on every topic of the cluster that does
  not set its own, so new topics are created with it. As with `BrokerDefault`,
  no replication factor is sent to such a cluster. Removing the constraint, or
  going back to `BrokerDefault`, leaves it on topics that already have it. The
  CRD checks only the length of the value; the constraint itself is checked by
  `validate`, and in the operator it shows as `ValidationFailed` on the
  cluster's topics.
- `doctor` check `replica-placement`: every rack of the declared constraint
  has enough brokers, and the cluster has enough brokers in all.
- `import cluster` leaves a topic's placement constraint out of its manifest
  when it equals the cluster's declared one, and warns about a topic that has
  no placement constraint (applying the manifests would set the declared one,
  which needs `--allow-destructive`) and about a kept constraint that cannot be
  read.

### Changed

- The `LeaderDistributionSkewed` finding now names `rebalance-leaders` as the
  way to correct a skewed topic from the CLI.
- A change to an existing topic's placement constraint is now its own
  operation, `UpdateReplicaPlacement`, and needs `--allow-destructive` (in the
  operator, the allow-destructive approval). This also applies to a topic's
  own `confluent.placement.constraints` in `spec.config`, which used to be an
  ordinary config update. The change sets the constraint only: existing
  partitions keep their replicas and new partitions follow it, also when the
  same apply adds partitions. `verify` does not report partitions that still
  have the old layout. While the change waits for approval, the operator does
  not correct the topic's leader distribution.
- Placement constraints are compared by meaning, so the form in which the
  broker returns a constraint no longer shows as drift.
  `drift.ignoreFields: [config.confluent.placement.constraints]` is no longer
  needed for that.
- A topic's own `confluent.placement.constraints` in `spec.config` is now
  validated offline: a value a broker would reject, such as one without a
  replica group, is a validation error instead of a failed apply.

### Fixed

- Leader distribution: after correcting a topic, one failed read of the new
  layout (for example from a broker that does not know a just-created topic
  yet) no longer ends in "the new layout could not be read back"; the read is
  repeated like a read that returns the old layout.

## [1.2.0] - 2026-12-02

### Added
- **Replica placement declaration:** new `KafkaCluster` field
  `spec.defaults.replicaPlacement.constraints: BrokerDefault` for clusters whose brokers set a
  default placement constraint (`confluent.log.placement.constraints`). On such a cluster the tool
  never sends a replication factor: `defaults.replicationFactor` is rejected, `spec.replicationFactor` on any of its
  `KafkaTopic` or `KafkaMirrorTopic` resources is a validation error, and `import cluster` omits
  replication factor for both kinds. Before this, a default or explicit replication factor was sent
  and bypassed the broker-level constraint. In the operator, a `KafkaTopic` or `KafkaMirrorTopic`
  that already sets `spec.replicationFactor` reports `ValidationFailed` once its cluster declares
  `replicaPlacement` and is not reconciled (for a mirror topic that includes health reporting) until
  the field is removed from the resource.
- **Leader distribution across racks (CLI):** new `KafkaCluster` field
  `spec.defaults.replicaPlacement.leaderDistribution.racks` (at least two distinct racks). With a
  placement constraint, Confluent Server puts every preferred leader in the rack listed first. When
  the racks are declared, `apply` spreads the preferred leaders of each topic it creates or adds
  partitions to evenly across them and runs a preferred-leader election. It only reorders replicas
  within a partition and never moves data. Topics with observers are supported: observers are kept
  as they are and never become leaders (this relies on a Confluent tagged field that is covered by
  a CI job per supported Confluent Server line). A topic opts out with
  `spec.leaderDistribution.enabled: false`. A topic whose layout does not match its placement
  constraint is skipped, and `apply` prints the reason. A failure in this step is reported and does
  not fail the run, and a later run does not retry that topic. It needs the cluster-level `Alter`
  permission. The CLI corrects only topics changed by the run; the operator corrects the rest.
- **Leader distribution across racks (operator):** on a cluster that declares
  `spec.defaults.replicaPlacement.leaderDistribution.racks`, the operator keeps the preferred
  leaders of every `KafkaTopic` spread across those racks. A skew must persist for `settleTime`
  (new field, default `30m`, a Go duration from the units `ns`, `us`, `ms`, `s`, `m`, `h`, such as
  `45m` or `1h30m`; zero is written `0s`; used by the operator only) before it is corrected. A
  reassignment in flight on the topic restarts the settle time, so the skew must persist for
  `settleTime` after it and Self-Balancing Clusters is left to finish first. The election for a
  leader that drifted from its preferred replica is tried once per pass. The operator corrects only when the topic's
  reconcile mode is `Enforce` and the topic itself is `Ready`; otherwise it only reports. Once three
  corrections of one topic lie within 24 hours, the next one is refused (`Contested`) until one
  ages out of the window or the policy (racks, `settleTime`) changes. A failure in this step never
  fails the topic reconcile and never changes `Ready`. `status.leaderDistribution` carries the
  per-rack counts and the correction history, and the new `LeaderDistribution` condition reports
  `Balanced`, `Skewed`, `Corrected`, `Contested`, `Skipped` or `Failed`. The condition is
  informational and does not affect `Ready`. Corrections the operator made but could not write to
  status are remembered in memory (lost on restart) and still count for settle time and flap
  detection. The operator's principal needs `Alter` on the cluster.
- **Leader skew in `diff`, `verify` and `apply`:** a declared topic whose preferred leaders are
  skewed is reported as the informational finding `LeaderDistributionSkewed`, with the per-rack
  counts and the number of partitions to flip. It does not change any exit code. It is not
  reported for topics the same plan creates or grows, because `apply` corrects those itself; it is
  kept for a topic whose create or grow operation is not applied because of its mode. The
  report has a two-minute limit and, when the cluster-level reads fail, is skipped with a warning.
- **`doctor` check `leader-distribution`:** fails when a declared rack has no registered broker or
  the principal is not authorized for `Alter` on the cluster; warns when the broker does not report
  authorized operations or the probe fails; skipped when no racks are declared.

### Changed
- **Leader distribution:** a topic with a replica on a broker that is not registered is now
  skipped (`ReplicaBrokerOffline`) instead of having its leader re-pointed, and a partition without
  a leader is not treated as a drifted leader.
- **Quickstarts and test matrix:** Confluent Platform images move to their latest patch
  releases: 8.3.1 → 8.3.3, 8.0.7 → 8.0.9, 7.9.9 → 7.9.11, 7.6.13 → 7.6.15 (`cp-kafka`,
  `cp-server`, `cp-schema-registry`), and `apache/kafka` 4.3.1 → 4.3.2. CP 8.3.3 bundles
  Jetty 12.0.39, Temurin 25.0.5.1+2 and Go 1.27.4 in its `ub` utilities, which clears the
  Critical and High CVEs reported against the 8.3.1 images. The operator image is unaffected.

### Fixed
- **Operator, ACL conflicts:** the `ACLConflict` condition and the `KafkaAccessPolicy` webhook
  rejection now say that the Deny is applied and the Allow is dropped, and the condition names
  which side this resource holds. Since 1.1.0 they still said the whole ACL tuple was dropped.

## [1.1.0] - 2026-11-11

### Added
- **Namespaced Secret RBAC:** new operator flag `--secret-namespaces` and chart value
  `rbac.secretNamespaces`. When set, the chart drops Secret access from the ClusterRole and grants it
  through a Role + RoleBinding in each listed namespace only; the operator scopes its Secret watch to
  those namespaces and refuses Secret references outside them. Empty (default) keeps cluster-wide
  Secret access.
- **Import a part of a cluster:** `import cluster` takes repeatable `--topic <glob>` and
  `--exclude-topic <glob>` flags (`path.Match` syntax, as in `spec.tenancy`). Only matching topics
  are imported, together with the ACLs and MDS role bindings on them, their Schema Registry
  subjects and their mirror topics. Group, cluster and other non-topic ACLs and role bindings come
  along only for principals that hold access to a selected topic; prefixed ACLs are kept when the
  prefix itself matches. Users and quotas are not topic-scoped and are still imported unless
  `--skip-users` / `--skip-quotas` is given. The summary reports what the filter left out.
- **KafkaMirrorTopic (CLI):** declarative Confluent mirror topics. `validate`, `diff`, `apply`,
  `verify`, and `import` handle the new `KafkaMirrorTopic` kind (create and alter only; mirrors are
  never deleted or promoted), `KafkaTopic` is guarded against live mirrors, and `doctor` checks
  Kafka REST reachability, cluster-ID binding, mirror listing, and cluster-link state. The
  `KafkaCluster` spec gains an optional `rest` block (Kafka REST v3 endpoint, auth, TLS). Once a
  `KafkaCluster` sets `spec.rest`, `KafkaTopic` diff/apply/verify read Kafka REST to detect mirror
  topics and fail closed (exit 2) when REST is unavailable. Mirror imports are commonly partial:
  explicitly set mirror configs are not imported (`MirrorConfigNotImported`) and must be reviewed.
- **KafkaMirrorTopic (operator):** the operator reconciles `KafkaMirrorTopic` resources (create and
  alter only; deleting the resource always orphans the Kafka topic), with a validating webhook and
  Kafka REST based status reporting. New operator flags `--mirror-stall-threshold` (default `30m`,
  minimum `1m`) and `--finalizer-verification-timeout` (default `5s`, must be above 0 and at most
  `5m`), exposed in the Helm chart as `mirrorStallThreshold` and `finalizerVerificationTimeout`.
  Samples: `gitops_v1alpha1_kafkamirrortopic.yaml` and `gitops_v1alpha1_kafkacluster_rest.yaml`.
- `KafkaTopic` `deletionPolicy: Delete` verification is best effort: an out-of-band promote or
  failover racing the final check cannot be excluded, so `Orphan` stays the default.
- **Tests:** an end-to-end scenario (`26-mirror-topic`) runs `KafkaMirrorTopic` against two real
  Confluent Server 8.3 clusters joined by a cluster link: `doctor`, create, replication of
  produced records, a paused mirror caught by `verify`, a mirror over an existing normal topic
  rejected, and an `import` round-trip. It runs in a new `cp-8.3-link` e2e matrix cell.

### Changed
- **BREAKING — Secrets must opt in (security):** the operator now only uses a referenced Secret
  (KafkaCluster credentials and TLS material, KafkaTopic schema bodies, KafkaUser passwords) if it
  is labelled `gitops.monedula.dev/credential-source=true`. Before, anyone who could create one of
  these resources could make the operator read any Secret in the namespace and send it to an
  endpoint they chose, even without RBAC to read that Secret themselves. Only someone who can write
  a Secret can label it. **Upgrade:** label every Secret your resources reference
  (`kubectl label secret <name> gitops.monedula.dev/credential-source=true`), or keep the old
  behaviour with `--require-secret-label=false` (chart: `requireSecretLabel: false`). Unlabelled
  references fail with an error naming the Secret and the label; a KafkaUser reports
  `SecretNotLabeled`, and a KafkaCluster's `CredentialSourceUnwatched` condition lists them.
- Go 1.27.4 minimum (`go.mod`); all Go dependencies updated to their latest releases.
- **Operator, `KafkaTopic` finalizer:** the `gitops.monedula.dev/force-finalizer-removal`
  annotation now always orphans: the finalizer is removed with no topic, ACL or schema cleanup,
  even when the cluster is reachable and `gitops.monedula.dev/allow-delete` is set.
- **Operator, `KafkaTopic` finalizer:** with `deletionPolicy: Delete`, the finalizer orphans (no
  topic, ACL or schema cleanup) when another `KafkaTopic` or a `KafkaMirrorTopic` still claims the
  same topic on the same cluster, and emits an `OrphanedToCoClaimant` warning naming it.
- **Operator, `KafkaTopic` finalizer:** new deletion outcomes, reported as warning events with the
  finalizer kept: `MirrorDeleteBlocked` (the topic is a live or stopping mirror), `DeleteBlocked`
  (the co-claimant check or the mirror-state check failed, the Kafka REST client could not be
  built, or the final mirror verification blocked) and `PartialCleanup` (the final verification blocked after ACLs were already revoked;
  the event lists completed and blocked stages).
- **Operator, `KafkaTopic`:** on clusters with `spec.rest`, a Kafka REST outage makes the topic
  not Ready and nothing is applied (fail closed) instead of reconciling without the mirror guard.
- **Mirror guard (CLI and operator):** for a live or stopping mirror topic, or one whose mirror
  state is unknown, ACL prune (`DeleteAcl`) on the literal topic resource is now suppressed as
  well as ACL creation. Prefixed and wildcard ACLs are unaffected.
- **Validated versions:** CI now also runs against Apache Kafka 4.4 (`apache/kafka:4.4.0`, new
  `ak-4.4` cell). It takes over from 4.3 as the Apache cell paired with Confluent Schema Registry
  and run in the end-to-end scenario suite; Apache Kafka 4.3 stays in the adapter integration
  tests. The `compose.apache.yaml` overlays default to `apache/kafka:4.4.0`.

### Fixed
- **Security — tenancy:** an empty-string `spec.tenancy.topicPrefixes[].prefixes` entry is now
  rejected by validation and ignored by enforcement; previously it matched every name and lifted the
  namespace's prefix restriction. A namespace matched by a rule stays restricted even if no usable
  prefix is left.
- **Security — Schema Registry subjects:** subjects a `KafkaTopic` manages (Custom and RecordName
  strategies name them independently of the topic) are now checked against the namespace's
  tenancy prefixes on reconcile and before finalizer deletion (`TenancyDenied`).
- **Security — finalizers:** the `KafkaTopic`, `KafkaAccessPolicy`, `KafkaQuota` and `KafkaUser`
  finalizers only run destructive cleanup for a spec the operator applied (current generation
  reconciled, not refused by validation or tenancy) and that the current tenancy policy still
  allows. Otherwise they leave broker state in place and emit a `CleanupSkipped` event. This closes
  edits to a terminating CR redirecting cleanup, and refused CRs deleting state they never managed.
- **Security — ACL conflicts:** a cross-resource Allow/Deny conflict on one ACL tuple now resolves
  to the Deny, and every owner's `spec.prune` consent (including the conflict loser's) takes part
  in the prune veto, so an Allow policy can no longer override or prune another resource's Deny.
- **Security — non-root manifests:** the quickstart and scenario Kafka / Schema Registry workloads
  and the webhook patch run as non-root with a pinned UID, `RuntimeDefault` seccomp, no privilege
  escalation and all capabilities dropped; the operator pins UID/GID 65532.
- **CLI, `KafkaMirrorTopic` apply:** a mirror create that Kafka REST rejects with a 4xx (for
  example a missing source topic, 404) is reported as `rejected by Kafka REST (<status>)`
  instead of "outcome unknown, re-run diff before retrying".
- **CLI, apply output:** a result whose status equals its action (`Rejected`) is printed once
  (`Rejected KafkaMirrorTopic/...`), not as `Rejected Rejected ...`.
- **CLI, apply output:** apply results now include the operation's message (for example the
  reason a mirror operation was rejected: `message=...` in human output, `message` in JSON/YAML),
  not only for `Rejected` results, and an empty risk is no longer printed as `(risk=)`.
- **CLI, `import`:** a mirror topic whose only explicitly set configs are synced by its cluster
  link no longer gets a `MirrorConfigNotImported` warning or makes the import partial.

## [1.0.0] - 2026-10-09

First stable release. Since 0.1.0 it updates dependencies, backs the documented support matrix
with continuous CI against real brokers, moves the reference documentation to the website, and
fixes the Kustomize install's stale image pin.

### Added
- **Docs:** a *Validated versions* table in the README listing exactly the broker versions CI
  runs against: Apache Kafka 3.9, 4.0, and 4.3 (official `apache/kafka` images), Confluent
  Platform 7.6, 7.9, 8.0, and 8.3, and Confluent Server 7.6 with MDS. Adapter integration tests
  run against every version on each pull request; the full scenario suite runs against a subset
  (Apache Kafka 4.3, Confluent Platform 7.9 and 8.3, and Confluent Server 7.6 with MDS) nightly
  and on every push to `main`. The table is generated from `internal/matrix/versions.yaml`
  (`make matrix-docs`) and CI fails if it is stale. It replaces the previous support claim,
  which no CI job actually exercised.

### Changed
- **Dependencies:** built against the Kubernetes 1.37 client libraries (`k8s.io/api`,
  `k8s.io/apimachinery`, `k8s.io/client-go` 0.36.0 → 0.37.1) and `controller-runtime`
  0.24.1 → 0.25.1; Kafka client `franz-go` 1.21.2 → 1.22.0 (`kadm` 1.19.0, `kmsg` 1.14.0);
  `prometheus/client_golang` 1.23.2 → 1.24.1; `golang.org/x/oauth2` 0.36.0 → 0.37.0;
  `go-logr/logr` 1.4.3 → 1.4.4. CRD schemas are unchanged.
- **Quickstarts:** the CLI and Kubernetes quickstarts now pin Confluent Platform 8.3.1
  (`cp-kafka`, `cp-schema-registry`), up from 8.0.0.
- **Helm chart:** the chart description now lists all six managed kinds.
- **Docs:** the README is now a short overview, and the reference pages under `docs/` (CLI,
  connecting, manifest reference, operator, schemas) are removed. The full documentation,
  including installation, the support matrix, the resource and CLI reference and the comparison
  with other tools, is at [monedula.dev/flock/docs/gitops](https://monedula.dev/flock/docs/gitops/).
  `docs/releasing.md` stays for maintainers.

### Fixed
- **Docs:** corrected the *Alternatives* comparison, which is now
  [How monedula-gitops compares](https://monedula.dev/flock/docs/gitops/concepts/comparisons/)
  in the docs. Confluent for Kubernetes has no
  declarative ACL resource (its access model is RBAC role bindings), JulieOps and kafka-gitops
  manage Confluent Cloud service accounts rather than broker-side SCRAM credentials, and Jikkou
  does not watch or reconcile CRDs, so it is no longer listed as an operator.
- **Docs:** the removed `docs/` pages contradicted the code in places, for example that the CLI
  deletes topics under `deletionPolicy: Delete` with `--allow-delete` (it never plans a topic
  or subject deletion), that IP quotas, RBAC import and `accessBackends` were not implemented
  yet (they are), and that `allow-delete` gates `KafkaRoleBinding` deletion (it does not).
  The website docs state the actual behavior.
- **Kustomize install:** `config/default` and `config/manager` pinned the operator image to a
  stale `0.8.0`, so `kubectl apply -k ...?ref=v0.1.0` did not deploy the release's image. They
  now pin `1.0.0`, and `docs/releasing.md` says to bump the pin before tagging.
- **CLI:** the `operator --enable-webhooks` help text names all five kinds the admission
  webhooks validate; it named only `KafkaTopic`.

## [0.1.0] - 2026-08-20

First public release.

### Added
- **Operator:** concurrent reconciles are backed by in-process serialization scoped to the true
  consistency unit: all writers on one `(KafkaCluster, substrate)` — the Kafka ACL substrate
  (`KafkaTopic`/`KafkaAccessPolicy` reconciles and finalizers, prunes included) and the MDS
  role-binding substrate (`KafkaRoleBinding`, plus the topic-access→RBAC auto-map) — execute one
  at a time per cluster, while different clusters, the two substrates of one cluster, and the
  non-substrate kinds (`KafkaQuota`, `KafkaUser`, `KafkaCluster`) run concurrently. The
  duplicate-identity gate additionally serializes on a per-`(cluster, kind, identity)` lock, and
  **contested** gate verdicts (a cached rival found, or a CR that has never been `Ready=True`)
  are re-confirmed with an uncached apiserver read before going terminal — never on the healthy
  steady-state path, which stays at zero apiserver round-trips. All recheck error directions
  fail safe (requeue rather than mutate; never destroy state a co-claimant may still need). See
  the rewritten Scaling section in `docs/operator.md`.
- **`import cluster --skip-quotas`** — skips quota reconstruction entirely (no
  `DescribeClientQuotas` call), mirroring `--skip-users`/`--skip-schemas` end-to-end: the
  summary reports `Quotas: skipped (--skip-quotas)` (and `quotasSkipped: true` in `-o yaml`/
  `-o json`) instead of a zero count. This is the escape hatch for Confluent Cloud, which
  rejects quota describes outright — previously an import against Cloud failed with no way
  around it — and for clusters whose quotas are externally managed.
- **Operator:** duplicate broker identities now go terminal instead of silently flapping. Even
  with webhooks off (the default install), the `KafkaTopic`, `KafkaQuota`, `KafkaRoleBinding`,
  and `KafkaUser` reconcilers detect a second CR claiming the same broker identity before
  touching any broker state: the **older** CR (earlier `creationTimestamp`; namespace/name
  tiebreak) keeps reconciling normally, while the newer one gets a terminal
  `ValidationFailed`/`DuplicateIdentity` condition naming the winner and never mutates the
  broker. Deleting the winner lets the loser recover at its next periodic resync. Previously,
  two CRs claiming one identity silently overwrote each other's broker state every resync
  (last-writer-wins). With webhooks enabled, duplicates are still rejected at admission; the
  reconciler check backstops the webhook-off install and the admission cache-lag window.
- **Operator:** new flags — `--resync-interval` (periodic re-check cadence for healthy
  resources, default `5m`, minimum `30s`; every per-kind requeue derives from it),
  `--max-concurrent-reconciles` (exposed, but values >1 are **clamped to 1** with a startup
  warning: the cluster-wide ACL/role-binding views assume reconciles of the same kind are
  serialized), and `--metrics-secure` (the metrics endpoint requires TokenReview
  authentication and SubjectAccessReview authorization). Matching Helm values:
  `resyncInterval`, `maxConcurrentReconciles`, `metrics.secure`, and
  `metrics.serviceMonitor.{interval,scheme,bearerTokenSecret,tlsConfig,relabelings,metricRelabelings}`.
  A new scaling section in `docs/operator.md` documents the serialization rationale and what
  to expect at hundreds of CRs.
- **Operator:** new Prometheus counter `monedula_reconcile_terminal_total{kind,reason}` counts
  terminal reconcile outcomes (`DuplicateIdentity`, `TenancyDenied`, validation failures, …) for
  alerting on resources stuck awaiting human intervention. Labels are kind + reason only, so
  cardinality stays bounded regardless of CR churn.
- **`auth.oauth.tokenEndpointCA`** (a `valueFrom` reference) — a dedicated CA trust anchor for
  the OAUTHBEARER token endpoint, so an identity provider serving TLS from a private CA works
  without touching broker TLS settings. The IdP is a different trust domain than the Kafka
  brokers, so this is deliberately separate from (and never derived from) `tls.caCert`.
- Release images are now **multi-arch**: `linux/amd64` and `linux/arm64`.
- **Docs:** an honest support matrix (Apache Kafka and Confluent Platform are continuously
  CI-validated; Confluent Cloud is untested; MDS/RBAC is a Confluent Platform-only component)
  and day-2 operations guides: multi-environment promotion, dual-backend (`[acl, rbac]`)
  access-revocation semantics, the managed-scope edge for hand-created ACLs, and
  single-owner-per-principal pipeline guidance. Also corrects a wrong claim that MDS/RBAC
  works against Confluent Cloud (Cloud RBAC is a different, unimplemented API).
- **New resource: `KafkaUser`** — declaratively manages a Kafka SCRAM principal (username,
  mechanism, iteration count, and password), supported by the CLI, the Kubernetes operator, the
  admission webhook, and `import cluster`. A `KafkaUser`'s observable identity is
  `(username, mechanism, iterations)` — Kafka's SCRAM-describe API never exposes the password
  itself, so passwords are never part of drift and rotation is purely event-driven instead.
  - **CLI**: `validate`/`diff`/`apply` support `KafkaUser` with identity-only diff, scoped to the
    declared mechanism (an undeclared live user, or an extra live mechanism left over from a
    partially-applied mechanism swap, is invisible — never reported as drift, never pruned).
    Passwords resolve from `valueFrom.env`/`valueFrom.file` at **execute time**, immediately before
    the SCRAM upsert call, and never appear in rendered plan output. A mechanism change compiles to
    one `Medium`-risk operation that upserts the new mechanism and then deletes the old one. The
    new `apply --rotate-passwords` flag re-resolves and re-upserts the password of every declared,
    in-sync `KafkaUser` from its configured source (users with identity drift are rotated
    regardless); it composes with `--dry-run` like any other operation.
  - **Operator**: a `KafkaUserReconciler` manages the SCRAM credential end-to-end. Referenced
    passwords (`valueFrom.secretKeyRef`) rotate when the source Secret's `resourceVersion` changes,
    tracked in `status.appliedPasswordRef`. An operator-only `spec.password.generate: {}` mode
    provisions and owns a Secret named `<name>-kafka-credentials` (created *before* the SCRAM
    upsert, so a crash can't leave an unrecoverable credential); the password is regenerated only
    when that Secret is deleted, and a pre-existing, non-owned Secret at that name is never adopted
    or overwritten. The finalizer deletes the declared mechanism's credential under
    `deletionPolicy: Delete` (the default for this kind) — ungated, since deleting the CR is itself
    the explicit action. New Prometheus gauges `monedula_managed_users` and
    `monedula_kafka_user_drift_detected`.
  - **Webhook**: rejects a duplicate `(cluster, username)` identity and a `clusterRef` or
    resolved-username change (closing the gap the CRD's always-on CEL immutability rule leaves
    around an unset→set update to a non-`metadata.name` value); deletion is never blocked.
  - **Import**: `import cluster` reconstructs one `KafkaUser` manifest per live username (preferring
    `SCRAM-SHA-512` when both mechanisms are present), with a placeholder
    `KAFKA_USER_<NAME>_PASSWORD` env-var reference standing in for the password — Kafka never
    exposes SCRAM passwords, so the import summary carries an explicit unrecoverability warning.
    The connecting principal's own credential is skipped by default (self-lockout risk); pass
    `--include-connecting-user` to include it, or `--skip-users` to skip credential reconstruction
    entirely.
  - **Scenario 25** (`scenarios/25-kafka-user`) exercises the full story end-to-end: a `KafkaUser`
    provisions a SCRAM credential and a `KafkaTopic`'s `access` block grants that principal `Write`,
    asserted against a real broker in both CLI and k8s modes.
- **BREAKING (behavior): identity fields are now enforced immutable by the
  apiserver, with or without webhooks.** Webhook-off installs that previously
  accepted an identity rename (silently orphaning broker state) now get an
  apiserver rejection. `x-kubernetes-validations` CEL rules baked into the CRDs
  enforce `KafkaTopic.spec.topicName` (immutable once set) and
  `spec.clusterRef.name`, `KafkaAccessPolicy.spec.clusterRef.name`,
  `KafkaQuota.spec.entity`, and the `KafkaRoleBinding` identity set
  (`clusterRef.name`, `principal`, `role`, `scope.type`) — the default install
  (webhooks off) can no longer silently orphan broker state by renaming an
  identity field. The topic webhook also gained the `clusterRef` immutability
  check it was inconsistently missing, and the policy/quota webhooks gained
  matching `clusterRef` checks.
- **Operator:** a failed Schema Registry global-compatibility read now
  surfaces as an informational `SchemaRegistryDegraded` condition on the
  affected `KafkaTopic`, instead of silently falling back to the legacy
  first-set classification with no visible signal.
- **Operator:** `SharedACLsRetained`/`SharedRoleBindingsRetained` events now
  name up to three co-owning resources (`Kind/namespace/name`), with an
  "and N more" overflow, instead of just announcing that tuples were retained.
- **Operator:** `KafkaQuota` and `KafkaRoleBinding` gain the same
  `monedula_kafka_quota_drift_detected`/`monedula_managed_quotas` and
  `monedula_kafka_rolebinding_drift_detected`/`monedula_managed_rolebindings`
  Prometheus gauges the other kinds already export, with lifecycle cleanup
  when a resource is deleted.
- Initial public release.
- Declarative management of Kafka **topics**, **ACLs**, **access policies**, **quotas**
  (user + IP), **schemas** (Schema Registry), and **RBAC role bindings** (Confluent MDS) from
  Kubernetes-style YAML manifests.
- **CLI** (`monedula-gitops`): `validate`, `diff`, `verify`, `apply` (with `--dry-run` and opt-in
  `--prune`), `import cluster`, and `doctor` connectivity/readiness checks.
- **Kubernetes operator**: reconciles `KafkaTopic`, `KafkaAccessPolicy`, `KafkaQuota`, and
  `KafkaRoleBinding` custom resources, with validating admission webhooks, reconciliation modes,
  finalizers/deletion policies, and status conditions.
- **Authentication**: SASL/SCRAM, SASL_SSL, mTLS, OAUTHBEARER, and Confluent MDS/RBAC.
- Distribution via prebuilt binaries (GitHub Releases), Homebrew tap, Docker image, and Helm chart.
- Released images are stamped with version/commit/date, and the Helm chart version follows the
  release tag.
- **Schema Registry TLS:** `spec.schemaRegistry.tls` configures private-CA HTTPS to Schema
  Registry, with the same shape as `spec.tls`/`authorization.mds.tls` (`caCert` `valueFrom`,
  optional client cert/key, dev-only `insecureSkipVerify`). SR TLS secrets participate in the
  operator's rotation-watch index like the Kafka/MDS ones.
- **`doctor`** gains an MDS authenticate + list-roles preflight check when `authorization.mds` is
  configured, instead of only proving that a client could be constructed.

### Changed
- **Operator:** Kubernetes Events are now written through the **`events.k8s.io/v1` API** (the
  deprecated corev1 event recorder is gone, and the `.golangci.yml` suppression that deferred
  the migration with it). `kubectl describe` and `kubectl get events` show the same events as
  before (the apiserver mirrors the two groups); what does change observably: each event now
  carries a populated `action` (`Reconcile` on the reconcile path, `Finalize` on the
  deletion/finalizer path), the emitting controller is reported in the
  `reportingController`/`reportingInstance` fields instead of `source.component`, and repeats
  are aggregated as event **series** (`count`/`series.count` semantics differ slightly). The
  controller names are unchanged (`kafkatopic-controller`, …), but a field selector keyed on
  `source.component` must be re-keyed to `reportingController` to keep matching. **RBAC:** the manager ClusterRole now needs
  `events.k8s.io` `events` `create;patch` instead of core-group `events` — regenerated
  `config/rbac/role.yaml` and the Helm chart already carry the change, but hand-rolled RBAC
  must be updated or the operator logs event-write failures (reconciles are unaffected). The
  leader-election Role keeps its core-group events grant (controller-runtime's leader election
  still emits corev1 events).
- **BREAKING (operator):** `--max-concurrent-reconciles` values >1 are now **honored** for all
  six kinds (previously silently clamped to 1 with a startup warning) and **require
  `--leader-elect`** — the serialization that makes concurrency safe is in-process locking, so a
  second active replica would race it. The operator now refuses to start with >1 and no
  `--leader-elect` (exit code 2), and the Helm chart fails at template time when
  `maxConcurrentReconciles > 1` with `leaderElection.enabled=false`. Deployments that were
  passing >1 without leader election previously ran (clamped); they now fail at startup —
  enable leader election or set concurrency back to 1. Note that >1 parallelizes work across
  clusters, across substrates, and for the non-substrate kinds; same-cluster ACL/role-binding
  writers still serialize (see `docs/operator.md` Scaling).
- **Schema Registry / MDS clients:** idempotent **read** requests now retry transient failures
  (HTTP 429/5xx and transport errors) up to 3 attempts with jittered exponential backoff,
  honoring a server's `Retry-After` (capped at 30s) — a blip during a diff no longer fails the
  whole run. **Writes are never retried**: a mutation that reached the server but lost its
  response must not risk being applied twice.
- **Import:** `import cluster` now skips Kafka/Confluent internal housekeeping topics (`__*`
  such as `__consumer_offsets`, plus `_schemas` and `_confluent*`) by default; pass the new
  `--include-internal` flag to import them too.
- **CLI:** the hidden `e2e` command accepts `--cluster-config-file` like every public command;
  `--cluster-config` remains as a deprecated alias.
- **Helm chart:** the `logLevel` value's default moves from `error` to `warn`,
  matching the CLI's default. Pass `--set logLevel=error` to restore the old
  quiet-by-default behavior.
- **Operator:** with `--enable-webhooks`, `/readyz` now also gates on the
  webhook server having started, so a pod is only marked Ready once it can
  actually serve admission requests — previously a premature-Ready pod could
  black-hole CR create/update traffic during rollout, since the webhooks are
  installed with `failurePolicy: Fail`.
- **BREAKING:** `tls.caCertRef` (`{name, key}`, operator-mode only) is replaced by `tls.caCert`
  (a `valueFrom` reference), matching `clientCert`/`clientKey`. The CLI can now resolve a private
  CA from `file`/`env`/`inline`; operator mode continues to use `secretKeyRef`. Migrate:
  `tls.caCertRef: {name: my-ca, key: ca.crt}` → `tls.caCert: {valueFrom: {secretKeyRef: {name: my-ca, key: ca.crt}}}`
  (operator mode), or `tls.caCert: {valueFrom: {file: certs/ca.crt}}` (CLI mode).
  `insecureSkipVerify` remains a documented dev-only escape hatch.
- **BREAKING:** Multi-tenancy is now enforced uniformly across all data-plane kinds. The
  `allowedNamespaces` allow-list now also applies to `KafkaQuota` and `KafkaRoleBinding` (previously
  topic/policy-only), and prefix-restricted namespaces are further constrained: consumer group names
  are prefix-checked like topic names, `KafkaAccessPolicy` rules on `cluster`/`transactionalId`/
  `delegationToken` resources are denied, and cluster-scoped `KafkaRoleBinding`s (e.g. `SystemAdmin`)
  are denied. If you use prefix-restricted namespaces, audit existing group names and cluster-scoped
  role bindings before upgrading — previously-allowed resources may now be rejected with
  `TenancyDenied`.
- **BREAKING (behavior):** `RemoveQuota` is now `RiskMedium`/`GateDestructive` — it authoritatively
  deletes a live quota (unthrottling a client) and was the only such deletion with no approval
  gate. Removing a quota now requires `--allow-destructive` (CLI) or the
  `gitops.monedula.dev/allow-destructive: "true"` annotation (operator), matching
  `LowerSchemaCompatibility`/`DeleteSubject`.
- **BREAKING (behavior):** declaring a subject's compatibility below the Schema Registry's global
  default on its **first** set is now a gated `LowerSchemaCompatibility`, not an ungated Raise —
  the effective starting point for an unset subject is the registry's global default, fetched
  once per run, and the diff/apply `Message` now notes the inherited baseline it was compared
  against. If the global level can't be determined, the previous (ungated Raise) behavior applies.
- **BREAKING (behavior):** `KafkaRoleBinding.spec.deletionPolicy` now defaults to `Delete`
  (previously `Orphan`), matching `KafkaAccessPolicy` and `KafkaUser` — the compiled MDS role
  bindings are this CR's entire reason to exist. Deleting a `KafkaRoleBinding` that omits
  `deletionPolicy` now removes its MDS role binding(s) (subject to the co-ownership shield: a
  binding still desired by another live CR is retained). This is **ungated** (no `allow-delete`
  needed), same as `KafkaUser`. To keep the old orphan-on-delete behavior, set
  `deletionPolicy: Orphan` explicitly.
- **CLI:** the default `--log-level` is now `warn` (previously `error`), so role-name typos and
  `RBACCoarsened` warnings are visible without extra flags. Pass `--log-level error` to restore
  the old quiet-by-default behavior.
- **CLI:** `--cluster-config-file` gains the `-c` shorthand.
- Ctrl-C (`SIGINT`) now cancels in-flight Kafka/MDS/Schema Registry admin calls promptly instead
  of blocking until the operation completes; partial results are still rendered where applicable.

### Fixed
- **Operator:** latent cross-kind races between controllers sharing one cluster's ACL or MDS
  state are closed by the new per-`(cluster, substrate)` locks — these existed even at
  reconcile concurrency 1, because different kinds run in separate goroutines. In rare
  interleavings, the `KafkaTopic` and `KafkaAccessPolicy` controllers (or the topic RBAC
  auto-map and the `KafkaRoleBinding` controller, on MDS) could each build their cluster-wide
  view from independent snapshots and transiently revoke an ACL/role binding the other had just
  created (healed at the next resync); in the worst case, a stale prune-consent snapshot could
  **permanently delete an unmanaged, out-of-band ACL** despite a live `prune: false` veto.
  Each view-build→apply span is now atomic per cluster+substrate.
- **CLI:** `diff`/`verify`/`apply` now read live state **only for the kinds the loaded
  manifests declare**, mirroring the gating that already existed for Schema Registry, MDS,
  and SCRAM reads. Previously topics, ACLs, and client quotas were always read up front, so a
  least-privilege credential failed on kinds it never manages — on Confluent Cloud, where API
  keys cannot `DescribeClientQuotas`, the unconditional quota read failed **every** apply with
  `CLUSTER_AUTHORIZATION_FAILED`, even for topic-only manifest sets. A topics-only pipeline now
  needs no ACL/quota describe rights at all. Skipping a read cannot change the computed plan:
  every per-kind diff (including prune candidacy) derives from the desired set, so an
  undeclared kind produces zero operations either way. `doctor` intentionally still probes the
  broker permission surface unconditionally.
- **Loader:** a manifest file passed via `-f` both directly and through its containing
  directory is now loaded once (inputs are deduped by absolute path, regardless of argument
  order) — previously it was loaded twice and tripped a spurious duplicate-identity validation
  error.
- **Operator:** the data-plane controllers (`KafkaTopic`, `KafkaAccessPolicy`,
  `KafkaQuota`, `KafkaRoleBinding`) now watch `KafkaCluster` and reconcile
  promptly when a referenced cluster appears or its spec changes, instead of
  waiting out error backoff (up to ~16m) or the 5-minute resync; status-only
  cluster updates are filtered out so the cluster controller's own resync
  writes don't storm every dependent. The role-binding controller's
  `MDSNotConfigured` branch also requeues on the resync interval as a
  fallback, so adding `authorization.mds` to a cluster can no longer leave
  role bindings permanently wedged.
- **Operator:** tenancy can no longer wedge deletion — the topic webhook skips
  its tenancy check for objects that already have a `deletionTimestamp`, so
  tightening tenancy after a topic exists can never make it undeletable.
- **MDS:** `ListRoleBindings` now only treats a 404 role lookup as "no one holds this role" — any
  other error (401/403/5xx/network) now surfaces instead of being silently skipped, so an MDS auth
  failure or outage can no longer produce a silently wrong empty diff.
- **Loader:** manifest decoding is now strict — unknown fields (e.g. a typo'd `configs:` instead of
  `config:`) now fail loudly instead of being silently dropped and producing a different desired
  state that still passed `validate`.
- **Operator:** finalizer deletion (`deletionPolicy: Delete`) now respects cross-CR ACL/role-binding
  co-ownership — deleting one `KafkaTopic`/`KafkaAccessPolicy`/`KafkaRoleBinding` no longer revokes
  tuples that another live CR still desires. The delete path subtracts still-desired tuples using the
  same cluster-view aggregation the prune path uses, and never falls back to deleting the full set if
  that view cannot be built.
- **Operator:** deleting one half of a duplicate-identity pair can no longer destroy the surviving
  claimant's broker state — the `KafkaUser` and `KafkaQuota` finalizers now skip broker-side cleanup
  (removing only the finalizer, with an `OrphanedToCoClaimant` event) when another live same-kind CR
  still claims the same identity, whichever side is deleted first. Previously, deleting the loser of
  a duplicate `KafkaUser` pair (the natural remediation for `DuplicateIdentity`) deleted the shared
  SCRAM credential and broke the principal's authentication until the winner's next resync; deleting
  the losing duplicate is now the safe remediation.
- **Import:** schema subject reconstruction is now verified like ACL/RBAC import — per-slot subject
  strategies (matching a key subject no longer overwrites the value slot's detected strategy),
  topics with mixed strategies fall back to explicit schema files with a warning, and a round-trip
  verify recompiles each generated manifest's subjects and falls back to explicit representation on
  any mismatch, so import never emits a manifest that would silently mutate the registry on
  `apply`. A key subject whose compatibility diverges from the value subject's now warns instead of
  being silently folded into one compatibility setting.
- **Import:** topic `metadata.name`s that aren't valid Kubernetes object names (Kafka topics with
  underscores or uppercase letters) are now slugged to a DNS-1123-compliant name with deterministic
  disambiguation; `spec.topicName` always carries the real Kafka name. `KafkaQuota` manifest naming
  now distinguishes default-entity sentinels from literal entity names and disambiguates like
  topics, so two distinct quota entities can no longer collide and overwrite each other's output
  file.
- **franz client:** the OAUTHBEARER token fetch is now timeout-bounded (10s) — a hung identity
  provider can no longer block the SASL handshake indefinitely. `ListTopics` now issues a single
  batched `DescribeTopicConfigs` request for all topics instead of one round-trip per topic
  (per-topic error semantics and result ordering are unchanged).

[Unreleased]: https://github.com/monedula-dev/monedula-gitops/compare/v1.3.0...HEAD
[1.3.0]: https://github.com/monedula-dev/monedula-gitops/compare/v1.2.0...v1.3.0
[1.2.0]: https://github.com/monedula-dev/monedula-gitops/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/monedula-dev/monedula-gitops/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/monedula-dev/monedula-gitops/compare/v0.1.0...v1.0.0
[0.1.0]: https://github.com/monedula-dev/monedula-gitops/releases/tag/v0.1.0
