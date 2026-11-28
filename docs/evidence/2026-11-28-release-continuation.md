# November 28 release continuation

**Production verdict: NOT READY.**

## Forensics and Kafka

The read-only frozen-cohort audit verified all 16 checksums. It reproduced
21,665 committed records with unique transaction IDs, 10,415 missing scores,
3,563 differing scores and 37 differing alert decisions. The independent
oracle counted 917 alerts. The retained 58,468-record export also matched its
recorded SHA-256, `1cd00d52b2a0f24125d3bec696c27bfa8bef92e1e906e29241b8f501e53ec618`.
The historical isolated replay reconciled all 58,468 scores and 2,430 alerts.
The original incident trigger remains unproven. [Evidence and replay procedure](../production-readiness.md#full-retained-kafka-cohort)

The archived `1127c`, `1127e`, `1127f` and `1127g` tarballs matched the
four SHA-256 values in the [previous checkpoint](2026-11-27-release-continuation.md).

Production Kafka consumers now disable automatic offset reset after an explicit
assignment and abort if an automatic-reset error arrives during retry polling.
This covers the window between checking the broker range and fetching, including
retention that advances while the consumer is backing off. New group assignment
still explicitly resolves the earliest retained position. The focused suite
passed 68 tests. The database-outage integration test now uses the production
consumer configuration. The Kafka change is commit
`62f30635704b7bfcd5ff06356595989f678f351b`.

The first full Windows unit run passed 744 tests, skipped two and failed
the graceful-shutdown test. Its mocked Kafka factory still accepted only
the original positional argument. The corrected mock checks the explicit
offset policy and the existing shutdown assertions passed on the targeted
rerun. A full rerun was started after the correction.

The default Docker build context and Git ignore rules now exclude local
backup material. The Docker context also excludes logs, agent state, AWS
configuration and key files. CI now also scans the checked-out commit for
secrets with Trivy. The equivalent local scan found zero matches at the Kafka
fix commit. A pathname audit of reachable Git history
found only the example environment file among the credential and backup paths
checked. Bandit passed at medium severity and above.

## Release evidence

| Gate | Evidence |
| --- | --- |
| Hosted CI | Draft PR #49 at `4649b071236488fd3b20479fbf1b5dac0f0c7ae1` had 16 successful checks and the expected draft publish skip when queried. This is the starting revision. |
| Requirements | The [AIML-01 matrix](../aiml-01-completion.md) records implementation and verification by requirement. The original assignment is absent from the checkout. The checked-in stack names React while the audited dashboard uses Streamlit. |
| Model | XGBoost champion `baseline-9fdad27ea3b0` achieved chronological validation PR-AUC 0.2992 and ROC-AUC 0.8464. At threshold 0.1280620843, precision was 0.3136, recall 0.3930 and F1 approximately 0.3488. The GraphSAGE challenger achieved PR-AUC 0.2021. [Model evidence](../../reports/model_v1_vs_v2.md) |
| Sustained workload | The interrupted rehearsal produced a complete main-1 baseline of 17.202–21.432 HTTP requests/s under 10 Kafka events/s, zero HTTP errors, timeouts and duplicate responses, two records peak sampled lag and 76,968 reconciled scores. It recorded 59% CPU p95, 13.25% peak memory and 32% peak filesystem usage. The different-kernel baseline is historical. [Per-pattern latency and audit](2026-11-27-release-continuation.md) |
| Image security | The prior exact-image review has 22 distinct High findings and zero Critical findings. Open rows require remediation or scoped acceptance on the eligible deployment digests. [CVE disposition](../capacity-cve-disposition.md) |
| Recovery | Archived hosted cold backup, restore and rollback took 2, 31 and 10 seconds respectively on the two-transaction synthetic fixture, with matching offsets, scores and state. Private recovery on final release digests is pending. |
| Manifests | The production Compose overlay rendered nine services with fixture environment values. Local Kustomize rendered six deployments, five services, four PVCs and a drift CronJob. No Kubernetes cluster was changed. |
| Candidate serving image | The Linux amd64 image built locally and produced manifest `sha256:f8de563064c255f0558d39f1d753f6fea9341c586ed7cbe3bca26bdf346a95ce` in the loopback registry. The saved archive SHA-256 is `a79cc923cae57e79a19955e9a23ca8f2a73cce6327255b20fc72aca77c3cf3bd`. Security inventory and guest-side verification remain open. |
| Cloud | The Compute Engine API returned `TERMINATED` for the 8-vCPU capacity VM and the 4-vCPU rehearsal VM in `us-central1-a`. The capacity VM has automatic `STOP` after 14,400 seconds. Two 100 GB balanced disks are retained, with no reserved addresses listed. The documented disk estimate is US$20/month (about US$0.67/day). The project is billing-enabled. The owner confirmed active trial coverage and approved a cumulative US$2.10 Welcome-credit cap for the next capacity run, with existing disk retention separate. |

## Continuation

Build and scan the amended Linux serving candidate and record its immutable
digest before staging. The rehearsal driver compares its manifest against the
guest inventory. Keep the previous manifest and image evidence intact and bind
the new run to the verified manifest for its own image set.

Run main-1, release-1, release-2 and main-2 on the approved 8-vCPU guest in
one maintenance window, with the operator guard and Compute Engine STOP in
place. Verify actual OPENED and CLOSED message delivery, restore and rollback
on the release digests, and the public ingress and live cohort only after the
applicable gates pass. [Capacity runbook](../capacity-rehearsal-approved-run.md)
