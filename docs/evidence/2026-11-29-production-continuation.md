# November 29 production continuation

Production remains blocked. The previous restricted run reached bootstrap.
Its authorization is spent, and its containers, credentials, staging
files, cleanup timer and shared registry state still require guest receipts.

## Release and package findings

The later `release-1128f` four-trial result reconciled 108,000 Kafka scores
and passed the sustained comparison for that manifest. The earlier
`release-2` failed during warmup. Its retained samples show a transient
Kafka startup flag, clean measured HTTP requests, and no observed restarts.
They lack the failed request timestamp and exception class. Treat Kafka
startup as a correlation. The newer rehearsal already records timeout
class and start time. New runs also reject other warmup errors and keep
synthetic drift input and reports inside their session evidence directory.
[Capacity evidence](2026-11-28-release-continuation.md)

The candidate Dockerfile updates CPython to the official 3.11.18 slim
Trixie base. The upstream release includes TLS trust, archive-filter and
other security fixes. Confirm the linked libraries and scan results on
built Linux/amd64 images. The interpreter update does not by itself
resolve the three Debian package findings.
[CPython release](https://www.python.org/downloads/release/python-31118/)
[Official image tags](https://github.com/docker-library/official-images/blob/master/library/python)

| Unresolved High | Trixie status | Fixed Debian package line |
| --- | --- | --- |
| CVE-2026-54369 (`libacl1`) | Vulnerable at `2.3.2-2`. Tracker indicates a future stable point-release update. | Forky/Sid `2.4.0-1`. [Debian tracker](https://security-tracker.debian.org/tracker/CVE-2026-54369) |
| CVE-2025-69720 (`ncurses`) | Vulnerable at `6.5+20250216-2`. | Forky/Sid currently `6.6+20260608-2`. [Debian tracker](https://security-tracker.debian.org/tracker/CVE-2025-69720) |
| CVE-2026-119379 (`libsqlite3-0`) | Vulnerable at `3.46.1-7+deb13u2`. | Forky/Sid currently `3.54.1-2`. [Debian tracker](https://security-tracker.debian.org/tracker/CVE-2026-119379) |

The last retained signed Trixie/backports probe found no fixes. Bookworm
also remains vulnerable to all three. Forky/Sid has package fixes and would
change the release support baseline. Ubuntu 24.04 LTS fixes ncurses but
still lists SQLite as vulnerable. A maintained minimal glibc image is
another qualification candidate. Chainguard lists Python 3.11 under
restricted tags. Alpine would require validating musl support for the
pinned native dependencies. For any replacement, verify Python, OpenMP,
XGBoost, PyArrow, Feast, PostgreSQL, and SQLite linkage, the runtime UID and
tooling, and repeat the full scan, recovery and parity checks. Moving
MLflow to PostgreSQL would change the MLflow data path while SQLite
could still be present in the root filesystem.
[Ubuntu ncurses](https://ubuntu.com/security/CVE-2025-69720)
[Ubuntu SQLite](https://ubuntu.com/security/CVE-2026-119379)
[Chainguard Python versions](https://images.chainguard.dev/directory/image/python/versions)

The frozen inventory remains 13 High, zero Critical, with eight
mitigations carrying residual risk, two nonapplicable in the audited
scope and three unresolved. Use the new manifest's unfiltered results for
any future decision. [Frozen dispositions](../release-image-security.md#frozen-capacity-manifest-disposition)

## Candidate verification

All 16 applicable hosted checks passed at
`95e58e7266335162f38fd6a1c3fa3522237b2dd5`. Ruff passed, and strict mypy
reported zero issues in 122 source files. Linux unit tests reported 731 passed and 11
skipped, and PostgreSQL/Kafka/Redis integration reported 54 passed.
The pip-audit, Bandit, and Trivy CI checks and the expiry gate passed.
The draft-PR GHCR publication job was skipped.
[Hosted regression and security CI](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46225367766)

The isolated Linux/amd64 inventory rebuilt all nine roles. The five
Python images report CPython 3.11.18. The serving probe reports
Expat 2.9.0 and a linked Debian SQLite 3.46.1. All four enabled Python
roles retain the same 13 distinct High CVEs. The disabled retraining
role reports 22 distinct High CVEs, and Kafka, PostgreSQL, Redis and
Caddy report zero High findings. All nine report zero Critical.
No fixed version is listed for the three unresolved serving findings.
The exact manifest references, raw inventory and runtime probes are in
the workflow artifacts. These digests are independent of the frozen
capacity run. [Unfiltered image inventory](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46225367882)

Hosted coordinated recovery, Kafka compatibility, Feast parity and
the short benchmark passed. Local Windows unit tests reported 754
passed and three skipped in the existing environment. Strict mypy in
that environment reported three missing Redis type declarations with
its older Feast/Redis dependencies. The hosted pinned-environment
mypy passed. Local focused capacity tests reported six passes. The
synthetic PowerShell forensic suite passed eight cases, Bash syntax
passed, and offline Compose confirmed that drift uses session-scoped
bind mounts and Caddy binds only to loopback. The first candidate
commit failed Ruff on a line-length error, fixed before the successful
hosted run. [Initial CI](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46224965742)
[Recovery](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46225367775)
[Kafka](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46225367768)
[Feast](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46225367813)
[Short benchmark](https://github.com/manojkumargudge/real-time-fraud-detection-platform/actions/runs/46225367851)

Offline re-evaluation of the checksum-verified `release-1128f` archive
passed all three relative sustained gates. Across the four archived
trials, Kafka commits matched log ends, the oracle reconciled 108,000
scores with zero differences, and the reported DLQ count was zero.
The new candidate still needs its own full sustained acceptance.

## Read-only cloud checks and outstanding teardown

Compute Engine listed both instances in `us-central1-a` as `TERMINATED`.
The capacity VM retains `13800 STOP` and its November 28 start timestamp.
The rehearsal VM retains `28800 STOP` and its November 25 start timestamp.
Two retained disks were `READY`. Global snapshot listing returned zero
rows. The beta regional snapshot list for `us-central1` also returned zero
rows. Global operation history returned successful `DONE` deletions for
snapshot IDs `9178267495950640475`, `6619120904895388832`,
`5028714731597650410` and `4341973602978418240`. The insert for the second ID reported
`OPERATION_CANCELED_BY_USER` in the current operation readback, and its
delete completed without error. Regional storage location and regional
resource scope are distinct. The project listed no reserved addresses or
forwarding rules. The sole effective capacity NIC ingress allow was TCP
22 from the IAP range. The Cloud Logging search returned no matching
cleanup or teardown markers for the capacity instance. No cloud
mutations were performed.

An earlier offline inspection stopped at ext4 `needs_recovery`. The
later retained `r20261129002319` receipt records approved journal replay
on a disposable copy, followed by a read-only, non-boot reattachment and
completed inspection. The consistency check reported free-block and
inode count differences, so use the recorded container metadata and
launcher observations within that inspection scope. The copied Docker
metadata contains ten original demo containers with `Running=false`,
`unless-stopped`, and `manually_stopped=false`. Both recovery projects
had zero matching container records in the inspected data root. Docker,
its socket, and containerd had boot enablement links. A normal start may
relaunch the original demo. The driver verified disposal and recorded
the retained VM state at 00:42:53 UTC (06:12:53 IST). Independent listings
found no forensic instances, disks, snapshots or firewall rules.

| Retained local receipt under `tmp/` | SHA-256 |
| --- | --- |
| `fraud-portfolio-forensic-1129-r20261129002319.log` | `9e2d50e8a4206ee29aafe6afff002c12e4fcca260fe12f3e93833c429e0c3236` |
| `portfolio-forensic-r20261129002319-independent-disposal.log` | `c7fbf5d0b29d98af283a9ad23cf57d0cb416e979ca7fb62a0796e67e37f19e59` |

Keep the capacity VM stopped. Validate a reversible boot-isolation plan
on a disposable copy before a separately approved maintenance boot, or use
a fresh isolated target for acceptance. Retain the original disk, registry
and logs. Obtain targeted approval for cleanup after readback identifies
the exact containers, volumes, networks, credential and staging paths,
cleanup timer and loopback registry state. Export the post-cleanup receipt
for all three Compose projects and confirm stop independently.
The workspace also retains the original closeout and forensic result
notes under `docs/evidence/2026-11-29-portfolio-*.md`.
[Prior closeout on PR #49](https://github.com/manojkumargudge/real-time-fraud-detection-platform/pull/49#issuecomment-7246467375)

## GCP acceptance sequence

1. Record the approved project, operator and stop observer, spending cap,
   eligible credits, window and cleanup deadline. Resolve the retained
   guest boot gate or obtain approval for a fresh isolated target. Confirm
   quotas, least-privilege OS Login/IAP and runtime service accounts, no
   unnecessary metadata permissions, explicit ingress rules and automatic
   STOP. Stage checksum-verified synthetic fixtures, model and Feast seed,
   immutable image digests and rollback manifests. Verify all enabled
   Linux/amd64 images, host packages and full CI. Keep retraining disabled.
2. Render Compose using digest overrides and the private profile. Verify
   only loopback Caddy is published, application identities and capabilities
   match the runbook, and health and metadata isolation pass. Use short-lived
   scoped secrets and IAP forwarding. Verify certificate trust, hostname,
   HTTP path allowlist, missing and invalid API key rejection, and dashboard
   sign-in and logout. Verify permitted analyst access and unauthorized
   access denial. Probe reachability from an independent external client.
3. Run the authenticated score and identical replay via `deploy/verify.sh`.
   Publish a hashed, deterministic Kafka cohort to a fresh project and group.
   Export per-partition offsets and log ends before and after. Require all
   commits at log end, zero missing or duplicate IDs and zero DLQ. Reconcile
   PostgreSQL scores, decisions, model version and alert rows against the
   independent oracle using exact IDs and digests. Exercise consumer restart
   and replay against isolated synthetic state.
4. Verify Feast UID/card feature bytes, values, timestamps and TTL behavior
   in Redis against the reference path. Confirm AOF policy and zero pending
   journal after drain. Exercise retry after a partial feature write. Check
   MLflow champion alias and artifact checksum before and after rollback.
5. Verify a synthetic alert appears in the authenticated dashboard and check
   case review persistence and audit trail. Run a healthy and a drifted
   synthetic window with retraining disabled, confirm the expected monitor
   signals and report artifacts, and verify the timer. Trigger a controlled
   synthetic incident and retain both OPENED and CLOSED receipts for the
   same policy and incident before acknowledging them.
6. Run `deploy/run-capacity-rehearsal.sh` on the approved host with a matched
   baseline and exact candidate digests. Keep four fresh trials in
   main/candidate/candidate/main order, 60-second warmups, 600-second
   measurements, spread 1/4/8 and hot-card 8, and concurrent Kafka and
   maintenance workloads. Require zero errors, timeouts and duplicates,
   exact reconciliation for each 27,000-score Kafka cohort, minimum 95%
   relative throughput at spread 1/8, maximum 110% relative spread-1 p95,
   and at most 70% candidate CPU p95, memory peak and disk peak. Retain
   failed trials and correlate request timestamps, exception types, proxy
   logs, Kafka lag, pool waits, I/O and restart counters before any retry.
7. Quiesce ingress and writers and capture the coordinated checkpoint.
   Restore into fresh volumes and compare Kafka offsets, PostgreSQL/Redis
   digests, journal and DLQ state, and champion bytes. Induce the documented
   failure, restore known-good digests and re-run authenticated smoke.
   Require zero lost committed synthetic transactions in the quiesced
   test and record observed RPO/RTO against the release owner's approved
   targets. Stop on any failed gate. Export redacted,
   checksummed evidence and verify disposal of authorized temporary resources,
   credentials and access. Independently read back VM state and STOP settings.

The four capacity repeats alone require 176 minutes at the specified
timings. Budget a separate window for preflight, reconciliation, recovery
and teardown. Reuse a result only when its manifest and qualification scope
match the candidate and the release gate accepts the retained evidence.

## Public HTTPS and DNS design

Keep the initial acceptance private. Use this design for public cutover.
Provision a separate gateway listener on the backend's private interface.
Use a global external HTTPS Application Load Balancer with Certificate Manager DNS
authorization and a private Compute Engine backend. Use a static frontend
address. Verify the managed certificate is active and the protected
gateway passes acceptance before pointing the public DNS A record at
the frontend. Publish AAAA only after validating an IPv6 frontend.
Route the dashboard via an identity-restricted IAP backend service
and retain the application's analyst
authentication. Keep the scoring endpoint private by default. If external
machine clients are required, use a separate identity-protected backend
with service-identity authorization and retain the scoped application key
and rate limits. Validate the signed IAP assertion audience on protected
backends. Expose a minimal health path to Google probes only. Configure the
backend firewall for the documented proxy and health-check ranges on the
gateway port and IAP SSH on its separate approved source range.

Backend instances have no public IP. Kafka, PostgreSQL, Redis, Feast,
MLflow, monitoring and administrative routes stay on private networks.
Scope service identities and secret access by role. Use HTTPS to the
backend with a backend authentication configuration, a trusted issuer
and the expected SNI and SAN. Test Streamlit
WebSockets and trust chains, and validate anonymous denial, wrong identity,
wrong host, direct-origin denial, authorized scoring and dashboard access
before production cutover. Roll back by switching the protected backend to
the known-good version, or restoring prior DNS and removing candidate
routes. Preserve the identity controls during either rollback. Public
address, load balancer, cert/DNS and related cloud mutations require fresh
approval and a costed rollout. [Google Cloud IAP load balancer setup](https://docs.cloud.google.com/iap/docs/load-balancer-howto)
[Backend authenticated TLS](https://docs.cloud.google.com/load-balancing/docs/backend-authenticated-tls-setup)
