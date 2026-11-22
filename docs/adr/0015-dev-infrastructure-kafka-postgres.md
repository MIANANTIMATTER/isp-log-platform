# ADR 0015: Dev infrastructure for Kafka and PostgreSQL

- **Status:** Proposed. Docker Desktop with WSL integration is confirmed by the owner (2026-11-21);
  the pinned versions below await review.
- **Date:** 2026-11-21

## Context

Phase 1 needs a local Kafka and PostgreSQL for integration and failure tests (steps 1.5, 1.7-1.11).
The dev machine is WSL Ubuntu with 8 CPUs and about 7.5 GB RAM. The target is Rocky Linux 9, where
Kafka comes from the Apache tarball and PostgreSQL from PGDG. Dev services must be reproducible,
disposable, and must never become part of production.

## Decision

Use **Docker Compose** through Docker Desktop's WSL integration (Docker 29.9.3, Compose 5.7.0 at the time of Step 1.3; Docker Desktop updates itself), with
images pinned by **version tag and digest**:

| Service | Image | Digest | Why this version |
|---|---|---|---|
| Kafka (single-node KRaft) | `apache/kafka:4.3.2` | `sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7` | Patch release of a mature line; 4.4.0 is newer but is the first release of its line |
| PostgreSQL | `postgres:18.7` | `sha256:eb63372c1e05c755f55fa30cbd07aecc443676fc6c0fa90b9002d01537841e1a` | Latest minor of major 18, available from PGDG for RHEL/Rocky 9; 19.0 is a brand-new major. Debian (glibc) variant, closer to Rocky than Alpine (musl) |

Rules for the Compose file (`deploy/dev/compose.yaml`, PostgreSQL on `127.0.0.1:55432` since step 1.5):

- Ports bind to `127.0.0.1` only. Named volumes; `down -v` resets everything.
- Memory limits fit the dev machine: Kafka about 1.5 GB, PostgreSQL about 512 MB.
- Credentials are throwaway dev values from a git-ignored `.env`; none are committed.
- **Only anonymized data** goes into the persistent dev volumes. By owner decision (2026-11-22), real
  logs from `~/isp-samples` are the test stream, but only through a **throwaway loopback broker with
  in-memory storage** that is destroyed right after the run.
- Production settings still live in `configs/platform.example.yaml`. Compose is development only.
- Tests that need these services are separate from the default `make check`, so it keeps running
  without Docker. They get their own target and CI job.

## Alternatives

- **Native install in WSL.** Closest to production, but pollutes the dev machine, needs sudo and
  Java, and is hard to reset between failure tests.
- **Podman Compose.** Good on Rocky, but less convenient on this machine, where Docker Desktop is
  already installed. Can replace Docker later without changing the service definitions.
- **Testcontainers only.** Convenient for isolated tests, but awkward for kill/restart failure
  scenarios and manual inspection. May be added for individual tests.
- **Embedded or mock Kafka.** Rejected: it would not prove the durability behaviour.

## Consequences

- Docker Desktop must be running for integration tests. It does not auto-start on this machine.
- Containers are not Rocky: anything OS-specific (SELinux, firewalld, systemd) is proven on the
  **pilot Rocky 9 VM** in step 1.12.
- Image bumps are deliberate changes to this ADR and the Compose file.
