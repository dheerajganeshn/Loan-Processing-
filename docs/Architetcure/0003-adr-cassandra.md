# ADR 0003: Switch to Cassandra for Persistence

**Status:** Accepted

## Context
Loan processing requires high-write throughput, scalability, and low-latency reads.
Relational schemas with joins don’t map well to our query patterns (loans by id, by applicant, timeline of status changes).

## Decision
Use Apache Cassandra with reactive driver via Spring Data Cassandra.
- Denormalized tables for each query pattern (by id, by applicant, status history).
- Reactive repositories for non-blocking access.
- Tunable consistency (LOCAL_QUORUM).

## Consequences
- Easier horizontal scale.
- Schema must be query-first (no ad-hoc joins).
- Ops must manage Cassandra cluster health.