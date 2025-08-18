 
⸻

Loan Processing – Architecture (Reactive, Hexagonal, Cassandra)

Stack: Spring WebFlux, Reactor, Kafka, Cassandra (Spring Data Cassandra Reactive), WebClient, Resilience4j, Testcontainers.

1) Overview

The service processes loan applications with Reactive + Hexagonal architecture. Cassandra is used for high-write throughput, horizontal scalability, and low-latency reads driven by well-defined query patterns.
	•	Domain: Telecom loan processing (applications, scoring, decisions)
	•	Non-functional goals: Handle spikes, sustain high ingestion rates, avoid head-of-line blocking, and remain resilient to partial failures.

2) Technology Stack (updated)
	•	Frameworks: Spring Boot (WebFlux), Project Reactor
	•	Messaging: Apache Kafka (event-driven)
	•	Database: Apache Cassandra via Spring Data Cassandra Reactive (DataStax Java driver under the hood)
	•	Resilience: Resilience4j (timeouts, retries, circuit breakers)
	•	Integration: WebClient (async)
	•	Testing: JUnit, Reactor Test, Testcontainers – Cassandra + Kafka

3) Architectural Style

3.1 Reactive
	•	Reactive Streams (Publisher/Subscriber/Backpressure) across controllers, Kafka, and repositories.
	•	Non-blocking drivers for Cassandra allow high concurrency with a small thread pool.

3.2 Hexagonal (Ports & Adapters)
	•	Domain Core: Entities + use cases (no tech dependencies).
	•	Inbound Adapters: REST (WebFlux), Kafka consumers.
	•	Outbound Adapters: Cassandra repositories (Reactive), external credit APIs (WebClient), Kafka producers.

4) System Components & Flow

4.1 Inbound
	1.	POST /loan/apply receives request (validated DTO).
	2.	Controller → Application Service (use case).
	3.	Service emits message to loan-requests (Kafka) for async processing.

4.2 Processing
	1.	Kafka consumer subscribes to loan-requests.
	2.	Domain service performs scoring/eligibility (calls external services via WebClient with Resilience4j).
	3.	Persist application + decision to Cassandra (reactive repository).
	4.	Publish decision to loan-decisions topic.

4.3 Read/API
	•	Query recent decisions/applications by tenant, applicant, status, or time windows using Cassandra query-first tables/materialized views where appropriate.

4.4 Data Flow Diagram

[ REST API ] → [ Use Case ] → [ Kafka Producer ] → (loan-requests)
                                             ↓
                                     [ Kafka Consumer ]
                                             ↓
                             [ Domain Service / Scoring Engine ]
                                             ↓
      [ Cassandra (Reactive Repos) ]  +  [ Kafka Producer → loan-decisions ]

5) Cassandra Data Model (Query-first)

Design tables by access patterns, not by ER modeling.

Primary queries we need:
	•	Q1: Get an application by application_id (point lookup).
	•	Q2: List applications for a tenant_id by creation_time (range/pagination).
	•	Q3: Get decisions for application_id.
	•	Q4: List recent decisions for a tenant_id (time-ordered).

Keyspaces & Tables (example CQL):

-- Keyspace
CREATE KEYSPACE IF NOT EXISTS loan_ks
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

USE loan_ks;

-- Point lookup by application_id
CREATE TABLE IF NOT EXISTS loan_application_by_id (
  application_id  UUID PRIMARY KEY,
  tenant_id       TEXT,
  applicant_id    TEXT,
  created_at_utc  TIMESTAMP,
  amount          DECIMAL,
  currency        TEXT,
  status          TEXT,
  attributes      MAP<TEXT, TEXT>
);

-- Time-ordered list per tenant
CREATE TABLE IF NOT EXISTS loan_application_by_tenant_time (
  tenant_id       TEXT,
  bucket_ymd      TEXT,        -- e.g., '2025-08-18' (daily bucket to keep partitions bounded)
  created_at_utc  TIMESTAMP,
  application_id  UUID,
  applicant_id    TEXT,
  status          TEXT,
  amount          DECIMAL,
  PRIMARY KEY ((tenant_id, bucket_ymd), created_at_utc, application_id)
) WITH CLUSTERING ORDER BY (created_at_utc DESC);

-- Decisions by application
CREATE TABLE IF NOT EXISTS loan_decision_by_app (
  application_id  UUID,
  decided_at_utc  TIMESTAMP,
  decision_id     UUID,
  decision        TEXT,        -- APPROVED / REJECTED / REVIEW
  score           INT,
  reasons         LIST<TEXT>,
  PRIMARY KEY ((application_id), decided_at_utc, decision_id)
) WITH CLUSTERING ORDER BY (decided_at_utc DESC);

-- Recent decisions per tenant (for dashboards)
CREATE TABLE IF NOT EXISTS loan_decision_by_tenant_time (
  tenant_id       TEXT,
  bucket_ymd      TEXT,
  decided_at_utc  TIMESTAMP,
  decision_id     UUID,
  application_id  UUID,
  decision        TEXT,
  score           INT,
  PRIMARY KEY ((tenant_id, bucket_ymd), decided_at_utc, decision_id)
) WITH CLUSTERING ORDER BY (decided_at_utc DESC);

Notes:
	•	Bucketing (bucket_ymd) keeps partition sizes healthy (daily or hourly depending on write volume).
	•	Use TTL for transient data (e.g., ephemeral audit trails) if required:

USING TTL 2592000  -- 30 days


	•	Use IF NOT EXISTS / conditional updates sparingly (LWTs) only when you need uniqueness or idempotency guarantees.

6) Reactive Persistence Layer

Spring configuration (snippet)

spring:
  data:
    cassandra:
      keyspace-name: loan_ks
      contact-points: localhost
      port: 9042
      schema-action: create_if_not_exists
      request:
        timeout: 5s
      connection:
        connect-timeout: 5s
        init-query-timeout: 5s

Repository examples

// Domain entity (projection for by_id table)
@Table("loan_application_by_id")
public record LoanApplicationById(
    @PrimaryKey UUID applicationId,
    String tenantId,
    String applicantId,
    Instant createdAtUtc,
    BigDecimal amount,
    String currency,
    String status,
    Map<String, String> attributes
) {}

public interface LoanApplicationByIdRepo
    extends ReactiveCassandraRepository<LoanApplicationById, UUID> {}

public interface LoanApplicationByTenantTimeRepo extends ReactiveCassandraRepository<LoanApplicationByTenantTime, TenantTimeKey> {
    Flux<LoanApplicationByTenantTime> findByTenantIdAndBucketYmdOrderByCreatedAtUtcDesc(String tenantId, String bucketYmd);
}

public interface LoanDecisionByAppRepo extends ReactiveCassandraRepository<LoanDecisionByApp, ApplicationTimeKey> {
    Flux<LoanDecisionByApp> findByApplicationIdOrderByDecidedAtUtcDesc(UUID applicationId);
}

Service pattern (reactive)
	•	Write to multiple tables inside the same use case (denormalization for query-first design).
	•	Ensure idempotency (e.g., dedupe by application_id via LWT on the primary table or by Kafka exactly-once semantics at-least once + idempotent writes).

7) Resilience & Backpressure
	•	Cassandra driver uses async I/O; combine with Reactor backpressure in consumers to throttle writes (e.g., flatMap(..., concurrency = N)).
	•	Tune write concurrency based on driver in-flight requests and service thread pool.
	•	Resilience4j for external API calls (timeouts, retries with jitter, bulkhead).
	•	Dead-letter Kafka topic for poison messages.

8) Observability
	•	Micrometer → Datadog:
	•	Driver metrics: request latency, timeouts, in-flight requests.
	•	App KPIs: applications/min, decision latency p95/p99, approval rate.
	•	Trace spans around: REST handler → Kafka produce → consume → Cassandra writes → publish decision.

9) Local Run & CI

Local run

docker compose -f build/docker-compose.dev.yml up -d   # start kafka + cassandra
./mvnw -DskipTests spring-boot:run

(Update your compose to include a cassandra service; expose 9042 and mount init CQL if desired.)

Testcontainers (CI)
	•	Spin up CassandraContainer + Kafka in integration tests.
	•	Use Reactor Test for verifying backpressure and sequencing.

10) Trade-offs vs Postgres
	•	Pros (Cassandra): Massive write scalability, predictable low-latency at scale, easy multi-DC replication, natural fit for event-style timelines.
	•	Cons: No joins/aggregations; denormalize by query; careful partition/bucketing design; LWT has cost—use sparingly; eventual consistency by default.

11) Operational Guidance
	•	Choose partition keys to avoid hotspots (e.g., (tenant_id, bucket_ymd)).
	•	Watch partition size (<100MB target) and tombstones; avoid wide partitions.
	•	Compaction: use STCS/Leveled based on workload; set proper TTLs if used.
	•	Capacity planning: start RF=3 in prod; tune read/write consistency (e.g., LOCAL_QUORUM for reads/writes).

12) Future Enhancements
	•	Materialized Views (judiciously) or CDC to derive projections (e.g., analytics pipeline).
	•	CQRS read models for dashboards.
	•	Kubernetes HPA tuned from Datadog metrics (CPU, in-flight requests).

⸻

Quick checklist to update your repo
	•	Replace Postgres/R2DBC deps with Spring Data Cassandra Reactive.
	•	Add Cassandra service to build/docker-compose.dev.yml.
	•	Create CQL init scripts for tables above.
	•	Update application.yml and reactive repositories.
	•	Rework persistence use cases to write to multiple tables per operation.

If you want, I can also generate:
	•	a Mermaid sequence diagram for request → Kafka → Cassandra → decision, and
	•	a ready-to-use docker-compose service block for Cassandra (dev).