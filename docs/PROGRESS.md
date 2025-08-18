
##2025-08-18:  Phase 1 — Hello world (reactive HTTP)
Phase 1 — Hello world (reactive HTTP)
Add api/LoanController with POST /loans and GET /loans/{id} (WebFlux, returning Mono<Loan> / Flux<Loan>).

Add domain models + basic validation.

Add R2DBC Postgres repo skeleton (no blocking JPA).

Deliverables

LoanController.java, Loan.java, LoanRepository.java

application.yml with R2DBC URL, WebClient timeouts.

Component tests with WebTestClient.

Phase 2 — Event backbone & backpressure
Publish LoanCreated event to Kafka on new application.

Add reactive consumer for underwriting results (topic: loan-underwriting).

Decide backpressure policy:

HTTP ingest: limitRate, onBackpressureBuffer with size & drop policy.

Kafka consumer: tune max.poll.records, Concurrency, Reactor Kafka receiveAutoAck.

Correlation IDs via Reactor Context: set in controller, propagate to logs and headers.

Deliverables

LoanKafkaPublisher, LoanKafkaConsumer, CorrelationConfig.

docs/architecture/0002-adr-backpressure.md.

Phase 3 — External calls (credit bureau, risk)
Use non-blocking WebClient with timeouts/retries/circuit breaker (Resilience4j).

Map responses into domain UnderwritingPolicy and LoanDecisionEngine.

Deliverables

CreditBureauClient, RiskServiceClient, LoanDecisionEngine.

Testcontainers for Postgres + MockServer/WireMock for external services.

Phase 4 — Observability & ops
Structured logs (JSON) with correlationId.

Metrics: Reactor metrics, WebClient metrics, Kafka lag (Micrometer). Add Datadog exporter.

Health checks: /actuator/health, readiness on Kafka & DB.

Runbook with common failures & remediation.

Dashboards.md with key charts (latency, error %, lag, throughput, DB connections, backpressure drops).

Phase 5 — Packaging & deploy
Dockerfile (distroless or alpine), K8s manifests, env via ConfigMap/Secret.

CI: build, test, scan (Snyk/OWASP), container build, deploy to dev.

Feature flags for risky changes.




##2025-08-15: Loan Processing 
Big Picture Telecom loan Processing ( Architect POV,Dev POV) 
Understand Business flow (simplified):
Reactive architecture sketch:
Why reactive here (production reasons):


Reactive Streams Spec → how each part shows up in the system
1) Publisher
2) Subscriber
3) Subscription
4) Processor




End‑to‑end example: from HTTP to approval (with backpressure points)

Developer view: how this looks in Spring (concise, production‑style)
A) WebFlux controller (Publisher at the edge)
B) Service accepts → publish to Kafka (Publisher)
C) Reactive Kafka consumer (Subscriber with backpressure)
D) Orchestrating join (Processor via Sinks)
E) Backpressure & rate‑control examples (tunable)
F) Propagating correlation IDs (Reactor Context)
 
 

 

 

 
 

 






