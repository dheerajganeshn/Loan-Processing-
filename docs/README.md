# Loan Processing (Reactive, Hexagonal)

**Stack:** Spring WebFlux, Reactor, Kafka, R2DBC (Postgres), WebClient, Resilience4j, Testcontainers.

## Run locally
```bash
docker compose -f build/docker-compose.dev.yml up -d   # postgres, kafka
./mvnw -DskipTests spring-boot:run
