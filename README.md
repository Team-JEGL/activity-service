# activity-service

Content viewing records and their verification (E2-01, D-V41-30~32). Kotlin / Spring Boot 4, PostgreSQL (`activity_db`), Kafka.

## Data separation

| Data type | Where | Owner |
| --- | --- | --- |
| Content viewing records | `viewing_record`, `viewing_record_correction` | activity-service |
| Verified activity records | `activity_verification` (status and level are separate axes, D-V41-31) | activity-service |
| Actual connection time / estimated activity time | not implemented. Presence/Usage module waits for PB-D-05/06 and ai-team #48 | — |
| Challenge progress | not stored. challenge-service consumes `activity.record.created.v1` | challenge-service |
| Content approval, category, visibility | `content_reference` read model from versioned `content.catalog.events` (E1-D09) | content-service |
| Follow and block relations | not copied. Read from social-service (internal batch API, pending); fail-closed until then | social-service |

`DataSeparationTest` guards this table against the Flyway migrations.

## Ingestion

Web (through web-bff) and Project-B call the same `POST /api/v1/viewing-records`. The owner is the token subject. `platform` (`WEB`, `PROJECT_B`) is provenance only. `(user, content, viewedOn)` is the idempotency key, so one record exists per user, content and day, whichever client sent it.

## Events

`activity.record.events` (key = recordId) through the common transactional outbox table `outbox_event` (id, topic, key, payload, created_at, published_at). Every event has `correlationid`.

- `activity.record.created.v1`
- `activity.record.corrected.v1`

Each envelope is validated against `cloudevent-envelope-1.4.0.schema.json` from `com.github.teamjegl:common-contracts:1.4.0` before it is written to the outbox. Payload schemas are in `contracts/events/schemas`. `activity.record.verified.v1` is not emitted yet: the first cut only creates `SELF_REPORTED`.

## Build

common-contracts 1.4.0 is consumed from mavenLocal. Publish it from the platform-common tag without changing platform-common:

```bash
git clone --branch common-contracts/v1.4.0 https://github.com/Team-JEGL/platform-common.git "$TMPDIR/platform-common"
(cd "$TMPDIR/platform-common" && ./gradlew :common-contracts:publishToMavenLocal)
./gradlew build   # Testcontainers: PostgreSQL 17, Kafka 4.1
```

Configuration: `ACTIVITY_AUTH_AUDIENCE`, `ACTIVITY_AUTH_READ_SCOPE`, `ACTIVITY_AUTH_WRITE_SCOPE` (not registered in auth-service yet; the API rejects every request while unset), `ACTIVITY_DB_URL`, `ACTIVITY_DB_USER`, `ACTIVITY_DB_PASSWORD`, `ACTIVITY_KAFKA_BOOTSTRAP_SERVERS`, `ACTIVITY_JWT_ISSUER`, `ACTIVITY_JWT_JWKS_URI`.
