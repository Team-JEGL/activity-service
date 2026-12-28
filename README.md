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
| Follow and block relations | not copied. Read from social-service for each request (internal batch lookup, D-V41-50) | social-service |

`DataSeparationTest` guards this table against the Flyway migrations.

## Ingestion

Web (through web-bff) and Project-B call the same `POST /api/v1/viewing-records`. The owner is the token subject. `platform` (`WEB`, `PROJECT_B`) is provenance only. `(user, content, viewedOn)` is the idempotency key, so one record exists per user, content and day, whichever client sent it.

### Before the first deployment: existing content

Content approved before content-service switched to v2 events (E1-D09) is not restored automatically: v1 events without `data.version` never change `content_reference`, so recording such content fails with `CONTENT_NOT_APPROVED`. Check that content-service holds no such content before deploying. If it does, content-service must republish the current state with its version. That republishing feature does not exist yet.

## Records of other users

The viewer sees `PUBLIC` records, and `FOLLOWERS` records when following the owner. A block in either direction hides everything. The relation comes from social-service `POST /api/v1/internal/relationships/lookup`, called as `svc-activity` with a `client_credentials` token (`private_key_jwt`, scope `social.relationship.internal:read`, `aud` social-service). The token is renewed 60 seconds before it expires, and a 401 is retried once with a new token. If the relation cannot be determined within `ACTIVITY_SOCIAL_TIMEOUT_MS` (token request included), all records of other users are hidden, `PUBLIC` ones too. Only the kind of failure is logged.

## Events

`activity.record.events` (key = recordId) through the common transactional outbox table `outbox_event` (id, topic, key, payload, created_at, published_at) with an added `sequence`. The sequence is the record version, so events of one record are first published in the order of the changes even when they share a millisecond. Every event has `correlationid`.

- `activity.record.created.v1`
- `activity.record.corrected.v1`

Each envelope is validated against `cloudevent-envelope-1.4.0.schema.json` from `com.github.teamjegl:common-contracts:1.4.0` before it is written to the outbox. Payload schemas are in `contracts/events/schemas`. `activity.record.verified.v1` is not emitted yet: the first cut only creates `SELF_REPORTED`.

### Kafka permissions

- `content.catalog.events`: Read
- consumer group `activity-content-reference`: Read (the listener id is the group, not `spring.kafka.consumer.group-id`)
- `activity.record.events`: Write

No dead letter topic is used, so no DLT permission is needed.

## Build

common-contracts 1.4.0 is consumed from mavenLocal. Publish it from the platform-common tag without changing platform-common:

```bash
git clone --branch common-contracts/v1.4.0 https://github.com/Team-JEGL/platform-common.git "$TMPDIR/platform-common"
(cd "$TMPDIR/platform-common" && ./gradlew :common-contracts:publishToMavenLocal)
./gradlew build   # Testcontainers: PostgreSQL 17, Kafka 4.1
```

Configuration:

- `ACTIVITY_AUTH_AUDIENCE`, `ACTIVITY_AUTH_READ_SCOPE`, `ACTIVITY_AUTH_WRITE_SCOPE`: `activity-service`, `activity.record:read`, `activity.record:write` (D-V41-49). The API rejects every request while any one of them is unset.
- `ACTIVITY_SOCIAL_BASE_URL`, `ACTIVITY_SOCIAL_TOKEN_URL`, `ACTIVITY_SOCIAL_CLIENT_SECRET` (private RSA JWK with a `kid`, signs client assertions), optional `ACTIVITY_SOCIAL_CLIENT_ID` (`svc-activity`) and `ACTIVITY_SOCIAL_TIMEOUT_MS` (500). The token URL is also the assertion audience, so it must be the auth-service issuer's token endpoint. Records of other users stay hidden while a value is missing.
- `ACTIVITY_DB_URL`, `ACTIVITY_DB_USER`, `ACTIVITY_DB_PASSWORD`, `ACTIVITY_KAFKA_BOOTSTRAP_SERVERS`, `ACTIVITY_JWT_ISSUER`, `ACTIVITY_JWT_JWKS_URI`.
