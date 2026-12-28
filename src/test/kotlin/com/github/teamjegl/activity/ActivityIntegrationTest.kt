package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.CONTENT_TOPIC
import com.github.teamjegl.activity.adapter.RecordRelay
import com.github.teamjegl.activity.application.ActivityService
import com.github.teamjegl.activity.application.ActivityStore
import com.github.teamjegl.activity.application.RECORD_TOPIC
import com.github.teamjegl.activity.domain.CorrectViewing
import com.github.teamjegl.activity.domain.Platform
import com.github.teamjegl.activity.domain.RecordViewing
import com.github.teamjegl.activity.domain.Visibility
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.mock
import org.mockito.Mockito.`when`
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ActivityIntegrationTest {
    @LocalServerPort
    private var port: Int = 0

    @Autowired
    private lateinit var jdbc: JdbcClient

    @Autowired
    private lateinit var tx: TransactionTemplate

    @Autowired
    private lateinit var kafka: KafkaTemplate<String, String>

    @Autowired
    private lateinit var json: ObjectMapper

    @Autowired
    private lateinit var store: ActivityStore

    @Autowired
    private lateinit var service: ActivityService

    private val today: LocalDate = LocalDate.now(ZoneOffset.UTC)

    @Test
    fun `requests need a user token for the configured audience and scope`() {
        assertThat(request("GET", "/viewing-records", null).statusCode()).isEqualTo(401)
        val wrongScope = request("GET", "/viewing-records", token(id(), scope = "content:read"))
        assertThat(wrongScope.statusCode()).isEqualTo(403)
        assertThat(wrongScope.body()).contains("AUTH_INSUFFICIENT_SCOPE")
        val readOnly = request("POST", "/viewing-records", token(id(), scope = READ_SCOPE), body(id(), today, "WEB"))
        assertThat(readOnly.statusCode()).isEqualTo(403)
        assertThat(request("GET", "/viewing-records", token(id(), audience = listOf("challenge-service"))).statusCode()).isEqualTo(401)
    }

    @Test
    fun `required claims follow the auth interface and a string audience is accepted`() {
        assertThat(request("GET", "/viewing-records", token(id(), audience = AUDIENCE)).statusCode()).isEqualTo(200)
        assertThat(request("GET", "/viewing-records", token(id(), drop = setOf("jti"))).statusCode()).isEqualTo(401)
        assertThat(request("GET", "/viewing-records", token(id(), drop = setOf("client_id"))).statusCode()).isEqualTo(401)
        listOf("sid", "roles", "amr", "auth_time").forEach { claim ->
            val response = request("GET", "/viewing-records", token(id(), drop = setOf(claim)))
            assertThat(response.statusCode()).describedAs(claim).isEqualTo(403)
            assertThat(response.body()).contains("AUTH_FORBIDDEN")
        }
        val service = id()
        val serviceToken = token(service, clientId = service.toString(), drop = setOf("sid", "roles", "amr", "auth_time"))
        assertThat(request("GET", "/viewing-records", serviceToken).statusCode()).isEqualTo(403)
    }

    @Test
    fun `only approved content can be recorded and content state follows data version`() {
        val user = id()
        val content = id()
        val missing = request("POST", "/viewing-records", token(user), body(content, today, "WEB"))
        assertThat(missing.statusCode()).isEqualTo(422)
        assertThat(missing.body()).contains("CONTENT_NOT_APPROVED")

        // v1 without data.version is de-duplicated but never applied (E1-D09).
        val unversioned = publishContent(content, "content.catalog.item-approved.v1", version = null)
        awaitConsumed(unversioned)
        assertThat(reviewStatus(content)).isNull()

        publishContent(content, "content.catalog.item-registered.v2", version = 1, reviewStatus = "PENDING")
        awaitTrue { reviewStatus(content) == "PENDING" }
        assertThat(request("POST", "/viewing-records", token(user), body(content, today, "WEB")).statusCode()).isEqualTo(422)

        publishContent(content, "content.catalog.item-approved.v2", version = 2)
        awaitTrue { reviewStatus(content) == "APPROVED" }
        assertThat(request("POST", "/viewing-records", token(user), body(content, today, "WEB")).statusCode()).isEqualTo(201)

        publishContent(content, "content.catalog.item-rejected.v2", version = 3, visibility = null)
        awaitTrue { reviewStatus(content) == "REJECTED" }
        assertThat(contentVisibility(content)).isEqualTo("PUBLIC")
        assertThat(request("POST", "/viewing-records", token(user), body(content, today.minusDays(1), "WEB")).statusCode())
            .isEqualTo(422)

        // A late redelivery with an older or equal version never overwrites the newer state.
        awaitConsumed(publishContent(content, "content.catalog.item-approved.v2", version = 2))
        awaitConsumed(publishContent(content, "content.catalog.item-approved.v2", version = 3))
        assertThat(reviewStatus(content)).isEqualTo("REJECTED")

        publishContent(content, "content.catalog.item-updated.v1", version = 4, reviewStatus = "APPROVED", visibility = "PRIVATE")
        awaitTrue { reviewStatus(content) == "APPROVED" && contentVisibility(content) == "PRIVATE" }
    }

    @Test
    fun `web and project-b share one ingestion path and the daily key returns the existing record`() {
        val user = id()
        val content = approvedContent()
        val first = request("POST", "/viewing-records", token(user), body(content, today, "WEB"))
        assertThat(first.statusCode()).isEqualTo(201)
        val record = json.readTree(first.body())
        assertThat(record.path("userId").asString()).isEqualTo(user.toString())
        assertThat(record.path("visibility").asString()).isEqualTo("PRIVATE")
        assertThat(record.path("round").asInt()).isEqualTo(1)
        assertThat(record.path("verification").path("status").asString()).isEqualTo("SELF_REPORTED")
        assertThat(record.path("verification").path("level").asString()).isEqualTo("SELF_REPORTED")

        val desktop = request("POST", "/viewing-records", token(user), body(content, today, "PROJECT_B", "PUBLIC"))
        assertThat(desktop.statusCode()).isEqualTo(200)
        assertThat(json.readTree(desktop.body()).path("recordId").asString()).isEqualTo(record.path("recordId").asString())
        assertThat(json.readTree(desktop.body()).path("platform").asString()).isEqualTo("WEB")

        val next = request("POST", "/viewing-records", token(user), body(content, today.minusDays(1), "PROJECT_B"))
        assertThat(next.statusCode()).isEqualTo(201)
        assertThat(json.readTree(next.body()).path("platform").asString()).isEqualTo("PROJECT_B")
        assertThat(json.readTree(next.body()).path("round").asInt()).isEqualTo(1)
        val firstAgain = request("GET", "/viewing-records/${record.path("recordId").asString()}", token(user))
        assertThat(json.readTree(firstAgain.body()).path("round").asInt()).isEqualTo(2)

        assertThat(count("select count(*) from viewing_record where user_id = ?", user)).isEqualTo(2)
        assertThat(
            count("select count(*) from activity_verification v join viewing_record r on r.id = v.record_id where r.user_id = ?", user),
        ).isEqualTo(2)
        assertThat(count("select count(*) from outbox_event o join viewing_record r on r.id::text = o.key where r.user_id = ?", user))
            .isEqualTo(2)
    }

    @Test
    fun `concurrent requests for the same day create a single record`() {
        val user = id()
        val content = approvedContent()
        val statuses =
            parallel(
                List(4) { i ->
                    {
                        request("POST", "/viewing-records", token(user), body(content, today, if (i % 2 == 0) "WEB" else "PROJECT_B"))
                            .statusCode()
                    }
                },
            )
        assertThat(statuses.count { it == 201 }).isEqualTo(1)
        assertThat(statuses.count { it == 200 }).isEqualTo(3)
        assertThat(count("select count(*) from viewing_record where user_id = ?", user)).isEqualTo(1)
    }

    @Test
    fun `a creation racing a correction to the same day leaves one record for that day`() {
        repeat(5) {
            val user = id()
            val content = approvedContent()
            val target = today.minusDays(10)
            val existing = recordId(request("POST", "/viewing-records", token(user), body(content, today, "WEB")))
            val (create, correct) =
                parallel(
                    listOf(
                        { request("POST", "/viewing-records", token(user), body(content, target, "WEB")) },
                        { request("POST", "/viewing-records/$existing/corrections", token(user), correction(target, 1)) },
                    ),
                )
            assertThat(count("select count(*) from viewing_record where user_id = ? and viewed_on = ?", user, target)).isEqualTo(1)
            if (correct.statusCode() == 200) {
                assertThat(create.statusCode()).isEqualTo(200)
                assertThat(recordId(create)).isEqualTo(existing)
            } else {
                assertThat(correct.statusCode()).isEqualTo(409)
                assertThat(correct.body()).contains("RECORD_DATE_TAKEN")
                assertThat(create.statusCode()).isEqualTo(201)
            }
        }
    }

    @Test
    fun `an uncommitted creation makes the overlapping correction fail`() {
        val user = id()
        val content = approvedContent()
        val target = today.minusDays(10)
        val existing = recordId(request("POST", "/viewing-records", token(user), body(content, today, "WEB")))
        val correct =
            whileUncommitted({ service.record(RecordViewing(user, content, target, Visibility.PRIVATE, Platform.WEB)) }) {
                request("POST", "/viewing-records/$existing/corrections", token(user), correction(target, 1))
            }
        assertThat(correct.statusCode()).isEqualTo(409)
        assertThat(correct.body()).contains("RECORD_DATE_TAKEN")
        assertThat(count("select count(*) from viewing_record where user_id = ? and viewed_on = ?", user, target)).isEqualTo(1)
    }

    @Test
    fun `an uncommitted correction makes the overlapping creation return the corrected record`() {
        val user = id()
        val content = approvedContent()
        val target = today.minusDays(10)
        val existing = recordId(request("POST", "/viewing-records", token(user), body(content, today, "WEB")))
        val create =
            whileUncommitted({ service.correct(CorrectViewing(user, existing, target, 1)) }) {
                request("POST", "/viewing-records", token(user), body(content, target, "WEB"))
            }
        assertThat(create.statusCode()).isEqualTo(200)
        assertThat(recordId(create)).isEqualTo(existing)
        assertThat(count("select count(*) from viewing_record where user_id = ?", user)).isEqualTo(1)
    }

    @Test
    fun `invalid input is rejected`() {
        val user = id()
        val content = approvedContent()
        assertThat(request("POST", "/viewing-records", token(user), """{"contentId":"$content"}""").statusCode()).isEqualTo(400)
        assertThat(request("POST", "/viewing-records", token(user), body(content, today, "DISCORD")).statusCode()).isEqualTo(400)
        assertThat(
            request(
                "POST",
                "/viewing-records",
                token(user),
                body(content, today, "WEB").replace(today.toString(), "2026-13-01"),
            ).statusCode(),
        ).isEqualTo(400)
        assertThat(request("GET", "/viewing-records?limit=0", token(user)).statusCode()).isEqualTo(400)
        assertThat(request("GET", "/viewing-records?cursor=broken", token(user)).statusCode()).isEqualTo(400)
        assertThat(request("GET", "/viewing-records/not-a-uuid", token(user)).statusCode()).isEqualTo(400)
    }

    @Test
    fun `corrections keep history, use optimistic versions and keep the daily key unique`() {
        val user = id()
        val content = approvedContent()
        val day1 = recordId(request("POST", "/viewing-records", token(user), body(content, today.minusDays(1), "WEB")))
        val day2 = recordId(request("POST", "/viewing-records", token(user), body(content, today, "WEB")))

        val taken = request("POST", "/viewing-records/$day2/corrections", token(user), correction(today.minusDays(1), 1))
        assertThat(taken.statusCode()).isEqualTo(409)
        assertThat(taken.body()).contains("RECORD_DATE_TAKEN")
        val stale = request("POST", "/viewing-records/$day2/corrections", token(user), correction(today.minusDays(5), 7))
        assertThat(stale.statusCode()).isEqualTo(409)
        assertThat(stale.body()).contains("RECORD_VERSION_CONFLICT")
        assertThat(request("POST", "/viewing-records/$day2/corrections", token(user), correction(today, 1)).statusCode()).isEqualTo(400)
        val foreign = request("POST", "/viewing-records/$day2/corrections", token(id()), correction(today.minusDays(5), 1))
        assertThat(foreign.statusCode()).isEqualTo(404)
        assertThat(request("GET", "/viewing-records/$day2", token(id())).statusCode()).isEqualTo(404)

        val corrected = request("POST", "/viewing-records/$day2/corrections", token(user), correction(today.minusDays(5), 1))
        assertThat(corrected.statusCode()).isEqualTo(200)
        val view = json.readTree(corrected.body())
        assertThat(view.path("version").asInt()).isEqualTo(2)
        assertThat(view.path("viewedOn").asString()).isEqualTo(today.minusDays(5).toString())
        assertThat(view.path("round").asInt()).isEqualTo(1)
        assertThat(view.path("corrections")).hasSize(1)
        assertThat(
            view
                .path("corrections")
                .get(0)
                .path("previousViewedOn")
                .asString(),
        ).isEqualTo(today.toString())
        assertThat(view.path("verification").path("status").asString()).isEqualTo("SELF_REPORTED")

        val again = request("POST", "/viewing-records", token(user), body(content, today, "WEB"))
        assertThat(again.statusCode()).isEqualTo(201)
        assertThat(recordId(again)).isNotIn(day1, day2)
        assertThat(count("select count(*) from viewing_record_correction where record_id = ?", day2)).isEqualTo(1)
        assertThat(count("select count(*) from outbox_event where key = ?", day2.toString())).isEqualTo(2)
    }

    @Test
    fun `own records are paginated newest first`() {
        val user = id()
        val content = approvedContent()
        repeat(3) { request("POST", "/viewing-records", token(user), body(content, today.minusDays(it.toLong()), "WEB")) }
        val first = json.readTree(request("GET", "/viewing-records?limit=2", token(user)).body())
        assertThat(first.path("items").nodeList().map { it.path("viewedOn").asString() })
            .containsExactly(today.toString(), today.minusDays(1).toString())
        val cursor = first.path("nextCursor").asString()
        val second = json.readTree(request("GET", "/viewing-records?limit=2&cursor=$cursor", token(user)).body())
        assertThat(second.path("items").nodeList().map { it.path("viewedOn").asString() }).containsExactly(today.minusDays(2).toString())
        assertThat(second.path("nextCursor").isNull).isTrue()
    }

    @Test
    fun `other users see records by visibility, follow and blocks in both directions, failing closed`() {
        val owner = id()
        val viewer = id()
        val content = approvedContent()
        val hiddenContent = approvedContent()
        request("POST", "/viewing-records", token(owner), body(content, today, "WEB", "PUBLIC"))
        request("POST", "/viewing-records", token(owner), body(content, today.minusDays(1), "WEB", "PRIVATE"))
        request("POST", "/viewing-records", token(owner), body(content, today.minusDays(2), "WEB", "FOLLOWERS"))
        request("POST", "/viewing-records", token(owner), body(hiddenContent, today, "WEB", "PUBLIC"))
        publishContent(hiddenContent, "content.catalog.item-updated.v1", version = 2, reviewStatus = "APPROVED", visibility = "PRIVATE")
        awaitTrue { contentVisibility(hiddenContent) == "PRIVATE" }

        assertThat(visibleTo(owner, owner)).containsExactly(today.toString(), today.minusDays(1).toString(), today.minusDays(2).toString())

        assertThat(visibleTo(owner, viewer)).containsExactly(today.toString())
        social.follows += viewer to owner
        assertThat(visibleTo(owner, viewer)).containsExactly(today.toString(), today.minusDays(2).toString())
        social.blocks += owner to viewer
        assertThat(visibleTo(owner, viewer)).isEmpty()
        social.blocks -= owner to viewer
        social.blocks += viewer to owner
        assertThat(visibleTo(owner, viewer)).isEmpty()
        social.blocks -= viewer to owner

        // A failed or timed-out lookup hides PUBLIC and FOLLOWERS records; the owner is not affected.
        val failures = listOf({ social.lookupReply = MockSocial.Reply(503, "{}") }, { social.lookupDelay = Duration.ofSeconds(8) })
        failures.forEach { fail ->
            fail()
            try {
                assertThat(visibleTo(owner, viewer)).isEmpty()
                assertThat(visibleTo(owner, owner)).hasSize(3)
            } finally {
                social.recover()
            }
        }
        assertThat(visibleTo(owner, viewer)).hasSize(2)

        val record = json.readTree(request("GET", "/users/$owner/viewing-records", token(viewer)).body()).path("items").get(0)
        assertThat(record.has("platform")).isFalse()
        assertThat(record.has("corrections")).isFalse()
        assertThat(record.has("visibility")).isFalse()
    }

    @Test
    fun `duplicate and foreign events are applied once or rejected`() {
        val content = id()
        val event = contentEvent(content, "content.catalog.item-approved.v2", 1, null, "PUBLIC")
        val eventId = UUID.fromString(json.readTree(event).path("id").asString())
        kafka.send(CONTENT_TOPIC, content.toString(), event).get(10, TimeUnit.SECONDS)
        kafka.send(CONTENT_TOPIC, content.toString(), event).get(10, TimeUnit.SECONDS)
        awaitTrue { reviewStatus(content) == "APPROVED" }
        assertThat(count("select count(*) from consumed_event where event_id = ?", eventId)).isEqualTo(1)

        val forged = contentEvent(id(), "content.catalog.item-approved.v2", 1, null, "PUBLIC").replace("/content-service", "/user-service")
        kafka.send(CONTENT_TOPIC, "x", forged).get(10, TimeUnit.SECONDS)
        val ignored = contentEvent(id(), "content.preference.like-added.v1", 1, null, null)
        kafka.send(CONTENT_TOPIC, "y", ignored).get(10, TimeUnit.SECONDS)
        awaitConsumed(UUID.fromString(json.readTree(ignored).path("id").asString()))
        assertThat(
            count("select count(*) from consumed_event where event_id = ?", UUID.fromString(json.readTree(forged).path("id").asString())),
        ).isZero()
    }

    @Test
    fun `relay publishes created and corrected events in order with the 1_4_0 envelope`() {
        val user = id()
        val content = approvedContent()
        val record = recordId(request("POST", "/viewing-records", token(user), body(content, today, "PROJECT_B")))
        request("POST", "/viewing-records/$record/corrections", token(user), correction(today.minusDays(3), 1))
        drain()
        assertThat(count("select count(*) from outbox_event where key = ? and published_at is null", record.toString())).isZero()

        val mine = consume(record.toString(), 2)
        assertThat(mine.map { it.path("type").asString() }).containsExactly("activity.record.created.v1", "activity.record.corrected.v1")
        mine.forEach {
            assertThat(Contracts.envelopeErrors(json.writeValueAsString(it))).isEmpty()
            assertThat(Contracts.dataErrors(it.path("type").asString(), json.writeValueAsString(it.path("data")))).isEmpty()
            assertThat(it.path("partitionkey").asString()).isEqualTo(record.toString())
            assertThat(it.path("correlationid").asString()).isEqualTo(it.path("id").asString())
        }
        assertThat(mine[0].path("data").path("platform").asString()).isEqualTo("PROJECT_B")
        assertThat(mine[1].path("data").path("previousViewedOn").asString()).isEqualTo(today.toString())
    }

    @Test
    fun `a failed broker ACK keeps the event and the retry publishes the same event id`() {
        drain()
        val user = id()
        val content = approvedContent()
        val record = recordId(request("POST", "/viewing-records", token(user), body(content, today, "WEB")))
        val outboxId =
            jdbc
                .sql("select id from outbox_event where key = ?")
                .param(record.toString())
                .query(UUID::class.java)
                .single()

        val attempted = mutableListOf<String>()
        val failing =
            template {
                attempted += json.readTree(it.value()).path("id").asString()
                CompletableFuture.failedFuture(IllegalStateException("broker down"))
            }
        assertThatThrownBy { RecordRelay(jdbc, tx, failing).sendNext() }.hasRootCauseMessage("broker down")
        assertThat(attempted).containsExactly(outboxId.toString())
        assertThat(count("select count(*) from outbox_event where id = ? and published_at is null", outboxId)).isEqualTo(1)

        drain()
        val published = consume(record.toString(), 1)
        assertThat(published.map { it.path("id").asString() }).containsExactlyElementsOf(attempted)
    }

    @Test
    fun `changes of one record in the same millisecond are published in order, also when sends are retried`() {
        drain()
        val clock = Clock.fixed(Instant.parse("2026-12-28T00:00:00.123Z"), ZoneOffset.UTC)
        val frozen = ActivityService(store, { _, _ -> null }, clock)
        val content = approvedContent()
        // Ten records, because an order taken from the random part of the ids would still be right now and then.
        val records =
            List(10) {
                val user = id()
                val command = RecordViewing(user, content, today, Visibility.PRIVATE, Platform.WEB)
                val record =
                    frozen
                        .record(command)
                        .view.record.recordId
                frozen.correct(CorrectViewing(user, record, today.minusDays(1), 1))
                frozen.correct(CorrectViewing(user, record, today.minusDays(2), 2))
                record.toString()
            }

        // Every event fails on its first send and is published by the retry.
        val attempts = mutableListOf<Pair<String, JsonNode>>()
        val flaky =
            template {
                val event = json.readTree(it.value())
                val retry = attempts.any { (_, sent) -> sent.path("id") == event.path("id") }
                attempts += it.key() to event
                if (retry) kafka.send(it) else CompletableFuture.failedFuture(IllegalStateException("broker down"))
            }
        val relay = RecordRelay(jdbc, tx, flaky)
        repeat(records.size * 6) { runCatching { relay.sendNext() } }

        assertThat(count("select count(*) from outbox_event where published_at is null")).isZero()
        records.forEach { record ->
            val sent = attempts.filter { it.first == record }.map { it.second }
            assertThat(sent.map(::recordVersion)).containsExactly(1, 1, 2, 2, 3, 3)
            assertThat(sent.map { it.path("id").asString() }.distinct()).hasSize(3)
        }
        assertThat(consume(records.first(), 3).map(::recordVersion)).containsExactly(1, 2, 3)
    }

    private fun recordVersion(event: JsonNode): Int =
        if (event.path("type").asString() == "activity.record.created.v1") 1 else event.path("data").path("recordVersion").asInt()

    private fun template(
        send: (ProducerRecord<String, String>) -> CompletableFuture<SendResult<String, String>>,
    ): KafkaTemplate<String, String> {
        @Suppress("UNCHECKED_CAST")
        val template = mock(KafkaTemplate::class.java) as KafkaTemplate<String, String>
        `when`(template.send(any<ProducerRecord<String, String>>())).thenAnswer { send(it.getArgument(0)) }
        return template
    }

    /** Runs [loser] until it waits for the locks of the still open [winner] transaction, then commits the winner. */
    private fun <T> whileUncommitted(
        winner: () -> Unit,
        loser: () -> T,
    ): T {
        val pool = Executors.newSingleThreadExecutor()
        return try {
            val pending =
                tx.execute {
                    winner()
                    pool.submit(Callable { loser() }).also { awaitTrue { count("select count(*) from pg_locks where not granted") > 0 } }
                }
            checkNotNull(pending).get(10, TimeUnit.SECONDS)
        } finally {
            pool.shutdownNow()
        }
    }

    private fun drain() {
        val relay = RecordRelay(jdbc, tx, kafka)
        while (relay.sendNext()) {
            // publish everything pending
        }
    }

    private fun consume(
        key: String,
        expected: Int,
    ): List<JsonNode> {
        val events = mutableListOf<JsonNode>()
        KafkaConsumer(
            mapOf<String, Any>(
                "bootstrap.servers" to broker.bootstrapServers,
                "group.id" to "verify-${id()}",
                "auto.offset.reset" to "earliest",
            ),
            StringDeserializer(),
            StringDeserializer(),
        ).use { consumer ->
            consumer.subscribe(listOf(RECORD_TOPIC))
            val deadline = Instant.now().plusSeconds(30)
            while (events.size < expected && Instant.now() < deadline) {
                consumer.poll(Duration.ofMillis(500)).filter { it.key() == key }.forEach { events.add(json.readTree(it.value())) }
            }
            // Give a duplicate a chance to show up.
            consumer.poll(Duration.ofMillis(500)).filter { it.key() == key }.forEach { events.add(json.readTree(it.value())) }
        }
        return events
    }

    private fun <T> parallel(tasks: List<() -> T>): List<T> {
        val pool = Executors.newFixedThreadPool(tasks.size)
        return try {
            pool.invokeAll(tasks.map { Callable { it() } }).map { it.get() }
        } finally {
            pool.shutdown()
        }
    }

    private fun visibleTo(
        owner: UUID,
        viewer: UUID,
    ): List<String> =
        json
            .readTree(request("GET", "/users/$owner/viewing-records", token(viewer)).body())
            .path("items")
            .nodeList()
            .map { it.path("viewedOn").asString() }

    private fun approvedContent(): UUID {
        val content = id()
        publishContent(content, "content.catalog.item-approved.v2", version = 1)
        awaitTrue { reviewStatus(content) == "APPROVED" }
        return content
    }

    private fun publishContent(
        content: UUID,
        type: String,
        version: Long?,
        reviewStatus: String? = null,
        visibility: String? = "PUBLIC",
    ): UUID {
        val event = contentEvent(content, type, version, reviewStatus, visibility)
        kafka.send(CONTENT_TOPIC, content.toString(), event).get(10, TimeUnit.SECONDS)
        return UUID.fromString(json.readTree(event).path("id").asString())
    }

    private fun contentEvent(
        content: UUID,
        type: String,
        version: Long?,
        reviewStatus: String?,
        visibility: String?,
    ): String {
        val data =
            buildMap {
                put("contentId", content.toString())
                version?.let { put("version", it) }
                if (!type.contains("rejected")) put("categoryKey", "movie")
                reviewStatus?.let { put("reviewStatus", it) }
                visibility?.let { put("visibility", it) }
            }
        val event =
            mapOf(
                "specversion" to "1.0",
                "id" to id().toString(),
                "source" to "/content-service",
                "type" to type,
                "subject" to "content/$content",
                "time" to Instant.now().toString(),
                "datacontenttype" to "application/json",
                "data" to data,
            )
        return json.writeValueAsString(event)
    }

    private fun awaitConsumed(eventId: UUID) = awaitTrue { count("select count(*) from consumed_event where event_id = ?", eventId) == 1L }

    private fun reviewStatus(content: UUID): String? =
        jdbc
            .sql("select review_status from content_reference where content_id = ?")
            .param(content)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun contentVisibility(content: UUID): String? =
        jdbc
            .sql("select visibility from content_reference where content_id = ?")
            .param(content)
            .query(String::class.java)
            .optional()
            .orElse(null)

    private fun count(
        sql: String,
        vararg params: Any,
    ): Long =
        jdbc
            .sql(sql)
            .params(*params)
            .query(Long::class.java)
            .single()

    private fun awaitTrue(condition: () -> Boolean) {
        val deadline = Instant.now().plusSeconds(30)
        while (!condition()) {
            check(Instant.now() < deadline) { "Condition not met in time" }
            Thread.sleep(100)
        }
    }

    private fun recordId(response: HttpResponse<String>): UUID = UUID.fromString(json.readTree(response.body()).path("recordId").asString())

    private fun body(
        content: UUID,
        viewedOn: LocalDate,
        platform: String,
        visibility: String? = null,
    ): String =
        """{"contentId":"$content","viewedOn":"$viewedOn","platform":"$platform"${visibility?.let { ""","visibility":"$it"""" } ?: ""}}"""

    private fun correction(
        viewedOn: LocalDate,
        expectedVersion: Int,
    ): String = """{"viewedOn":"$viewedOn","expectedVersion":$expectedVersion}"""

    private fun request(
        method: String,
        path: String,
        token: String?,
        body: String? = null,
    ): HttpResponse<String> {
        val builder =
            HttpRequest
                .newBuilder(URI.create("http://localhost:$port/api/v1$path"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .method(method, body?.let { HttpRequest.BodyPublishers.ofString(it) } ?: HttpRequest.BodyPublishers.noBody())
        token?.let { builder.header("Authorization", "Bearer $it") }
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString())
    }

    private fun token(
        user: UUID,
        scope: String = "$READ_SCOPE $WRITE_SCOPE",
        audience: Any = listOf(AUDIENCE, "web-bff"),
        clientId: String = "web-bff",
        drop: Set<String> = emptySet(),
    ): String = MockIssuer.token(user, mapOf("scope" to scope, "aud" to audience, "client_id" to clientId), drop)

    companion object {
        private val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:17.6-alpine"))
        private val broker = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.0"))
        private val client = HttpClient.newHttpClient()
        private val social = MockSocial()

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            postgres.start()
            broker.start()
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
            registry.add("spring.kafka.consumer.properties.metadata.max.age.ms") { "1000" }
            registry.add("activity.jwt.issuer") { MockIssuer.ISSUER }
            registry.add("activity.jwt.jwks") { MockIssuer.jwks }
            registry.add("activity.auth.audience") { AUDIENCE }
            registry.add("activity.auth.read-scope") { READ_SCOPE }
            registry.add("activity.auth.write-scope") { WRITE_SCOPE }
            registry.add("activity.social.base-url") { social.baseUrl }
            registry.add("activity.social.token-url") { social.tokenUrl }
            registry.add("activity.social.client-secret") { social.key.toJSONString() }
            registry.add("activity.social.timeout-ms") { 2000 }
            registry.add("activity.outbox.enabled") { false }
        }

        @JvmStatic
        @AfterAll
        fun stop() {
            social.close()
            broker.stop()
            postgres.stop()
        }
    }
}

internal fun JsonNode.nodeList(): List<JsonNode> = (0 until size()).map { get(it) }
