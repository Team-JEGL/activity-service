package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.CONTENT_TOPIC
import com.github.teamjegl.activity.adapter.RecordRelay
import com.github.teamjegl.activity.adapter.SOCIAL_RELATIONSHIP_TOPIC
import com.github.teamjegl.activity.application.RECORD_TOPIC
import com.github.teamjegl.activity.domain.uuid7
import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.JWSObject
import com.nimbusds.jose.Payload
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.nimbusds.jwt.JWTClaimsSet
import com.sun.net.httpserver.HttpServer
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.server.LocalServerPort
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.springframework.transaction.support.TransactionTemplate
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.net.InetSocketAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.Date
import java.util.UUID
import java.util.concurrent.Callable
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

    private val today: LocalDate = LocalDate.now(ZoneOffset.UTC)

    @Test
    fun `requests need a user token with the activity scope`() {
        assertThat(request("GET", "/viewing-records", null).statusCode()).isEqualTo(401)
        val wrongScope = request("GET", "/viewing-records", token(id(), scope = "content:read"))
        assertThat(wrongScope.statusCode()).isEqualTo(403)
        assertThat(wrongScope.body()).contains("AUTH_INSUFFICIENT_SCOPE")
        val readOnly = request("POST", "/viewing-records", token(id(), scope = READ_SCOPE), body(id(), today, "WEB"))
        assertThat(readOnly.statusCode()).isEqualTo(403)
        val wrongAudience = request("GET", "/viewing-records", token(id(), audience = listOf("challenge-service")))
        assertThat(wrongAudience.statusCode()).isEqualTo(401)
    }

    @Test
    fun `only approved content can be recorded and the local reference follows content events`() {
        val user = id()
        val content = id()
        val missing = request("POST", "/viewing-records", token(user), body(content, today, "WEB"))
        assertThat(missing.statusCode()).isEqualTo(422)
        assertThat(missing.body()).contains("CONTENT_NOT_APPROVED")

        publishContent(content, "content.catalog.item-registered.v1", reviewStatus = "PENDING")
        awaitTrue { reviewStatus(content) == "PENDING" }
        assertThat(request("POST", "/viewing-records", token(user), body(content, today, "WEB")).statusCode()).isEqualTo(422)

        publishContent(content, "content.catalog.item-approved.v1")
        awaitTrue { reviewStatus(content) == "APPROVED" }
        assertThat(request("POST", "/viewing-records", token(user), body(content, today, "WEB")).statusCode()).isEqualTo(201)

        publishContent(content, "content.catalog.item-rejected.v1")
        awaitTrue { reviewStatus(content) == "REJECTED" }
        val afterReject = request("POST", "/viewing-records", token(user), body(content, today.minusDays(1), "WEB"))
        assertThat(afterReject.statusCode()).isEqualTo(422)
        // An older event never overwrites a newer state.
        val stale = publishContent(content, "content.catalog.item-approved.v1", time = Instant.parse("2020-01-01T00:00:00Z"))
        awaitTrue { count("select count(*) from consumed_event where event_id = ?", stale) == 1L }
        assertThat(reviewStatus(content)).isEqualTo("REJECTED")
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
        assertThat(
            json
                .readTree(request("GET", "/viewing-records/${record.path("recordId").asString()}", token(user)).body())
                .path("round")
                .asInt(),
        ).isEqualTo(2)

        assertThat(count("select count(*) from viewing_record where user_id = ?", user)).isEqualTo(2)
        assertThat(
            count("select count(*) from activity_verification v join viewing_record r on r.id = v.record_id where r.user_id = ?", user),
        ).isEqualTo(2)
        assertThat(count("select count(*) from record_outbox o join viewing_record r on r.id = o.record_id where r.user_id = ?", user))
            .isEqualTo(2)
    }

    @Test
    fun `concurrent requests for the same day create a single record`() {
        val user = id()
        val content = approvedContent()
        val pool = Executors.newFixedThreadPool(4)
        val statuses =
            try {
                pool
                    .invokeAll(
                        List(4) { i ->
                            Callable {
                                request(
                                    "POST",
                                    "/viewing-records",
                                    token(user),
                                    body(
                                        content,
                                        today,
                                        if (i % 2 ==
                                            0
                                        ) {
                                            "WEB"
                                        } else {
                                            "PROJECT_B"
                                        },
                                    ),
                                ).statusCode()
                            }
                        },
                    ).map { it.get() }
            } finally {
                pool.shutdown()
            }
        assertThat(statuses.count { it == 201 }).isEqualTo(1)
        assertThat(statuses.count { it == 200 }).isEqualTo(3)
        assertThat(count("select count(*) from viewing_record where user_id = ?", user)).isEqualTo(1)
    }

    @Test
    fun `invalid input is rejected`() {
        val user = id()
        val content = approvedContent()
        val future = request("POST", "/viewing-records", token(user), body(content, today.plusDays(2), "WEB"))
        assertThat(future.statusCode()).isEqualTo(400)
        assertThat(future.body()).contains("VALIDATION_FAILED")
        assertThat(request("POST", "/viewing-records", token(user), """{"contentId":"$content"}""").statusCode()).isEqualTo(400)
        assertThat(request("POST", "/viewing-records", token(user), body(content, today, "DISCORD")).statusCode()).isEqualTo(400)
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
        val same = request("POST", "/viewing-records/$day2/corrections", token(user), correction(today, 1))
        assertThat(same.statusCode()).isEqualTo(400)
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
        assertThat(count("select count(*) from record_outbox where record_id = ?", day2)).isEqualTo(2)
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
    fun `other users see only public records of public approved content without a block`() {
        val owner = id()
        val viewer = id()
        val content = approvedContent()
        val hiddenContent = approvedContent()
        request("POST", "/viewing-records", token(owner), body(content, today, "WEB", "PUBLIC"))
        request("POST", "/viewing-records", token(owner), body(content, today.minusDays(1), "WEB", "PRIVATE"))
        request("POST", "/viewing-records", token(owner), body(content, today.minusDays(2), "WEB", "FOLLOWERS"))
        request("POST", "/viewing-records", token(owner), body(hiddenContent, today, "WEB", "PUBLIC"))
        publishContent(hiddenContent, "content.catalog.item-updated.v1", reviewStatus = "APPROVED", visibility = "PRIVATE")
        awaitTrue { contentVisibility(hiddenContent) == "PRIVATE" }

        assertThat(visibleTo(owner, viewer)).containsExactly(content.toString())

        val block = id()
        publishBlock(block, owner, viewer, "social.relationship.block-created.v2", 1)
        awaitTrue { visibleTo(owner, viewer).isEmpty() }
        assertThat(visibleTo(viewer, owner)).isEmpty()
        publishBlock(block, owner, viewer, "social.relationship.block-deleted.v2", 2)
        awaitTrue { visibleTo(owner, viewer).isNotEmpty() }
        // A late replay of an older version does not revive the block.
        publishBlock(block, owner, viewer, "social.relationship.block-created.v2", 1)
        val other = id()
        publishBlock(id(), other, viewer, "social.relationship.block-created.v2", 1)
        awaitTrue { visibleTo(other, viewer).isEmpty() && activeBlocks(other) == 1L }
        assertThat(visibleTo(owner, viewer)).containsExactly(content.toString())
        val record = json.readTree(request("GET", "/users/$owner/viewing-records", token(viewer)).body()).path("items").get(0)
        assertThat(record.has("platform")).isFalse()
        assertThat(record.has("corrections")).isFalse()
    }

    @Test
    fun `duplicate and foreign events are applied once or rejected`() {
        val content = id()
        val event = contentEvent(content, "content.catalog.item-approved.v1", null, "PUBLIC", Instant.now())
        val eventId = json.readTree(event).path("id").asString()
        kafka.send(CONTENT_TOPIC, content.toString(), event).get(10, TimeUnit.SECONDS)
        kafka.send(CONTENT_TOPIC, content.toString(), event).get(10, TimeUnit.SECONDS)
        awaitTrue { reviewStatus(content) == "APPROVED" }
        assertThat(count("select count(*) from consumed_event where event_id = ?", UUID.fromString(eventId))).isEqualTo(1)

        val forged =
            contentEvent(
                id(),
                "content.catalog.item-approved.v1",
                null,
                "PUBLIC",
                Instant.now(),
            ).replace("/content-service", "/user-service")
        kafka.send(CONTENT_TOPIC, "x", forged).get(10, TimeUnit.SECONDS)
        val ignored = contentEvent(id(), "content.preference.like-added.v1", null, null, Instant.now())
        kafka.send(CONTENT_TOPIC, "y", ignored).get(10, TimeUnit.SECONDS)
        awaitTrue { count("select count(*) from consumed_event where type = 'content.preference.like-added.v1'") >= 1 }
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
        val relay = RecordRelay(jdbc, tx, kafka)
        while (relay.sendNext()) {
            // drain
        }
        assertThat(count("select count(*) from record_outbox where published_at is null")).isZero()

        val events = mutableListOf<Pair<String, JsonNode>>()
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
            while (events.count { it.first == record.toString() } < 2 && Instant.now() < deadline) {
                consumer.poll(Duration.ofMillis(500)).forEach { events += it.key() to json.readTree(it.value()) }
            }
        }
        val mine = events.filter { it.first == record.toString() }.map { it.second }
        assertThat(mine.map { it.path("type").asString() }).containsExactly("activity.record.created.v1", "activity.record.corrected.v1")
        mine.forEach {
            assertThat(Contracts.envelopeErrors(json.writeValueAsString(it))).isEmpty()
            assertThat(Contracts.dataErrors(it.path("type").asString(), json.writeValueAsString(it.path("data")))).isEmpty()
            assertThat(it.path("partitionkey").asString()).isEqualTo(record.toString())
        }
        assertThat(mine[0].path("data").path("platform").asString()).isEqualTo("PROJECT_B")
        assertThat(mine[1].path("data").path("previousViewedOn").asString()).isEqualTo(today.toString())
    }

    private fun visibleTo(
        owner: UUID,
        viewer: UUID,
    ): List<String> =
        json
            .readTree(request("GET", "/users/$owner/viewing-records", token(viewer)).body())
            .path("items")
            .nodeList()
            .map { it.path("contentId").asString() }

    private fun approvedContent(): UUID {
        val content = id()
        publishContent(content, "content.catalog.item-approved.v1")
        awaitTrue { reviewStatus(content) == "APPROVED" }
        return content
    }

    private fun publishContent(
        content: UUID,
        type: String,
        reviewStatus: String? = null,
        visibility: String = "PUBLIC",
        time: Instant = Instant.now(),
    ): UUID {
        val event = contentEvent(content, type, reviewStatus, visibility, time)
        kafka.send(CONTENT_TOPIC, content.toString(), event).get(10, TimeUnit.SECONDS)
        return UUID.fromString(json.readTree(event).path("id").asString())
    }

    private fun contentEvent(
        content: UUID,
        type: String,
        reviewStatus: String?,
        visibility: String?,
        time: Instant,
    ): String {
        val data =
            buildMap {
                put("contentId", content.toString())
                put("categoryKey", "movie")
                reviewStatus?.let { put("reviewStatus", it) }
                visibility?.let { put("visibility", it) }
            }
        return json.writeValueAsString(cloudEvent("/content-service", type, "content/$content", time, data))
    }

    private fun publishBlock(
        block: UUID,
        blocker: UUID,
        blocked: UUID,
        type: String,
        version: Long,
    ) {
        val data =
            mapOf(
                "blockId" to block.toString(),
                "blockerId" to blocker.toString(),
                "blockedId" to blocked.toString(),
                "version" to version,
            )
        val event = json.writeValueAsString(cloudEvent("/social-service", type, "block/$block", Instant.now(), data))
        kafka.send(SOCIAL_RELATIONSHIP_TOPIC, block.toString(), event).get(10, TimeUnit.SECONDS)
    }

    private fun cloudEvent(
        source: String,
        type: String,
        subject: String,
        time: Instant,
        data: Map<String, Any>,
    ): Map<String, Any> =
        mapOf(
            "specversion" to "1.0",
            "id" to id().toString(),
            "source" to source,
            "type" to type,
            "subject" to subject,
            "time" to time.toString(),
            "datacontenttype" to "application/json",
            "data" to data,
        )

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

    private fun activeBlocks(blocker: UUID): Long =
        count("select count(*) from social_block_reference where blocker_id = ? and active", blocker)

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
        audience: Any = listOf("activity-service", "web-bff"),
    ): String {
        val now = Instant.now()
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(ISSUER)
                .subject(user.toString())
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(300)))
                .jwtID(id().toString())
                .claim("client_id", "web-bff")
                .claim("scope", scope)
                .claim("roles", listOf("USER"))
                .claim("sid", id().toString())
                .build()
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .keyID(keyPair.keyID)
                .type(JOSEObjectType("at+jwt"))
                .build()
        val raw = claims.toJSONObject().apply { put("aud", audience) }
        return JWSObject(header, Payload(raw)).also { it.sign(RSASSASigner(keyPair)) }.serialize()
    }

    companion object {
        private const val ISSUER = "https://mock-issuer.invalid"
        private const val READ_SCOPE = "activity.record:read"
        private const val WRITE_SCOPE = "activity.record:write"
        private val postgres = PostgreSQLContainer(DockerImageName.parse("postgres:17.6-alpine"))
        private val broker = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.1.0"))
        private val keyPair = RSAKeyGenerator(2048).keyID("mock-test-key").generate()
        private val client = HttpClient.newHttpClient()
        private val jwks = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)

        @JvmStatic
        @DynamicPropertySource
        fun properties(registry: DynamicPropertyRegistry) {
            postgres.start()
            broker.start()
            jwks.createContext("/jwks") { exchange ->
                val payload = JWKSet(keyPair.toPublicJWK()).toString().toByteArray()
                exchange.responseHeaders.set("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, payload.size.toLong())
                exchange.responseBody.use { it.write(payload) }
            }
            jwks.start()
            registry.add("spring.datasource.url", postgres::getJdbcUrl)
            registry.add("spring.datasource.username", postgres::getUsername)
            registry.add("spring.datasource.password", postgres::getPassword)
            registry.add("spring.kafka.bootstrap-servers", broker::getBootstrapServers)
            registry.add("spring.kafka.consumer.properties.metadata.max.age.ms") { "1000" }
            registry.add("activity.jwt.issuer") { ISSUER }
            registry.add("activity.jwt.jwks") { "http://127.0.0.1:${jwks.address.port}/jwks" }
            registry.add("activity.outbox.enabled") { false }
        }

        @JvmStatic
        @AfterAll
        fun stop() {
            jwks.stop(0)
            broker.stop()
            postgres.stop()
        }

        private fun id(): UUID = uuid7(Instant.now())
    }
}

private fun JsonNode.nodeList(): List<JsonNode> = (0 until size()).map { get(it) }
