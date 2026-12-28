package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.SocialSettings
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.net.InetSocketAddress
import java.net.URLDecoder
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors

/**
 * The auth-service token endpoint and the social-service internal lookup, answering as their contracts say. Only the most
 * recently issued token is accepted.
 */
class MockSocial : AutoCloseable {
    class Reply(
        val status: Int,
        val body: String,
    )

    private val json = JsonMapper.builder().build()
    private val executor = Executors.newVirtualThreadPerTaskExecutor()
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    val key = RSAKeyGenerator(2048).keyID("svc-activity-key").generate()

    /** (follower, followed) and (blocker, blocked) pairs. */
    val follows: MutableSet<Pair<UUID, UUID>> = ConcurrentHashMap.newKeySet()
    val blocks: MutableSet<Pair<UUID, UUID>> = ConcurrentHashMap.newKeySet()

    val tokenForms = CopyOnWriteArrayList<Map<String, String>>()
    val lookups = CopyOnWriteArrayList<JsonNode>()

    @Volatile var expiresIn = 900L

    @Volatile var validToken = ""

    @Volatile var tokenDelay: Duration = Duration.ZERO

    @Volatile var lookupDelay: Duration = Duration.ZERO

    /** Sends the headers and half of the lookup body before [lookupDelay]. */
    @Volatile var stallBody = false

    /** Replaces the contract answer of the lookup when set. */
    @Volatile var lookupReply: Reply? = null

    @Volatile var tokenStatus = 200

    val baseUrl get() = "http://127.0.0.1:${server.address.port}"
    val tokenUrl get() = "$baseUrl/oauth2/token"

    init {
        server.executor = executor
        server.createContext("/oauth2/token") { issue(it) }
        server.createContext("/api/v1/internal/relationships/lookup") { lookup(it) }
        server.start()
    }

    fun settings(timeout: Duration = Duration.ofSeconds(5)) = SocialSettings(baseUrl, tokenUrl, "svc-activity", key.toJSONString(), timeout)

    /** Back to normal answers; recorded requests and relations are kept. */
    fun recover() {
        tokenDelay = Duration.ZERO
        lookupDelay = Duration.ZERO
        stallBody = false
        lookupReply = null
        tokenStatus = 200
    }

    private fun issue(exchange: HttpExchange) {
        tokenForms +=
            String(exchange.requestBody.readAllBytes()).split('&').associate {
                val (name, value) = it.split('=', limit = 2)
                name to URLDecoder.decode(value, Charsets.UTF_8)
            }
        Thread.sleep(tokenDelay)
        validToken = "service-token-${tokenForms.size}"
        exchange.reply(
            tokenStatus,
            """{"access_token":"$validToken","token_type":"Bearer","expires_in":$expiresIn,"scope":"social.relationship.internal:read"}""",
        )
    }

    private fun lookup(exchange: HttpExchange) {
        val request = json.readTree(exchange.requestBody.readAllBytes())
        lookups.add(request)
        if (exchange.requestHeaders.getFirst("Authorization") != "Bearer $validToken") {
            exchange.reply(401, """{"code":"AUTH_UNAUTHENTICATED"}""")
            return
        }
        val reply = lookupReply ?: Reply(200, answer(request))
        if (!stallBody) Thread.sleep(lookupDelay)
        exchange.reply(reply.status, reply.body)
    }

    private fun answer(request: JsonNode): String {
        val viewer = UUID.fromString(request.path("viewerId").asString())
        val items =
            request.path("authorIds").nodeList().map {
                val author = UUID.fromString(it.asString())
                mapOf(
                    "authorId" to author,
                    "following" to (viewer to author in follows),
                    "blocked" to (viewer to author in blocks || author to viewer in blocks),
                )
            }
        return json.writeValueAsString(mapOf("items" to items))
    }

    private fun HttpExchange.reply(
        status: Int,
        body: String,
    ) {
        // The caller may already have given up; that is what the timeout tests check.
        runCatching {
            val bytes = body.toByteArray()
            responseHeaders.set("Content-Type", "application/json")
            sendResponseHeaders(status, bytes.size.toLong())
            responseBody.use {
                it.write(bytes, 0, bytes.size / 2)
                it.flush()
                if (stallBody) Thread.sleep(lookupDelay)
                it.write(bytes, bytes.size / 2, bytes.size - bytes.size / 2)
            }
        }
    }

    override fun close() {
        server.stop(0)
        executor.shutdownNow()
    }
}
