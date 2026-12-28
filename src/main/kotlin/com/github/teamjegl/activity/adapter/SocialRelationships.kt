package com.github.teamjegl.activity.adapter

import com.github.teamjegl.activity.application.RelationshipPort
import com.github.teamjegl.activity.domain.Relation
import com.github.teamjegl.activity.domain.isUuid7
import org.slf4j.LoggerFactory
import tools.jackson.databind.DeserializationFeature
import tools.jackson.databind.JsonNode
import tools.jackson.databind.json.JsonMapper
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Clock
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit

/**
 * social-service connection. [clientSecret] is the private RSA JWK (with kid) that signs client assertions; it is never
 * sent. This is not a data class, so the key cannot leak through toString.
 */
class SocialSettings(
    val baseUrl: String,
    val tokenUrl: String,
    val clientId: String,
    val clientSecret: String,
    val timeout: Duration,
) {
    init {
        require(timeout.isPositive) { "The social lookup timeout must be positive" }
    }

    val complete: Boolean get() = listOf(baseUrl, tokenUrl, clientId, clientSecret).none { it.isBlank() }
}

/**
 * Relations from the social-service internal batch lookup (`POST /api/v1/internal/relationships/lookup`, D-V41-50).
 * Every failure (missing settings, token, status, timeout, malformed or mismatched answer) yields null, so callers hide the
 * records. One deadline covers the token request, the lookup, its single retry and the response bodies. Nothing is cached
 * between requests except the service token.
 */
class SocialRelationships(
    private val settings: SocialSettings,
    clock: Clock,
) : RelationshipPort {
    private val log = LoggerFactory.getLogger(javaClass)
    private val tokens = SocialTokens(settings, clock)

    init {
        if (!settings.complete) log.warn("social-service is not configured; records of other users stay hidden")
    }

    override fun relation(
        ownerId: UUID,
        viewerId: UUID,
    ): Relation? {
        // social-service accepts UUIDv7 user ids only.
        if (!settings.complete || !isUuid7(ownerId.toString()) || !isUuid7(viewerId.toString())) return null
        val deadline = System.nanoTime() + settings.timeout.toNanos()
        val task = FutureTask { fetch(ownerId, viewerId, deadline) }
        Thread.startVirtualThread(task)
        return runCatching { task.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS) }
            .onFailure {
                task.cancel(true)
                if (it is InterruptedException) Thread.currentThread().interrupt()
                val cause = if (it is ExecutionException) it.cause ?: it else it
                // Exception messages can contain credentials or response bodies, so only the kind of failure is logged.
                log.warn("Social relation lookup failed: {}", (cause as? SocialStatusException)?.message ?: cause.javaClass.simpleName)
            }.getOrNull()
    }

    private fun fetch(
        ownerId: UUID,
        viewerId: UUID,
        deadline: Long,
    ): Relation {
        val body = socialJson.writeValueAsBytes(mapOf("viewerId" to viewerId, "authorIds" to listOf(ownerId)))
        val first = lookup(body, deadline)
        // The rejected token is already dropped: one retry with a new one, within the same deadline.
        val response = if (first.statusCode() == 401) lookup(body, deadline) else first
        val items = jsonBody("lookup", response).required("items")
        require(items.isArray && items.size() == 1)
        val item = items.required(0)
        require(item.required("authorId").stringValue() == ownerId.toString())
        return Relation(blocked = item.required("blocked").booleanValue(), viewerFollowsOwner = item.required("following").booleanValue())
    }

    private fun lookup(
        body: ByteArray,
        deadline: Long,
    ): HttpResponse<ByteArray> {
        val token = tokens.current(deadline)
        val request =
            HttpRequest
                .newBuilder(socialEndpoint(settings.baseUrl.trimEnd('/') + "/api/v1/internal/relationships/lookup"))
                .header("Authorization", "Bearer ${token.value}")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
        return socialSend(request, deadline).also { if (it.statusCode() == 401) tokens.reject(token) }
    }
}

/** The message holds only the stage and the status, so it may be logged. */
internal class SocialStatusException(
    stage: String,
    status: Int,
) : RuntimeException("$stage HTTP $status")

private const val MAX_RESPONSE_BYTES = 65536L

private val socialJson =
    JsonMapper
        .builder()
        .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .build()

private val socialClient = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build()

internal fun socialEndpoint(url: String): URI =
    URI.create(url).also {
        require(it.scheme in setOf("http", "https") && it.host != null)
        require(it.rawUserInfo == null && it.rawQuery == null && it.rawFragment == null)
    }

internal fun socialSend(
    request: HttpRequest.Builder,
    deadline: Long,
): HttpResponse<ByteArray> =
    socialClient.send(
        request.header("Accept", "application/json").timeout(Duration.ofNanos(deadline - System.nanoTime())).build(),
        HttpResponse.BodyHandlers.limiting(HttpResponse.BodyHandlers.ofByteArray(), MAX_RESPONSE_BYTES),
    )

internal fun jsonBody(
    stage: String,
    response: HttpResponse<ByteArray>,
): JsonNode {
    if (response.statusCode() != 200) throw SocialStatusException(stage, response.statusCode())
    return socialJson.readTree(response.body())
}
