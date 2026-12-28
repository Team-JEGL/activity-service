package com.github.teamjegl.activity.adapter

import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.RSAKey
import com.nimbusds.jwt.JWTClaimsSet
import com.nimbusds.jwt.SignedJWT
import java.net.URLEncoder
import java.net.http.HttpRequest
import java.time.Clock
import java.time.Instant
import java.util.Date
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock

const val SOCIAL_LOOKUP_SCOPE = "social.relationship.internal:read"
private const val MAX_REFRESH_MARGIN_SECONDS = 60L
private const val ASSERTION_SECONDS = 60L
private val bearerToken = Regex("[A-Za-z0-9._~+/-]+=*")

/**
 * Service token of `svc-activity` (client_credentials with private_key_jwt). auth-service sets `aud=social-service` for
 * the scope. The token is replaced 60 seconds before it expires (half its lifetime when that is shorter than two minutes),
 * and concurrent callers share one token request.
 */
internal class SocialTokens(
    private val settings: SocialSettings,
    private val clock: Clock,
) {
    class Token(
        val value: String,
        val refreshAt: Instant,
    )

    private val cached = AtomicReference<Token?>()
    private val lock = ReentrantLock()

    /** Drops [token] unless a newer one has already replaced it. */
    fun reject(token: Token) {
        cached.compareAndSet(token, null)
    }

    fun current(deadline: Long): Token {
        usable()?.let { return it }
        if (!lock.tryLock(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) throw TimeoutException()
        return try {
            usable() ?: issue(deadline).also(cached::set)
        } finally {
            lock.unlock()
        }
    }

    private fun usable(): Token? = cached.get()?.takeIf { clock.instant() < it.refreshAt }

    private fun issue(deadline: Long): Token {
        val now = clock.instant()
        val form =
            mapOf(
                "grant_type" to "client_credentials",
                "scope" to SOCIAL_LOOKUP_SCOPE,
                "client_id" to settings.clientId,
                "client_assertion_type" to "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
                "client_assertion" to assertion(now),
            ).entries.joinToString("&") { (name, value) -> "$name=${URLEncoder.encode(value, Charsets.UTF_8)}" }
        val request =
            HttpRequest
                .newBuilder(socialEndpoint(settings.tokenUrl))
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
        val root = jsonBody("token", socialSend(request, deadline))
        require(root.required("token_type").stringValue().equals("Bearer", ignoreCase = true))
        require(!root.has("scope") || root.required("scope").stringValue() == SOCIAL_LOOKUP_SCOPE)
        val value = root.required("access_token").stringValue()
        require(bearerToken.matches(value))
        val seconds = root.required("expires_in").longValue()
        require(seconds > 0)
        return Token(value, now.plusSeconds(seconds - minOf(MAX_REFRESH_MARGIN_SECONDS, seconds / 2)))
    }

    private fun assertion(now: Instant): String {
        val key = RSAKey.parse(settings.clientSecret)
        require(!key.keyID.isNullOrBlank())
        val claims =
            JWTClaimsSet
                .Builder()
                .issuer(settings.clientId)
                .subject(settings.clientId)
                .audience(settings.tokenUrl)
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(ASSERTION_SECONDS)))
                .jwtID(UUID.randomUUID().toString())
                .build()
        val header = JWSHeader.Builder(JWSAlgorithm.RS256).keyID(key.keyID).build()
        return SignedJWT(header, claims).apply { sign(RSASSASigner(key)) }.serialize()
    }
}
