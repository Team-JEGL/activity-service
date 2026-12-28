package com.github.teamjegl.activity

import com.github.teamjegl.activity.domain.uuid7
import com.nimbusds.jose.JOSEObjectType
import com.nimbusds.jose.JWSAlgorithm
import com.nimbusds.jose.JWSHeader
import com.nimbusds.jose.JWSObject
import com.nimbusds.jose.Payload
import com.nimbusds.jose.crypto.RSASSASigner
import com.nimbusds.jose.jwk.JWKSet
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.time.Instant
import java.util.UUID

const val AUDIENCE = "activity-service"
const val READ_SCOPE = "activity.record:read"
const val WRITE_SCOPE = "activity.record:write"

fun id(): UUID = uuid7(Instant.now())

/** Signs access tokens and serves the matching JWKS for as long as the test JVM runs. */
object MockIssuer {
    const val ISSUER = "https://mock-issuer.invalid"
    private val keyPair = RSAKeyGenerator(2048).keyID("mock-test-key").generate()
    private val server =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/jwks") { exchange ->
                val payload = JWKSet(keyPair.toPublicJWK()).toString().toByteArray()
                exchange.responseHeaders.set("Content-Type", "application/json")
                exchange.sendResponseHeaders(200, payload.size.toLong())
                exchange.responseBody.use { it.write(payload) }
            }
            start()
        }
    val jwks: String get() = "http://127.0.0.1:${server.address.port}/jwks"

    /** A valid user token, changed by [override] and [drop]. */
    fun token(
        user: UUID = id(),
        override: Map<String, Any?> = emptyMap(),
        drop: Set<String> = emptySet(),
    ): String {
        val now = Instant.now().epochSecond
        val claims =
            mapOf(
                "iss" to ISSUER,
                "sub" to user.toString(),
                "aud" to listOf(AUDIENCE, "web-bff"),
                "iat" to now,
                "exp" to now + 300,
                "jti" to id().toString(),
                "client_id" to "web-bff",
                "scope" to "$READ_SCOPE $WRITE_SCOPE",
                "roles" to listOf("USER"),
                "sid" to id().toString(),
                "auth_time" to now,
                "amr" to listOf("pwd"),
            ) + override - drop
        val header =
            JWSHeader
                .Builder(JWSAlgorithm.RS256)
                .keyID(keyPair.keyID)
                .type(JOSEObjectType("at+jwt"))
                .build()
        return JWSObject(header, Payload(claims)).also { it.sign(RSASSASigner(keyPair)) }.serialize()
    }
}
