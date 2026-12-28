package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.SocialRelationships
import com.github.teamjegl.activity.adapter.SocialSettings
import com.github.teamjegl.activity.domain.Relation
import com.nimbusds.jose.crypto.RSASSAVerifier
import com.nimbusds.jwt.SignedJWT
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.Executors

class SocialRelationshipsTest {
    private class MovableClock(
        var now: Instant = Instant.now(),
    ) : Clock() {
        override fun instant(): Instant = now

        override fun getZone(): ZoneId = ZoneOffset.UTC

        override fun withZone(zone: ZoneId): Clock = this
    }

    private val social = MockSocial()
    private val clock = MovableClock()
    private val relationships = SocialRelationships(social.settings(), clock)
    private val owner = id()
    private val viewer = id()

    @AfterEach
    fun stop() = social.close()

    @Test
    fun `strangers, followers and blocks in either direction are told apart`() {
        assertThat(relation()).isEqualTo(Relation(blocked = false, viewerFollowsOwner = false))
        social.follows += owner to viewer
        assertThat(relation()).isEqualTo(Relation(blocked = false, viewerFollowsOwner = false))
        social.follows += viewer to owner
        assertThat(relation()).isEqualTo(Relation(blocked = false, viewerFollowsOwner = true))
        social.blocks += owner to viewer
        assertThat(relation()?.blocked).isTrue()
        social.blocks.clear()
        social.blocks += viewer to owner
        assertThat(relation()?.blocked).isTrue()
    }

    @Test
    fun `the lookup uses a service token requested with the internal scope and a signed assertion`() {
        relation()
        val form = social.tokenForms.single()
        assertThat(form).containsEntry("grant_type", "client_credentials")
        assertThat(form).containsEntry("scope", "social.relationship.internal:read")
        assertThat(form).containsEntry("client_id", "svc-activity")
        val assertion = SignedJWT.parse(form["client_assertion"])
        assertThat(assertion.verify(RSASSAVerifier(social.key.toRSAPublicKey()))).isTrue()
        assertThat(assertion.header.keyID).isEqualTo(social.key.keyID)
        assertThat(assertion.jwtClaimsSet.issuer).isEqualTo("svc-activity")
        assertThat(assertion.jwtClaimsSet.subject).isEqualTo("svc-activity")
        assertThat(assertion.jwtClaimsSet.audience).containsExactly(social.tokenUrl)
        val request = social.lookups.single()
        assertThat(request.size()).isEqualTo(2)
        assertThat(request.path("viewerId").asString()).isEqualTo(viewer.toString())
        assertThat(request.path("authorIds").nodeList().map { it.asString() }).containsExactly(owner.toString())
    }

    @Test
    fun `the token is reused, renewed before it expires and never used after a failed renewal`() {
        relation()
        clock.now = clock.now.plusSeconds(839)
        relation()
        assertThat(social.tokenForms).hasSize(1)
        clock.now = clock.now.plusSeconds(1)
        assertThat(relation()).isNotNull()
        assertThat(social.tokenForms).hasSize(2)
        clock.now = clock.now.plusSeconds(840)
        social.tokenStatus = 503
        assertThat(relation()).isNull()
        assertThat(social.lookups).hasSize(3)
    }

    @Test
    fun `concurrent lookups share one token request`() {
        social.tokenDelay = Duration.ofMillis(200)
        Executors.newVirtualThreadPerTaskExecutor().use { pool ->
            val results = pool.invokeAll(List(8) { Callable { relation() } }).map { it.get() }
            assertThat(results).doesNotContainNull()
        }
        assertThat(social.tokenForms).hasSize(1)
    }

    @Test
    fun `a rejected token is replaced and the lookup retried once`() {
        relation()
        social.validToken = "rotated"
        assertThat(relation()).isNotNull()
        assertThat(social.tokenForms).hasSize(2)

        social.lookupReply = MockSocial.Reply(401, "{}")
        val before = social.lookups.size
        assertThat(relation()).isNull()
        assertThat(social.lookups).hasSize(before + 2)
    }

    @Test
    fun `slow tokens, slow lookups and stalled bodies end at the deadline as unknown`() {
        val slow = Duration.ofSeconds(5)
        val cases =
            mapOf<String, () -> Unit>(
                "token" to { social.tokenDelay = slow },
                "lookup" to { social.lookupDelay = slow },
                "body" to {
                    social.lookupDelay = slow
                    social.stallBody = true
                },
            )
        cases.forEach { (name, setUp) ->
            social.recover()
            val limited = SocialRelationships(social.settings(Duration.ofSeconds(1)), clock)
            if (name != "token") assertThat(limited.relation(owner, viewer)).describedAs(name).isNotNull()
            setUp()
            val started = System.nanoTime()
            assertThat(limited.relation(owner, viewer)).describedAs(name).isNull()
            assertThat(Duration.ofNanos(System.nanoTime() - started)).describedAs(name).isLessThan(Duration.ofSeconds(3))
        }
    }

    @Test
    fun `error statuses and answers outside the contract are unknown`() {
        assertThat(relation()).isNotNull()
        val item = """{"authorId":"$owner","following":true,"blocked":false}"""
        listOf(
            403 to "{}",
            429 to "{}",
            503 to "{}",
            200 to "",
            200 to "not json",
            200 to "{}",
            200 to """{"items":[]}""",
            200 to """{"items":[$item,$item]}""",
            200 to """{"items":[{"authorId":"${id()}","following":true,"blocked":false}]}""",
            200 to """{"items":[{"authorId":"$owner","following":true}]}""",
            200 to """{"items":[{"authorId":"$owner","following":true,"blocked":null}]}""",
            200 to """{"items":[{"authorId":"$owner","following":"true","blocked":false}]}""",
        ).forEach { (status, body) ->
            social.lookupReply = MockSocial.Reply(status, body)
            assertThat(relation()).describedAs("$status $body").isNull()
        }
    }

    @Test
    fun `nothing is called without complete settings or with ids social-service rejects`() {
        val full = social.settings()
        listOf(
            SocialSettings("", full.tokenUrl, full.clientId, full.clientSecret, full.timeout),
            SocialSettings(full.baseUrl, "", full.clientId, full.clientSecret, full.timeout),
            SocialSettings(full.baseUrl, full.tokenUrl, "", full.clientSecret, full.timeout),
            SocialSettings(full.baseUrl, full.tokenUrl, full.clientId, " ", full.timeout),
        ).forEach { assertThat(SocialRelationships(it, clock).relation(owner, viewer)).isNull() }
        assertThat(relationships.relation(UUID.randomUUID(), viewer)).isNull()
        assertThat(social.tokenForms).isEmpty()
        assertThat(social.lookups).isEmpty()
    }

    private fun relation(): Relation? = relationships.relation(owner, viewer)
}
