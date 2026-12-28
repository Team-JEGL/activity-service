package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.ActivityHttp
import com.github.teamjegl.activity.adapter.ProblemAdvice
import com.github.teamjegl.activity.adapter.Security
import com.github.teamjegl.activity.application.ActivityService
import com.github.teamjegl.activity.application.RelationshipPort
import jakarta.servlet.Filter
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.MapPropertySource
import org.springframework.http.HttpMethod
import org.springframework.http.MediaType
import org.springframework.mock.web.MockHttpServletResponse
import org.springframework.mock.web.MockServletContext
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request
import org.springframework.test.web.servlet.setup.MockMvcBuilders
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext
import org.springframework.web.servlet.config.annotation.EnableWebMvc
import tools.jackson.databind.ObjectMapper
import tools.jackson.databind.json.JsonMapper
import java.time.Clock
import java.time.Instant

/** The real filter chain and controller without a database: an accepted read is 200, an accepted write 422 (unknown content). */
class SecurityTest {
    @Configuration(proxyBeanMethods = false)
    @EnableWebMvc
    @EnableWebSecurity
    class Web {
        @Bean
        fun json(): ObjectMapper = JsonMapper.builder().findAndAddModules().build()

        @Bean
        fun service() = ActivityService(ContractTest.NoStore, RelationshipPort { _, _ -> null }, Clock.systemUTC())
    }

    private val complete =
        mapOf("activity.auth.audience" to AUDIENCE, "activity.auth.read-scope" to READ_SCOPE, "activity.auth.write-scope" to WRITE_SCOPE)

    @Test
    fun `one missing auth setting rejects reads and writes alike`() {
        val configured = mvc(complete)
        assertThat(read(configured, MockIssuer.token()).status).isEqualTo(200)
        assertThat(write(configured, MockIssuer.token()).status).isEqualTo(422)

        complete.keys.forEach { missing ->
            listOf(complete - missing, complete + (missing to " ")).forEach { settings ->
                val mvc = mvc(settings)
                listOf(READ_SCOPE, WRITE_SCOPE, "$READ_SCOPE $WRITE_SCOPE").forEach { scope ->
                    val token = MockIssuer.token(override = mapOf("scope" to scope))
                    assertThat(read(mvc, token).status).describedAs("read without $missing, token scope $scope").isEqualTo(401)
                    assertThat(write(mvc, token).status).describedAs("write without $missing, token scope $scope").isEqualTo(401)
                }
            }
        }
    }

    @Test
    fun `auth_time, amr and roles must have the values of the auth interface`() {
        val mvc = mvc(complete)
        val now = Instant.now().epochSecond
        val invalid =
            mapOf(
                "auth_time" to listOf(null, "$now", "2026-12-28T00:00:00Z", now + 0.5, 0, -1, now + 3600, now * 1000, true, listOf(now)),
                "amr" to
                    listOf(
                        null,
                        "pwd",
                        emptyList<String>(),
                        listOf("pwd", 1),
                        listOf("pwd", null),
                        listOf(""),
                        listOf("PWD"),
                        listOf("password"),
                    ),
                "roles" to
                    listOf(
                        null,
                        "USER",
                        emptyList<String>(),
                        listOf("USER", 1),
                        listOf("USER", null),
                        listOf(""),
                        listOf("user"),
                        listOf("OWNER"),
                    ),
            )
        invalid.forEach { (claim, values) ->
            values.forEach { value ->
                val token = MockIssuer.token(override = mapOf(claim to value))
                listOf(read(mvc, token), write(mvc, token)).forEach {
                    assertThat(it.status).describedAs("$claim=$value").isEqualTo(403)
                    assertThat(it.contentAsString).describedAs("$claim=$value").contains("AUTH_FORBIDDEN")
                }
            }
        }
    }

    @Test
    fun `a token without a valid iat is rejected even when it expires within the clock skew`() {
        val mvc = mvc(complete)
        val now = Instant.now().epochSecond
        val expiring = mapOf("exp" to now + 30)
        assertThat(read(mvc, MockIssuer.token(override = expiring)).status).isEqualTo(200)
        assertThat(write(mvc, MockIssuer.token(override = expiring)).status).isEqualTo(422)

        val missing = MockIssuer.token(override = expiring, drop = setOf("iat"))
        val malformed = listOf(null, "$now", true, 0, -1, now + 3600).map { MockIssuer.token(override = expiring + ("iat" to it)) }
        (listOf(missing) + malformed).forEachIndexed { index, token ->
            assertThat(read(mvc, token).status).describedAs("read, case $index").isEqualTo(401)
            assertThat(write(mvc, token).status).describedAs("write, case $index").isEqualTo(401)
        }
    }

    @Test
    fun `every role, several methods and an older login are accepted`() {
        val mvc = mvc(complete)
        val claims =
            mapOf(
                "roles" to listOf("USER", "MODERATOR", "ADMIN", "SUPER_ADMIN"),
                "amr" to listOf("pwd", "otp", "mfa"),
                "auth_time" to Instant.now().epochSecond - 86_400,
            )
        assertThat(read(mvc, MockIssuer.token(override = claims)).status).isEqualTo(200)
        assertThat(write(mvc, MockIssuer.token(override = claims)).status).isEqualTo(422)
    }

    private fun mvc(settings: Map<String, String>): MockMvc {
        val context = AnnotationConfigWebApplicationContext()
        context.servletContext = MockServletContext()
        val jwt = mapOf("activity.jwt.issuer" to MockIssuer.ISSUER, "activity.jwt.jwks" to MockIssuer.jwks)
        context.environment.propertySources.addFirst(MapPropertySource("test", settings + jwt))
        context.register(Web::class.java, Security::class.java, ActivityHttp::class.java, ProblemAdvice::class.java)
        context.refresh()
        return MockMvcBuilders
            .webAppContextSetup(context)
            .addFilters<org.springframework.test.web.servlet.setup.DefaultMockMvcBuilder>(
                context.getBean("springSecurityFilterChain", Filter::class.java),
            ).build()
    }

    private fun read(
        mvc: MockMvc,
        token: String,
    ): MockHttpServletResponse = call(mvc, HttpMethod.GET, token, "")

    private fun write(
        mvc: MockMvc,
        token: String,
    ): MockHttpServletResponse = call(mvc, HttpMethod.POST, token, """{"contentId":"${id()}","viewedOn":"2026-12-28","platform":"WEB"}""")

    private fun call(
        mvc: MockMvc,
        method: HttpMethod,
        token: String,
        body: String,
    ): MockHttpServletResponse =
        mvc
            .perform(
                request(method, "/api/v1/viewing-records")
                    .header("Authorization", "Bearer $token")
                    .contentType(MediaType.APPLICATION_JSON)
                    .content(body),
            ).andReturn()
            .response
}
