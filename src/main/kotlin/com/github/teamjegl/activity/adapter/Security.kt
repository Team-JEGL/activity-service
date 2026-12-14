package com.github.teamjegl.activity.adapter

import com.github.teamjegl.activity.domain.isUuid7
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.http.HttpMethod
import org.springframework.security.authorization.AuthorizationDecision
import org.springframework.security.authorization.AuthorizationManager
import org.springframework.security.config.annotation.web.builders.HttpSecurity
import org.springframework.security.config.http.SessionCreationPolicy
import org.springframework.security.oauth2.core.OAuth2Error
import org.springframework.security.oauth2.core.OAuth2TokenValidatorResult
import org.springframework.security.oauth2.jose.jws.SignatureAlgorithm
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.security.oauth2.jwt.JwtDecoder
import org.springframework.security.oauth2.jwt.JwtIssuerValidator
import org.springframework.security.oauth2.jwt.JwtTypeValidator
import org.springframework.security.oauth2.jwt.JwtValidators
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder
import org.springframework.security.oauth2.server.resource.web.BearerTokenAuthenticationEntryPoint
import org.springframework.security.oauth2.server.resource.web.access.BearerTokenAccessDeniedHandler
import org.springframework.security.web.SecurityFilterChain
import org.springframework.security.web.access.intercept.RequestAuthorizationContext
import tools.jackson.databind.ObjectMapper
import java.time.Instant

private const val CLOCK_SKEW_SECONDS = 60L
private val log = LoggerFactory.getLogger(Security::class.java)

/**
 * The activity audience and scopes are not registered in the auth-service catalog yet (scopes.yaml). They are therefore
 * configuration, not code: `activity.auth.audience`, `activity.auth.read-scope`, `activity.auth.write-scope`.
 * While a value is blank the API fails closed (no token is accepted / no request is authorized).
 */
@Configuration(proxyBeanMethods = false)
class Security(
    @Value("\${activity.auth.audience:}") private val audience: String,
    @Value("\${activity.auth.read-scope:}") private val readScope: String,
    @Value("\${activity.auth.write-scope:}") private val writeScope: String,
) {
    init {
        if (audience.isBlank() || readScope.isBlank() || writeScope.isBlank()) {
            log.warn("Activity audience or scopes are not configured; the viewing record API rejects every request")
        }
    }

    @Bean
    fun decoder(
        @Value("\${activity.jwt.issuer}") issuer: String,
        @Value("\${activity.jwt.jwks}") jwks: String,
    ): JwtDecoder {
        val decoder =
            NimbusJwtDecoder
                .withJwkSetUri(jwks)
                .validateType(false)
                .jwsAlgorithm(SignatureAlgorithm.RS256)
                .build()
        val tokenType = JwtTypeValidator("JWT", "at+jwt", "application/at+jwt").apply { setAllowEmpty(true) }
        val base = JwtValidators.createDefaultWithValidators(JwtIssuerValidator(issuer), tokenType)
        // AUTH_INTERFACE 4.1/4.2: iss, exp, iat, aud (string or array), jti, client_id and scope are required on every token.
        decoder.setJwtValidator { jwt ->
            val result = base.validate(jwt)
            when {
                result.hasErrors() -> {
                    result
                }

                audience.isBlank() || audience !in jwt.audience.orEmpty() -> {
                    invalidToken()
                }

                jwt.expiresAt == null || jwt.issuedAt?.let { it <= Instant.now().plusSeconds(CLOCK_SKEW_SECONDS) } != true -> {
                    invalidToken()
                }

                listOf("jti", "client_id", "scope").any { (jwt.claims[it] as? String).isNullOrBlank() } -> {
                    invalidToken()
                }

                else -> {
                    OAuth2TokenValidatorResult.success()
                }
            }
        }
        return decoder
    }

    @Bean
    fun filterChain(
        http: HttpSecurity,
        json: ObjectMapper,
    ): SecurityFilterChain {
        val entry = BearerTokenAuthenticationEntryPoint()
        val denied = BearerTokenAccessDeniedHandler()
        http
            .csrf { it.disable() }
            .sessionManagement { it.sessionCreationPolicy(SessionCreationPolicy.STATELESS) }
            .authorizeHttpRequests {
                it
                    .requestMatchers(
                        HttpMethod.GET,
                        "/api/v1/viewing-records",
                        "/api/v1/viewing-records/*",
                        "/api/v1/users/*/viewing-records",
                    ).access(userScope(readScope))
                    .requestMatchers(HttpMethod.POST, "/api/v1/viewing-records", "/api/v1/viewing-records/*/corrections")
                    .access(userScope(writeScope))
                    .anyRequest()
                    .denyAll()
            }.exceptionHandling {
                it.authenticationEntryPoint { request, response, exception ->
                    entry.commence(request, response, exception)
                    writeProblem(json, request, response, "AUTH_UNAUTHENTICATED")
                }
                it.accessDeniedHandler { request, response, exception ->
                    denied.handle(request, response, exception)
                    writeProblem(json, request, response, request.getAttribute("activity.auth.failure") as? String ?: "AUTH_FORBIDDEN")
                }
            }.oauth2ResourceServer {
                it.jwt { }
                it.authenticationEntryPoint { request, response, exception ->
                    entry.commence(request, response, exception)
                    writeProblem(json, request, response, "AUTH_UNAUTHENTICATED")
                }
            }
        return http.build()
    }

    private fun userScope(scope: String): AuthorizationManager<RequestAuthorizationContext> =
        AuthorizationManager { auth, context ->
            val jwt = auth.get().principal as? Jwt
            val failure = authorizationFailure(jwt, scope)
            if (failure != null) context.request.setAttribute("activity.auth.failure", failure)
            AuthorizationDecision(failure == null)
        }

    private fun authorizationFailure(
        jwt: Jwt?,
        scope: String,
    ): String? {
        val scopes = (jwt?.claims?.get("scope") as? String).orEmpty().split(' ')
        return when {
            scope.isBlank() || scope !in scopes -> "AUTH_INSUFFICIENT_SCOPE"
            jwt == null || !isUser(jwt) -> "AUTH_FORBIDDEN"
            else -> null
        }
    }

    /** AUTH_INTERFACE 4.1 user token: UUIDv7 sub different from client_id, roles, auth_time, amr and sid. */
    private fun isUser(jwt: Jwt): Boolean =
        jwt.subject?.let(::isUuid7) == true &&
            jwt.subject != jwt.claims["client_id"] &&
            !(jwt.claims["sid"] as? String).isNullOrBlank() &&
            claimList(jwt, "roles").isNotEmpty() &&
            jwt.claims.containsKey("amr") && jwt.claims["amr"] is List<*> &&
            jwt.claims["auth_time"] != null

    private fun claimList(
        jwt: Jwt,
        name: String,
    ): List<*> = (jwt.claims[name] as? List<*>).orEmpty()

    private fun invalidToken(): OAuth2TokenValidatorResult =
        OAuth2TokenValidatorResult.failure(OAuth2Error("invalid_token", "Token claims are invalid", null))
}

private fun writeProblem(
    json: ObjectMapper,
    request: HttpServletRequest,
    response: HttpServletResponse,
    code: String,
) {
    response.contentType = "application/problem+json"
    json.writeValue(response.outputStream, problem(request, response.status, code))
}
