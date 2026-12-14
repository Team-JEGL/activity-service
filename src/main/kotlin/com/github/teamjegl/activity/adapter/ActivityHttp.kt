package com.github.teamjegl.activity.adapter

import com.github.teamjegl.activity.application.ActivityService
import com.github.teamjegl.activity.application.Page
import com.github.teamjegl.activity.application.PublicRecord
import com.github.teamjegl.activity.domain.CorrectViewing
import com.github.teamjegl.activity.domain.Platform
import com.github.teamjegl.activity.domain.RecordView
import com.github.teamjegl.activity.domain.RecordViewing
import com.github.teamjegl.activity.domain.Verification
import com.github.teamjegl.activity.domain.Visibility
import org.springframework.http.ResponseEntity
import org.springframework.security.core.annotation.AuthenticationPrincipal
import org.springframework.security.oauth2.jwt.Jwt
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.LocalDate
import java.util.UUID

/**
 * Single ingestion request for every client (Web through web-bff and Project-B desktop). The body never carries the
 * user: the authenticated token subject is the owner. `platform` is recorded as provenance only.
 */
data class RecordViewingRequest(
    val contentId: UUID,
    val viewedOn: LocalDate,
    val platform: Platform,
    val visibility: Visibility = Visibility.PRIVATE,
)

data class CorrectionRequest(
    val viewedOn: LocalDate,
    val expectedVersion: Int,
)

@RestController
@RequestMapping("/api/v1")
class ActivityHttp(
    private val service: ActivityService,
) {
    @PostMapping("/viewing-records")
    fun record(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestBody body: RecordViewingRequest,
    ): ResponseEntity<Map<String, Any?>> {
        val result =
            service.record(RecordViewing(subject(jwt), body.contentId, body.viewedOn, body.visibility, body.platform))
        return ResponseEntity.status(if (result.created) 201 else 200).body(ownJson(result.view))
    }

    @GetMapping("/viewing-records")
    fun own(
        @AuthenticationPrincipal jwt: Jwt,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): Map<String, Any?> = pageJson(service.own(subject(jwt), cursor, limit), ::ownJson)

    @GetMapping("/viewing-records/{recordId}")
    fun get(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable recordId: UUID,
    ): Map<String, Any?> = ownJson(service.get(subject(jwt), recordId))

    @PostMapping("/viewing-records/{recordId}/corrections")
    fun correct(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable recordId: UUID,
        @RequestBody body: CorrectionRequest,
    ): Map<String, Any?> = ownJson(service.correct(CorrectViewing(subject(jwt), recordId, body.viewedOn, body.expectedVersion)))

    @GetMapping("/users/{userId}/viewing-records")
    fun visible(
        @AuthenticationPrincipal jwt: Jwt,
        @PathVariable userId: UUID,
        @RequestParam(required = false) cursor: String?,
        @RequestParam(defaultValue = "20") limit: Int,
    ): Map<String, Any?> = pageJson(service.visible(userId, subject(jwt), cursor, limit), ::publicJson)

    private fun subject(jwt: Jwt): UUID = UUID.fromString(jwt.subject)
}

private fun <T> pageJson(
    page: Page<T>,
    item: (T) -> Map<String, Any?>,
): Map<String, Any?> = mapOf("items" to page.items.map(item), "nextCursor" to page.nextCursor)

private fun verificationJson(verification: Verification): Map<String, Any?> =
    mapOf(
        "status" to verification.status.name,
        "level" to verification.level.name,
        "decidedAt" to verification.createdAt.toString(),
    )

private fun ownJson(view: RecordView): Map<String, Any?> {
    val record = view.record
    return mapOf(
        "recordId" to record.recordId,
        "userId" to record.userId,
        "contentId" to record.contentId,
        "viewedOn" to record.viewedOn.toString(),
        "round" to view.round,
        "visibility" to record.visibility.name,
        "platform" to record.platform.name,
        "version" to record.version,
        "createdAt" to record.createdAt.toString(),
        "updatedAt" to record.updatedAt.toString(),
        "verification" to verificationJson(view.verification),
        "corrections" to
            view.corrections.map {
                mapOf(
                    "correctionId" to it.correctionId,
                    "recordVersion" to it.recordVersion,
                    "previousViewedOn" to it.previousViewedOn.toString(),
                    "viewedOn" to it.correctedViewedOn.toString(),
                    "correctedAt" to it.correctedAt.toString(),
                )
            },
    )
}

private fun publicJson(item: PublicRecord): Map<String, Any?> =
    mapOf(
        "recordId" to item.record.recordId,
        "userId" to item.record.userId,
        "contentId" to item.record.contentId,
        "viewedOn" to item.record.viewedOn.toString(),
        "verification" to verificationJson(item.verification),
    )
