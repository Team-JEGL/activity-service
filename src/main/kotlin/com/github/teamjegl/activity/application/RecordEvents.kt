package com.github.teamjegl.activity.application

import com.github.teamjegl.activity.domain.Correction
import com.github.teamjegl.activity.domain.Verification
import com.github.teamjegl.activity.domain.ViewingRecord
import java.time.Instant
import java.util.UUID

const val RECORD_TOPIC = "activity.record.events"
const val CREATED_TYPE = "activity.record.created.v1"
const val CORRECTED_TYPE = "activity.record.corrected.v1"
const val ACTIVITY_TYPE_CONTENT_VIEWING = "CONTENT_VIEWING"

/**
 * Builders for `activity.record.events`. The envelope follows platform-common common-contracts 1.4.0
 * (`cloudevent-envelope-1.4.0.schema.json`); the data follows `contracts/events/schemas` in this repository.
 * Only the record-level facts are published. Presence/usage time is never sent on this topic.
 */
object RecordEvents {
    /**
     * Outbox row for the common outbox_event table: topic activity.record.events, key = recordId = partitionkey.
     * [sequence] is the record version the event produced, which orders the events of the record.
     */
    fun outbox(
        eventId: UUID,
        recordId: UUID,
        sequence: Int,
        envelope: Map<String, Any>,
    ): OutboxEvent = OutboxEvent(eventId, RECORD_TOPIC, recordId.toString(), sequence, envelope)

    fun created(
        eventId: UUID,
        record: ViewingRecord,
        verification: Verification,
    ): Map<String, Any> =
        envelope(
            eventId,
            CREATED_TYPE,
            record.recordId,
            record.createdAt,
            mapOf(
                "recordId" to record.recordId.toString(),
                "activityType" to ACTIVITY_TYPE_CONTENT_VIEWING,
                "userId" to record.userId.toString(),
                "target" to target(record),
                "viewedOn" to record.viewedOn.toString(),
                "visibility" to record.visibility.name,
                "platform" to record.platform.name,
                "verification" to mapOf("status" to verification.status.name, "level" to verification.level.name),
                "recordedAt" to record.createdAt.toString(),
            ),
        )

    fun corrected(
        eventId: UUID,
        record: ViewingRecord,
        correction: Correction,
    ): Map<String, Any> =
        envelope(
            eventId,
            CORRECTED_TYPE,
            record.recordId,
            correction.correctedAt,
            mapOf(
                "recordId" to record.recordId.toString(),
                "activityType" to ACTIVITY_TYPE_CONTENT_VIEWING,
                "userId" to record.userId.toString(),
                "target" to target(record),
                "recordVersion" to correction.recordVersion,
                "correctionId" to correction.correctionId.toString(),
                "previousViewedOn" to correction.previousViewedOn.toString(),
                "viewedOn" to correction.correctedViewedOn.toString(),
                "correctedAt" to correction.correctedAt.toString(),
            ),
        )

    private fun target(record: ViewingRecord): Map<String, String> =
        mapOf("namespace" to "platform", "type" to "content", "id" to record.contentId.toString())

    private fun envelope(
        eventId: UUID,
        type: String,
        recordId: UUID,
        time: Instant,
        data: Map<String, Any>,
    ): Map<String, Any> =
        mapOf(
            "specversion" to "1.0",
            "id" to eventId.toString(),
            "source" to "/activity-service",
            "type" to type,
            "subject" to "record/$recordId",
            "time" to time.toString(),
            "datacontenttype" to "application/json",
            "dataschema" to "urn:team-jegl:contracts:activity-service:event:$type",
            "partitionkey" to recordId.toString(),
            // Required on every new event (EVENT_CONTRACT_PLAN section 3). Each created or corrected event starts a
            // user flow of its own, so the flow is identified by this event's id. No causing event exists: no causationid.
            "correlationid" to eventId.toString(),
            "data" to data,
        )
}
