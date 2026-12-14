package com.github.teamjegl.activity.application

import com.github.teamjegl.activity.domain.CorrectViewing
import com.github.teamjegl.activity.domain.Correction
import com.github.teamjegl.activity.domain.LATEST_OFFSET
import com.github.teamjegl.activity.domain.PrincipalRef
import com.github.teamjegl.activity.domain.PrincipalType
import com.github.teamjegl.activity.domain.RecordView
import com.github.teamjegl.activity.domain.RecordViewing
import com.github.teamjegl.activity.domain.Verification
import com.github.teamjegl.activity.domain.VerificationLevel
import com.github.teamjegl.activity.domain.VerificationStatus
import com.github.teamjegl.activity.domain.ViewingRecord
import com.github.teamjegl.activity.domain.uuid7
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.temporal.ChronoUnit
import java.util.UUID

enum class Failure(
    val status: Int,
) {
    CONTENT_NOT_APPROVED(422),
    RECORD_NOT_FOUND(404),
    RECORD_DATE_TAKEN(409),
    RECORD_VERSION_CONFLICT(409),
}

class ActivityFailure(
    val failure: Failure,
) : RuntimeException(failure.name)

data class Recorded(
    val view: RecordView,
    val created: Boolean,
)

data class Page<T>(
    val items: List<T>,
    val nextCursor: String?,
)

/** Cursor for (viewed_on desc, id desc) keyset pagination. */
data class Cursor(
    val viewedOn: LocalDate,
    val recordId: UUID,
) {
    fun encode(): String = "$viewedOn~$recordId"

    companion object {
        fun decode(value: String?): Cursor? =
            value?.let {
                val parts = it.split('~')
                require(parts.size == 2)
                Cursor(LocalDate.parse(parts[0]), UUID.fromString(parts[1]))
            }
    }
}

/** Public projection of another user's record. Verification is shown, owner-only data (round, history) is not. */
data class PublicRecord(
    val record: ViewingRecord,
    val verification: Verification,
)

/** Outbox event already wrapped in the platform-common 1.4.0 CloudEvent envelope. */
data class OutboxEvent(
    val eventId: UUID,
    val recordId: UUID,
    val envelope: Map<String, Any>,
)

interface ActivityStore {
    fun findDaily(
        userId: UUID,
        contentId: UUID,
        viewedOn: LocalDate,
    ): ViewingRecord?

    fun contentApproved(contentId: UUID): Boolean

    /** Inserts record, first verification and outbox event atomically. Returns false when the daily key already exists. */
    fun create(
        record: ViewingRecord,
        verification: Verification,
        event: OutboxEvent,
    ): Boolean

    fun findRecord(recordId: UUID): ViewingRecord?

    /** Applies a correction with optimistic locking. Throws [ActivityFailure] on version or date conflicts. */
    fun correct(
        record: ViewingRecord,
        correction: Correction,
        event: OutboxEvent,
    )

    fun view(recordId: UUID): RecordView

    fun ownRecords(
        userId: UUID,
        cursor: Cursor?,
        limit: Int,
    ): List<RecordView>

    /** Records of [ownerId] that [viewerId] may see: PUBLIC, content approved and public, no block in either direction. */
    fun visibleRecords(
        ownerId: UUID,
        viewerId: UUID,
        cursor: Cursor?,
        limit: Int,
    ): List<PublicRecord>
}

const val MAX_PAGE = 50

class ActivityService(
    private val store: ActivityStore,
    private val clock: Clock,
) {
    fun record(command: RecordViewing): Recorded {
        requireNotFuture(command.viewedOn)
        val existing = store.findDaily(command.userId, command.contentId, command.viewedOn)
        return if (existing != null) Recorded(store.view(existing.recordId), created = false) else create(command)
    }

    private fun create(command: RecordViewing): Recorded {
        if (!store.contentApproved(command.contentId)) throw ActivityFailure(Failure.CONTENT_NOT_APPROVED)
        val now = now()
        val record =
            ViewingRecord(
                recordId = uuid7(now),
                userId = command.userId,
                contentId = command.contentId,
                viewedOn = command.viewedOn,
                visibility = command.visibility,
                platform = command.platform,
                version = 1,
                createdAt = now,
                updatedAt = now,
            )
        val verification =
            Verification(
                verificationId = uuid7(now),
                recordId = record.recordId,
                status = VerificationStatus.SELF_REPORTED,
                level = VerificationLevel.SELF_REPORTED,
                decidedBy = PrincipalRef(PrincipalType.USER, command.userId),
                createdAt = now,
            )
        val eventId = uuid7(now)
        val event = OutboxEvent(eventId, record.recordId, RecordEvents.created(eventId, record, verification))
        if (store.create(record, verification, event)) return Recorded(store.view(record.recordId), created = true)
        // A concurrent request with the same (user, content, date) key won the insert; return its record.
        val winner = store.findDaily(command.userId, command.contentId, command.viewedOn) ?: error("Daily record vanished")
        return Recorded(store.view(winner.recordId), created = false)
    }

    fun correct(command: CorrectViewing): RecordView {
        requireNotFuture(command.viewedOn)
        val record = owned(command.userId, command.recordId)
        if (record.version != command.expectedVersion) throw ActivityFailure(Failure.RECORD_VERSION_CONFLICT)
        require(record.viewedOn != command.viewedOn) { "Correction must change the viewing date" }
        val now = now()
        val correction =
            Correction(
                correctionId = uuid7(now),
                recordId = record.recordId,
                recordVersion = record.version + 1,
                previousViewedOn = record.viewedOn,
                correctedViewedOn = command.viewedOn,
                correctedBy = command.userId,
                correctedAt = now,
            )
        val eventId = uuid7(now)
        store.correct(record, correction, OutboxEvent(eventId, record.recordId, RecordEvents.corrected(eventId, record, correction)))
        return store.view(record.recordId)
    }

    fun get(
        userId: UUID,
        recordId: UUID,
    ): RecordView = store.view(owned(userId, recordId).recordId)

    fun own(
        userId: UUID,
        cursor: String?,
        limit: Int,
    ): Page<RecordView> {
        val items = store.ownRecords(userId, Cursor.decode(cursor), checkLimit(limit) + 1)
        return page(items, limit) { Cursor(it.record.viewedOn, it.record.recordId) }
    }

    fun visible(
        ownerId: UUID,
        viewerId: UUID,
        cursor: String?,
        limit: Int,
    ): Page<PublicRecord> {
        val items = store.visibleRecords(ownerId, viewerId, Cursor.decode(cursor), checkLimit(limit) + 1)
        return page(items, limit) { Cursor(it.record.viewedOn, it.record.recordId) }
    }

    private fun owned(
        userId: UUID,
        recordId: UUID,
    ): ViewingRecord = store.findRecord(recordId)?.takeIf { it.userId == userId } ?: throw ActivityFailure(Failure.RECORD_NOT_FOUND)

    private fun requireNotFuture(viewedOn: LocalDate) {
        require(!viewedOn.isAfter(LocalDate.now(clock.withZone(LATEST_OFFSET)))) { "Viewing date is in the future" }
    }

    private fun checkLimit(limit: Int): Int {
        require(limit in 1..MAX_PAGE) { "limit must be between 1 and $MAX_PAGE" }
        return limit
    }

    private fun <T> page(
        items: List<T>,
        limit: Int,
        cursor: (T) -> Cursor,
    ): Page<T> {
        val visible = items.take(limit)
        return Page(visible, if (items.size > limit) cursor(visible.last()).encode() else null)
    }

    private fun now(): Instant = clock.instant().truncatedTo(ChronoUnit.MILLIS)
}
