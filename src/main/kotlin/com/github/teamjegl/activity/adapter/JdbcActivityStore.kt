package com.github.teamjegl.activity.adapter

import com.github.teamjegl.activity.application.ActivityFailure
import com.github.teamjegl.activity.application.ActivityStore
import com.github.teamjegl.activity.application.Cursor
import com.github.teamjegl.activity.application.Failure
import com.github.teamjegl.activity.application.OutboxEvent
import com.github.teamjegl.activity.application.PublicRecord
import com.github.teamjegl.activity.domain.Correction
import com.github.teamjegl.activity.domain.Platform
import com.github.teamjegl.activity.domain.PrincipalRef
import com.github.teamjegl.activity.domain.PrincipalType
import com.github.teamjegl.activity.domain.RecordView
import com.github.teamjegl.activity.domain.Verification
import com.github.teamjegl.activity.domain.VerificationLevel
import com.github.teamjegl.activity.domain.VerificationStatus
import com.github.teamjegl.activity.domain.ViewingRecord
import com.github.teamjegl.activity.domain.Visibility
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.ObjectMapper
import java.sql.ResultSet
import java.sql.Timestamp
import java.time.Instant
import java.time.LocalDate
import java.util.UUID

private const val RECORD_COLUMNS =
    """
    r.id, r.user_id, r.content_id, r.viewed_on, r.visibility, r.platform, r.version, r.created_at, r.updated_at,
    v.id as v_id, v.status as v_status, v.level as v_level, v.decided_by_type, v.decided_by_id, v.created_at as v_created_at
    """

private const val LATEST_VERIFICATION =
    """
    join lateral (
        select * from activity_verification latest where latest.record_id = r.id order by latest.created_at desc, latest.id desc limit 1
    ) v on true
    """

private const val ROUND =
    """
    (select count(*) from viewing_record earlier
     where earlier.user_id = r.user_id and earlier.content_id = r.content_id
       and (earlier.viewed_on, earlier.id) <= (r.viewed_on, r.id)) as round
    """

class JdbcActivityStore(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val json: ObjectMapper,
    private val envelopes: EnvelopeValidator,
) : ActivityStore {
    override fun findDaily(
        userId: UUID,
        contentId: UUID,
        viewedOn: LocalDate,
    ): ViewingRecord? =
        jdbc
            .sql("select r.* from viewing_record r where user_id = ? and content_id = ? and viewed_on = ?")
            .params(userId, contentId, viewedOn)
            .query { rs, _ -> record(rs) }
            .optional()
            .orElse(null)

    override fun contentApproved(contentId: UUID): Boolean =
        jdbc
            .sql("select count(*) from content_reference where content_id = ? and review_status = 'APPROVED'")
            .param(contentId)
            .query(Long::class.java)
            .single() > 0

    override fun create(
        record: ViewingRecord,
        verification: Verification,
        event: OutboxEvent,
    ): Boolean =
        tx.execute {
            val inserted =
                jdbc
                    .sql(
                        """
                        insert into viewing_record (id, user_id, content_id, viewed_on, visibility, platform, version, created_at, updated_at)
                        values (?, ?, ?, ?, ?, ?, ?, ?, ?)
                        on conflict on constraint viewing_record_daily do nothing
                        """.trimIndent(),
                    ).params(
                        record.recordId,
                        record.userId,
                        record.contentId,
                        record.viewedOn,
                        record.visibility.name,
                        record.platform.name,
                        record.version,
                        Timestamp.from(record.createdAt),
                        Timestamp.from(record.updatedAt),
                    ).update()
            if (inserted == 1) {
                jdbc
                    .sql(
                        """
                        insert into activity_verification (id, record_id, status, level, decided_by_type, decided_by_id, created_at)
                        values (?, ?, ?, ?, ?, ?, ?)
                        """.trimIndent(),
                    ).params(
                        verification.verificationId,
                        verification.recordId,
                        verification.status.name,
                        verification.level.name,
                        verification.decidedBy.type.name,
                        verification.decidedBy.id,
                        Timestamp.from(verification.createdAt),
                    ).update()
                outbox(event, record.createdAt)
            }
            inserted == 1
        } == true

    override fun findRecord(recordId: UUID): ViewingRecord? =
        jdbc
            .sql("select r.* from viewing_record r where id = ?")
            .param(recordId)
            .query { rs, _ -> record(rs) }
            .optional()
            .orElse(null)

    override fun correct(
        record: ViewingRecord,
        correction: Correction,
        event: OutboxEvent,
    ) {
        tx.executeWithoutResult {
            val updated =
                try {
                    jdbc
                        .sql("update viewing_record set viewed_on = ?, version = ?, updated_at = ? where id = ? and version = ?")
                        .params(
                            correction.correctedViewedOn,
                            correction.recordVersion,
                            Timestamp.from(correction.correctedAt),
                            record.recordId,
                            record.version,
                        ).update()
                } catch (_: DuplicateKeyException) {
                    throw ActivityFailure(Failure.RECORD_DATE_TAKEN)
                }
            if (updated != 1) throw ActivityFailure(Failure.RECORD_VERSION_CONFLICT)
            jdbc
                .sql(
                    """
                    insert into viewing_record_correction
                        (id, record_id, record_version, previous_viewed_on, corrected_viewed_on, corrected_by, corrected_at)
                    values (?, ?, ?, ?, ?, ?, ?)
                    """.trimIndent(),
                ).params(
                    correction.correctionId,
                    correction.recordId,
                    correction.recordVersion,
                    correction.previousViewedOn,
                    correction.correctedViewedOn,
                    correction.correctedBy,
                    Timestamp.from(correction.correctedAt),
                ).update()
            outbox(event, correction.correctedAt)
        }
    }

    override fun view(recordId: UUID): RecordView =
        withCorrections(
            jdbc
                .sql("select $RECORD_COLUMNS, $ROUND from viewing_record r $LATEST_VERIFICATION where r.id = ?")
                .param(recordId)
                .query { rs, _ -> partialView(rs) }
                .list(),
        ).single()

    override fun ownRecords(
        userId: UUID,
        cursor: Cursor?,
        limit: Int,
    ): List<RecordView> {
        val after = if (cursor == null) "" else "and (r.viewed_on, r.id) < (:on, :cursor)"
        val spec =
            jdbc
                .sql(
                    """
                    select $RECORD_COLUMNS, $ROUND from viewing_record r $LATEST_VERIFICATION
                    where r.user_id = :user $after
                    order by r.viewed_on desc, r.id desc limit :limit
                    """.trimIndent(),
                ).param("user", userId)
                .param("limit", limit)
        cursor?.let { spec.param("on", it.viewedOn).param("cursor", it.recordId) }
        return withCorrections(spec.query { rs, _ -> partialView(rs) }.list())
    }

    override fun visibleRecords(
        ownerId: UUID,
        viewerId: UUID,
        cursor: Cursor?,
        limit: Int,
    ): List<PublicRecord> {
        val after = if (cursor == null) "" else "and (r.viewed_on, r.id) < (:on, :cursor)"
        val spec =
            jdbc
                .sql(
                    """
                    select $RECORD_COLUMNS from viewing_record r $LATEST_VERIFICATION
                    where r.user_id = :owner and r.visibility = 'PUBLIC' $after
                      and exists (
                        select 1 from content_reference c
                        where c.content_id = r.content_id and c.review_status = 'APPROVED' and c.visibility = 'PUBLIC'
                      )
                      and not exists (
                        select 1 from social_block_reference b
                        where b.active and ((b.blocker_id = :owner and b.blocked_id = :viewer)
                           or (b.blocker_id = :viewer and b.blocked_id = :owner))
                      )
                    order by r.viewed_on desc, r.id desc limit :limit
                    """.trimIndent(),
                ).param("owner", ownerId)
                .param("viewer", viewerId)
                .param("limit", limit)
        cursor?.let { spec.param("on", it.viewedOn).param("cursor", it.recordId) }
        return spec.query { rs, _ -> PublicRecord(record(rs), verification(rs)) }.list()
    }

    private fun outbox(
        event: OutboxEvent,
        createdAt: Instant,
    ) {
        val payload = json.writeValueAsString(event.envelope)
        envelopes.validate(payload)
        jdbc
            .sql("insert into record_outbox (event_id, record_id, payload, created_at) values (?, ?, cast(? as jsonb), ?)")
            .params(event.eventId, event.recordId, payload, Timestamp.from(createdAt))
            .update()
    }

    private fun withCorrections(views: List<RecordView>): List<RecordView> {
        if (views.isEmpty()) return views
        val corrections =
            jdbc
                .sql("select * from viewing_record_correction where record_id in (:ids) order by record_version")
                .param("ids", views.map { it.record.recordId })
                .query { rs, _ ->
                    Correction(
                        correctionId = rs.getObject("id", UUID::class.java),
                        recordId = rs.getObject("record_id", UUID::class.java),
                        recordVersion = rs.getInt("record_version"),
                        previousViewedOn = rs.getObject("previous_viewed_on", LocalDate::class.java),
                        correctedViewedOn = rs.getObject("corrected_viewed_on", LocalDate::class.java),
                        correctedBy = rs.getObject("corrected_by", UUID::class.java),
                        correctedAt = rs.getTimestamp("corrected_at").toInstant(),
                    )
                }.list()
                .groupBy { it.recordId }
        return views.map { it.copy(corrections = corrections[it.record.recordId].orEmpty()) }
    }

    private fun partialView(rs: ResultSet): RecordView = RecordView(record(rs), verification(rs), rs.getInt("round"), emptyList())

    private fun record(rs: ResultSet): ViewingRecord =
        ViewingRecord(
            recordId = rs.getObject("id", UUID::class.java),
            userId = rs.getObject("user_id", UUID::class.java),
            contentId = rs.getObject("content_id", UUID::class.java),
            viewedOn = rs.getObject("viewed_on", LocalDate::class.java),
            visibility = Visibility.valueOf(rs.getString("visibility")),
            platform = Platform.valueOf(rs.getString("platform")),
            version = rs.getInt("version"),
            createdAt = rs.getTimestamp("created_at").toInstant(),
            updatedAt = rs.getTimestamp("updated_at").toInstant(),
        )

    private fun verification(rs: ResultSet): Verification =
        Verification(
            verificationId = rs.getObject("v_id", UUID::class.java),
            recordId = rs.getObject("id", UUID::class.java),
            status = VerificationStatus.valueOf(rs.getString("v_status")),
            level = VerificationLevel.valueOf(rs.getString("v_level")),
            decidedBy =
                PrincipalRef(
                    PrincipalType.valueOf(rs.getString("decided_by_type")),
                    rs.getObject("decided_by_id", UUID::class.java),
                ),
            createdAt = rs.getTimestamp("v_created_at").toInstant(),
        )
}
