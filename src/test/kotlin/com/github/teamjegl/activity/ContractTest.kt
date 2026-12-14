package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.ENVELOPE_SCHEMA
import com.github.teamjegl.activity.adapter.EnvelopeValidator
import com.github.teamjegl.activity.application.ActivityFailure
import com.github.teamjegl.activity.application.ActivityService
import com.github.teamjegl.activity.application.ActivityStore
import com.github.teamjegl.activity.application.Cursor
import com.github.teamjegl.activity.application.OutboxEvent
import com.github.teamjegl.activity.application.PublicRecord
import com.github.teamjegl.activity.application.RecordEvents
import com.github.teamjegl.activity.application.UnavailableRelationships
import com.github.teamjegl.activity.domain.Correction
import com.github.teamjegl.activity.domain.Platform
import com.github.teamjegl.activity.domain.PrincipalRef
import com.github.teamjegl.activity.domain.PrincipalType
import com.github.teamjegl.activity.domain.RecordView
import com.github.teamjegl.activity.domain.RecordViewing
import com.github.teamjegl.activity.domain.Verification
import com.github.teamjegl.activity.domain.VerificationLevel
import com.github.teamjegl.activity.domain.VerificationStatus
import com.github.teamjegl.activity.domain.ViewingRecord
import com.github.teamjegl.activity.domain.Visibility
import com.github.teamjegl.activity.domain.uuid7
import com.networknt.schema.InputFormat
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import tools.jackson.databind.json.JsonMapper
import java.io.File
import java.time.Clock
import java.time.Instant
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.UUID

object Contracts {
    private val registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)
    private val envelope = EnvelopeValidator.load(ENVELOPE_SCHEMA)

    fun envelopeErrors(json: String): List<Any> = envelope.validate(json, InputFormat.JSON) { formats(it) }.toList()

    fun dataErrors(
        type: String,
        json: String,
    ): List<Any> =
        registry
            .getSchema(File("contracts/events/schemas/$type.schema.json").readText())
            .validate(json, InputFormat.JSON) { formats(it) }
            .toList()

    private fun formats(context: com.networknt.schema.ExecutionContext) {
        context.executionConfig { it.formatAssertionsEnabled(true) }
    }
}

class ContractTest {
    private val json = JsonMapper.builder().build()
    private val now = Instant.parse("2026-12-14T03:00:00.123Z")
    private val record =
        ViewingRecord(uuid7(now), uuid7(now), uuid7(now), LocalDate.parse("2026-12-14"), Visibility.PRIVATE, Platform.WEB, 1, now, now)
    private val verification =
        Verification(
            uuid7(now),
            record.recordId,
            VerificationStatus.SELF_REPORTED,
            VerificationLevel.SELF_REPORTED,
            PrincipalRef(PrincipalType.USER, record.userId),
            now,
        )

    @Test
    fun `envelope comes from platform-common common-contracts 1_4_0`() {
        val schema = EnvelopeValidator::class.java.getResource(ENVELOPE_SCHEMA)
        assertThat(schema).isNotNull()
        assertThat(schema!!.toString()).contains("common-contracts-1.4.0")
        assertThat(schema.readText()).contains("urn:team-jegl:contracts:platform-common:schema:cloudevent-envelope:1.4.0")
    }

    @Test
    fun `created and corrected events match the envelope and producer data schemas`() {
        val correction = Correction(uuid7(now), record.recordId, 2, record.viewedOn, record.viewedOn.minusDays(1), record.userId, now)
        val events =
            listOf(
                RecordEvents.created(uuid7(now), record, verification),
                RecordEvents.corrected(uuid7(now), record, correction),
            )
        events.forEach { event ->
            val text = json.writeValueAsString(event)
            assertThat(Contracts.envelopeErrors(text)).isEmpty()
            assertThat(Contracts.dataErrors(event["type"] as String, json.writeValueAsString(event["data"]))).isEmpty()
            EnvelopeValidator().validate(text)
        }
    }

    @Test
    fun `envelope validator rejects events outside the 1_4_0 contract`() {
        val event = RecordEvents.created(uuid7(now), record, verification).toMutableMap()
        event["source"] = "/activity-svc"
        assertThatThrownBy { EnvelopeValidator().validate(json.writeValueAsString(event)) }.isInstanceOf(IllegalStateException::class.java)
        event["source"] = "/activity-service"
        event["id"] = UUID.randomUUID().toString()
        assertThatThrownBy { EnvelopeValidator().validate(json.writeValueAsString(event)) }.isInstanceOf(IllegalStateException::class.java)
    }

    @Test
    fun `data schema rejects presence or usage time on the record topic`() {
        val data = (RecordEvents.created(uuid7(now), record, verification)["data"] as Map<*, *>).toMutableMap()
        data["connectedSeconds"] = 600
        assertThat(Contracts.dataErrors("activity.record.created.v1", json.writeValueAsString(data))).isNotEmpty()
    }

    @Test
    fun `cursor round trips and rejects garbage`() {
        val cursor = Cursor(LocalDate.parse("2026-12-14"), record.recordId)
        assertThat(Cursor.decode(cursor.encode())).isEqualTo(cursor)
        assertThat(Cursor.decode(null)).isNull()
        assertThatThrownBy { Cursor.decode("x") }.isInstanceOf(IllegalArgumentException::class.java)
    }

    @Test
    fun `other viewers get nothing while the social relation is unknown`() {
        val service = ActivityService(NoStore, UnavailableRelationships, Clock.fixed(now, ZoneOffset.UTC))
        assertThat(service.visible(record.userId, uuid7(now), null, 20).items).isEmpty()
        assertThatThrownBy { service.visible(record.userId, uuid7(now), null, 0) }.isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { service.record(command(record.viewedOn)) }.isInstanceOf(ActivityFailure::class.java)
    }

    @Test
    fun `every event carries a correlationid and the common outbox key`() {
        val eventId = uuid7(now)
        val outbox = RecordEvents.outbox(eventId, record.recordId, RecordEvents.created(eventId, record, verification))
        assertThat(outbox.topic).isEqualTo("activity.record.events")
        assertThat(outbox.key).isEqualTo(record.recordId.toString())
        assertThat(outbox.envelope["correlationid"]).isEqualTo(eventId.toString())
    }

    private fun command(date: LocalDate) = RecordViewing(record.userId, record.contentId, date, Visibility.PRIVATE, Platform.WEB)

    private object NoStore : ActivityStore {
        override fun findDaily(
            userId: UUID,
            contentId: UUID,
            viewedOn: LocalDate,
        ): ViewingRecord? = null

        override fun contentApproved(contentId: UUID) = false

        override fun create(
            record: ViewingRecord,
            verification: Verification,
            event: OutboxEvent,
        ) = error("unused")

        override fun findRecord(recordId: UUID): ViewingRecord? = null

        override fun correct(
            record: ViewingRecord,
            correction: Correction,
            event: OutboxEvent,
        ) = error("unused")

        override fun view(recordId: UUID): RecordView = error("unused")

        override fun ownRecords(
            userId: UUID,
            cursor: Cursor?,
            limit: Int,
        ): List<RecordView> = emptyList()

        override fun visibleRecords(
            ownerId: UUID,
            visibilities: Set<Visibility>,
            cursor: Cursor?,
            limit: Int,
        ): List<PublicRecord> = emptyList()
    }
}
