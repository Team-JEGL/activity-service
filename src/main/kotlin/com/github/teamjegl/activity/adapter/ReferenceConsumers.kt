package com.github.teamjegl.activity.adapter

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

const val CONTENT_TOPIC = "content.catalog.events"
const val SOCIAL_RELATIONSHIP_TOPIC = "social.relationship.events"

private val REVIEW_STATUS_BY_TYPE =
    mapOf(
        "content.catalog.item-approved.v1" to "APPROVED",
        "content.catalog.item-rejected.v1" to "REJECTED",
    )
private val CONTENT_TYPES =
    setOf("content.catalog.item-registered.v1", "content.catalog.item-updated.v1") + REVIEW_STATUS_BY_TYPE.keys
private val BLOCK_TYPES =
    mapOf("social.relationship.block-created.v2" to true, "social.relationship.block-deleted.v2" to false)

/**
 * Maintains local read models of data owned by other services. activity-service never becomes their source of truth:
 * rows here change only from the owner's events. Each CloudEvent id is applied once (consumed_event inbox).
 */
class ReferenceConsumers(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val json: ObjectMapper,
) {
    @KafkaListener(id = "activity-content-reference", topics = [CONTENT_TOPIC])
    fun content(value: String) = consume(value, "/content-service") { type, event -> applyContent(type, event) }

    @KafkaListener(id = "activity-block-reference", topics = [SOCIAL_RELATIONSHIP_TOPIC])
    fun social(value: String) = consume(value, "/social-service") { type, event -> applyBlock(type, event) }

    private fun consume(
        value: String,
        source: String,
        apply: (String, JsonNode) -> Unit,
    ) {
        val event = json.readTree(value)
        val id = UUID.fromString(event.path("id").asString())
        val type = event.path("type").asString()
        require(event.path("source").asString() == source) { "Unexpected source for $type" }
        tx.executeWithoutResult {
            val fresh =
                jdbc
                    .sql("insert into consumed_event (event_id, type, consumed_at) values (?, ?, now()) on conflict do nothing")
                    .params(id, type)
                    .update()
            if (fresh == 1) apply(type, event)
        }
    }

    private fun applyContent(
        type: String,
        event: JsonNode,
    ) {
        if (type !in CONTENT_TYPES) return
        val data = event.path("data")
        val status = REVIEW_STATUS_BY_TYPE[type] ?: data.path("reviewStatus").asString()
        jdbc
            .sql(
                """
                insert into content_reference (content_id, category_key, review_status, visibility, source_time, updated_at)
                values (:content, :category, :status, :visibility, :time, now())
                on conflict (content_id) do update set
                    category_key = coalesce(excluded.category_key, content_reference.category_key),
                    review_status = excluded.review_status,
                    visibility = coalesce(excluded.visibility, content_reference.visibility),
                    source_time = excluded.source_time,
                    updated_at = now()
                where content_reference.source_time <= excluded.source_time
                """.trimIndent(),
            ).param("content", UUID.fromString(data.path("contentId").asString()))
            .param("category", data.text("categoryKey"))
            .param("status", status)
            .param("visibility", data.text("visibility"))
            .param("time", Timestamp.from(Instant.parse(event.path("time").asString())))
            .update()
    }

    private fun applyBlock(
        type: String,
        event: JsonNode,
    ) {
        val active = BLOCK_TYPES[type] ?: return
        val data = event.path("data")
        val version = data.path("version").asLong()
        require(version > 0) { "Block event without version" }
        jdbc
            .sql(
                """
                insert into social_block_reference (block_id, blocker_id, blocked_id, active, version, updated_at)
                values (?, ?, ?, ?, ?, now())
                on conflict (block_id) do update set active = excluded.active, version = excluded.version, updated_at = now()
                where social_block_reference.version < excluded.version
                """.trimIndent(),
            ).params(
                UUID.fromString(data.path("blockId").asString()),
                UUID.fromString(data.path("blockerId").asString()),
                UUID.fromString(data.path("blockedId").asString()),
                active,
                version,
            ).update()
    }
}

private fun JsonNode.text(name: String): String? = get(name)?.takeUnless { it.isNull }?.asString()
