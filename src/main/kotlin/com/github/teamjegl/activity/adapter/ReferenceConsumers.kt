package com.github.teamjegl.activity.adapter

import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.JsonNode
import tools.jackson.databind.ObjectMapper
import java.util.UUID

const val CONTENT_TOPIC = "content.catalog.events"

/**
 * Content state events that carry the contentId-scoped `data.version` (E1-D09). `item-updated.v1` already carries a
 * version comparable with the v2 events. registered/approved/rejected v1 have no version and are never applied to state:
 * they are only de-duplicated (E1 consumer rule: no version is inferred from timestamps or offsets).
 * A null fixed status means the review status comes from the payload (registered.v2, updated.v1).
 */
private val VERSIONED_CONTENT_TYPES =
    mapOf(
        "content.catalog.item-registered.v2" to null,
        "content.catalog.item-approved.v2" to "APPROVED",
        "content.catalog.item-rejected.v2" to "REJECTED",
        "content.catalog.item-updated.v1" to null,
    )

/**
 * Maintains the local read model of content-service catalog data. activity-service never becomes its source of truth:
 * rows change only from the owner's events. Each CloudEvent id is applied once (consumed_event inbox) and only a greater
 * contentId version than the last applied one changes state; state, version and inbox are written in one transaction.
 */
class ReferenceConsumers(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val json: ObjectMapper,
) {
    @KafkaListener(id = "activity-content-reference", topics = [CONTENT_TOPIC])
    fun content(value: String) {
        val event = json.readTree(value)
        val id = UUID.fromString(event.path("id").asString())
        val type = event.path("type").asString()
        require(event.path("source").asString() == "/content-service") { "Unexpected source for $type" }
        tx.executeWithoutResult {
            val fresh =
                jdbc
                    .sql("insert into consumed_event (event_id, type, consumed_at) values (?, ?, now()) on conflict do nothing")
                    .params(id, type)
                    .update()
            if (fresh == 1 && type in VERSIONED_CONTENT_TYPES) applyContent(type, event.path("data"))
        }
    }

    private fun applyContent(
        type: String,
        data: JsonNode,
    ) {
        val version = data.path("version").asLong()
        require(version > 0) { "$type without data.version" }
        val status = VERSIONED_CONTENT_TYPES[type] ?: data.text("reviewStatus")
        requireNotNull(status) { "$type without reviewStatus" }
        jdbc
            .sql(
                """
                insert into content_reference (content_id, category_key, review_status, visibility, version, updated_at)
                values (:content, :category, :status, :visibility, :version, now())
                on conflict (content_id) do update set
                    category_key = coalesce(excluded.category_key, content_reference.category_key),
                    review_status = excluded.review_status,
                    visibility = coalesce(excluded.visibility, content_reference.visibility),
                    version = excluded.version,
                    updated_at = now()
                where content_reference.version < excluded.version
                """.trimIndent(),
            ).param("content", UUID.fromString(data.path("contentId").asString()))
            .param("category", data.text("categoryKey"))
            .param("status", status)
            .param("visibility", data.text("visibility"))
            .param("version", version)
            .update()
    }
}

private fun JsonNode.text(name: String): String? = get(name)?.takeUnless { it.isNull }?.asString()
