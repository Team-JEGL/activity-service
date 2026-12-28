package com.github.teamjegl.activity.adapter

import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.internals.RecordHeader
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import java.util.concurrent.TimeUnit

private const val ACK_TIMEOUT_SECONDS = 10L

/**
 * Relay for the common `outbox_event` table. At-least-once: a row is marked published only after the broker ACK, so a
 * failed or timed-out send is retried later with the same CloudEvent id. Events of one
 * key are sent in `sequence` order, whatever their timestamps: a later event waits until the earlier ones are published.
 */
class RecordRelay(
    private val jdbc: JdbcClient,
    private val tx: TransactionTemplate,
    private val kafka: KafkaTemplate<String, String>,
) {
    @Scheduled(fixedDelayString = "\${activity.outbox.delay-ms:1000}")
    fun sendNext(): Boolean =
        tx.execute {
            val row =
                jdbc
                    .sql(
                        """
                        select id, topic, key, payload::text as payload from outbox_event pending
                        where published_at is null and not exists (
                            select 1 from outbox_event earlier
                            where earlier.topic = pending.topic and earlier.key = pending.key
                                and earlier.sequence < pending.sequence and earlier.published_at is null
                        )
                        order by created_at, id limit 1 for update skip locked
                        """.trimIndent(),
                    ).query { rs, _ ->
                        OutboxRow(rs.getObject("id", UUID::class.java), rs.getString("topic"), rs.getString("key"), rs.getString("payload"))
                    }.optional()
            row
                .map {
                    val record = ProducerRecord(it.topic, it.key, it.payload)
                    record.headers().add(RecordHeader("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray()))
                    kafka.send(record).get(ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    jdbc.sql("update outbox_event set published_at = now() where id = ?").param(it.id).update()
                    true
                }.orElse(false)
        } == true

    private data class OutboxRow(
        val id: UUID,
        val topic: String,
        val key: String,
        val payload: String,
    )
}
