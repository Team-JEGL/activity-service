package com.github.teamjegl.activity.adapter

import com.github.teamjegl.activity.application.RECORD_TOPIC
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.header.internals.RecordHeader
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.transaction.support.TransactionTemplate
import java.util.concurrent.TimeUnit

private const val ACK_TIMEOUT_SECONDS = 10L

/** Transactional outbox relay for `activity.record.events`. Events of one record are published in outbox order. */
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
                        select sequence, record_id, payload::text as payload from record_outbox pending
                        where published_at is null and not exists (
                            select 1 from record_outbox earlier
                            where earlier.record_id = pending.record_id
                                and earlier.sequence < pending.sequence and earlier.published_at is null
                        )
                        order by sequence limit 1 for update skip locked
                        """.trimIndent(),
                    ).query { rs, _ -> Triple(rs.getLong("sequence"), rs.getString("record_id"), rs.getString("payload")) }
                    .optional()
            row
                .map { (sequence, key, payload) ->
                    val record = ProducerRecord(RECORD_TOPIC, key, payload)
                    record.headers().add(RecordHeader("content-type", "application/cloudevents+json; charset=UTF-8".toByteArray()))
                    kafka.send(record).get(ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    jdbc.sql("update record_outbox set published_at = now() where sequence = ?").param(sequence).update()
                    true
                }.orElse(false)
        } == true
}
