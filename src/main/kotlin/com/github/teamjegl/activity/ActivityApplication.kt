package com.github.teamjegl.activity

import com.github.teamjegl.activity.adapter.EnvelopeValidator
import com.github.teamjegl.activity.adapter.JdbcActivityStore
import com.github.teamjegl.activity.adapter.RecordRelay
import com.github.teamjegl.activity.adapter.ReferenceConsumers
import com.github.teamjegl.activity.application.ActivityService
import com.github.teamjegl.activity.application.ActivityStore
import com.github.teamjegl.activity.application.RelationshipPort
import com.github.teamjegl.activity.application.UnavailableRelationships
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.transaction.support.TransactionTemplate
import tools.jackson.databind.ObjectMapper
import java.time.Clock

@SpringBootApplication(proxyBeanMethods = false)
@EnableScheduling
class ActivityApplication {
    @Bean
    fun envelopeValidator(): EnvelopeValidator = EnvelopeValidator()

    @Bean
    fun store(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        json: ObjectMapper,
        envelopes: EnvelopeValidator,
    ): ActivityStore = JdbcActivityStore(jdbc, tx, json, envelopes)

    @Bean
    fun clock(): Clock = Clock.systemUTC()

    /** Fail-closed until the social-service internal batch relation API (social.relationship:read) is available. */
    @Bean
    fun relationships(): RelationshipPort = UnavailableRelationships

    @Bean
    fun activityService(
        store: ActivityStore,
        relationships: RelationshipPort,
        clock: Clock,
    ): ActivityService = ActivityService(store, relationships, clock)

    @Bean
    fun referenceConsumers(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        json: ObjectMapper,
    ): ReferenceConsumers = ReferenceConsumers(jdbc, tx, json)

    @Bean
    @ConditionalOnProperty(name = ["activity.outbox.enabled"], havingValue = "true", matchIfMissing = true)
    fun recordRelay(
        jdbc: JdbcClient,
        tx: TransactionTemplate,
        kafka: KafkaTemplate<String, String>,
    ): RecordRelay = RecordRelay(jdbc, tx, kafka)
}

@Suppress("SpreadOperator")
fun main(args: Array<String>) {
    runApplication<ActivityApplication>(*args)
}
