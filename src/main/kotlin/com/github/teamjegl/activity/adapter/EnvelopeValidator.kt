package com.github.teamjegl.activity.adapter

import com.networknt.schema.InputFormat
import com.networknt.schema.Schema
import com.networknt.schema.SchemaRegistry
import com.networknt.schema.SpecificationVersion

/** platform-common common-contracts 1.4.0 envelope schema, loaded from the published jar on the classpath. */
const val ENVELOPE_SCHEMA = "/schemas/cloudevent-envelope-1.4.0.schema.json"

/**
 * Validates outgoing CloudEvents against the shared envelope before they enter the outbox, so an event that
 * would break the platform-common 1.4.0 contract is rejected inside the producing transaction.
 */
class EnvelopeValidator {
    private val schema: Schema = load(ENVELOPE_SCHEMA)

    fun validate(json: String) {
        val errors = schema.validate(json, InputFormat.JSON) { it.executionConfig { config -> config.formatAssertionsEnabled(true) } }
        check(errors.isEmpty()) { "CloudEvent envelope 1.4.0 violation: $errors" }
    }

    companion object {
        private val registry = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12)

        fun load(path: String): Schema {
            val text =
                EnvelopeValidator::class.java.getResourceAsStream(path)?.use { String(it.readAllBytes()) }
                    ?: error("Schema $path is missing from the classpath")
            return registry.getSchema(text)
        }
    }
}
