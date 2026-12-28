package com.github.teamjegl.activity

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.io.File

/**
 * Guards the E2-01 data separation rule: viewing records, verified activity records, connection time, estimated
 * activity time and challenge progress are distinct data types. This service owns only the first two; data owned by
 * other services appears only as *_reference read models.
 */
class DataSeparationTest {
    private val migrations =
        File("src/main/resources/db/migration")
            .listFiles()
            .orEmpty()
            .sortedBy { it.name }
            .joinToString("\n") { it.readText() }

    private val tables =
        Regex("""create table (\w+)""", RegexOption.IGNORE_CASE)
            .findAll(migrations)
            .map { it.groupValues[1] }
            .toSet()

    @Test
    fun `viewing records and verified activity records live in separate tables`() {
        assertThat(tables).contains("viewing_record", "activity_verification", "viewing_record_correction")
        val viewing = tableBody("viewing_record")
        assertThat(viewing).doesNotContain("status", "level")
        assertThat(tableBody("activity_verification")).contains("record_id uuid not null references viewing_record(id)")
    }

    @Test
    fun `no presence, usage time or challenge progress is stored by the record module`() {
        val forbidden = listOf("presence", "usage", "session", "heartbeat", "duration", "seconds", "progress", "challenge", "reward")
        tables.forEach { table -> forbidden.forEach { assertThat(table).doesNotContain(it) } }
        listOf("viewing_record", "activity_verification", "viewing_record_correction").forEach { table ->
            forbidden.forEach { assertThat(tableBody(table)).doesNotContain(it) }
        }
    }

    @Test
    fun `follow and block relations are not copied`() {
        assertThat(tables).noneMatch { it.contains("follow") || it.contains("block") || it.contains("social") }
    }

    @Test
    fun `data owned by other services is only kept as a reference read model`() {
        val owned = setOf("viewing_record", "viewing_record_correction", "activity_verification", "outbox_event", "consumed_event")
        assertThat(tables - owned).allMatch { it.endsWith("_reference") }
    }

    private fun tableBody(table: String): String =
        Regex("""create table $table \((.*?)\n\);""", setOf(RegexOption.DOT_MATCHES_ALL))
            .find(migrations)
            ?.groupValues
            ?.get(1)
            ?: error("Table $table missing")
}
