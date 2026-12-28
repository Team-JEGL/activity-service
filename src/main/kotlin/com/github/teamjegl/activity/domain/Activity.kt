package com.github.teamjegl.activity.domain

import java.time.Instant
import java.time.LocalDate
import java.util.UUID

private const val MAX_TIMESTAMP = 0xFFFF_FFFF_FFFFL
private const val VERSION_BITS = 0x7000L
private const val RANDOM_MASK = 0x0FFFL
private val uuidPattern = Regex("[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")

fun isUuid7(value: String): Boolean = uuidPattern.matches(value)

fun uuid7(now: Instant): UUID {
    val timestamp = now.toEpochMilli()
    require(timestamp in 0..MAX_TIMESTAMP)
    val random = UUID.randomUUID()
    return UUID((timestamp shl 16) or VERSION_BITS or (random.mostSignificantBits and RANDOM_MASK), random.leastSignificantBits)
}

/** D-V41-32: default PRIVATE, the user may choose FOLLOWERS or PUBLIC. */
enum class Visibility { PRIVATE, FOLLOWERS, PUBLIC }

/** Client platform the record was ingested from. Provenance only; never used for authorization or deduplication. */
enum class Platform { WEB, PROJECT_B }

/** D-V41-31 status axis. The first cut only creates SELF_REPORTED; the other values stay in the contract. */
enum class VerificationStatus { SELF_REPORTED, PENDING, VERIFIED, NOT_VERIFIED, REVIEW_REQUIRED, INVALIDATED }

/** D-V41-31 level axis. Minimum level is decided by each consuming domain, not here. */
enum class VerificationLevel { SELF_REPORTED, EVIDENCE_ATTACHED, PEER_CONFIRMED, EXTERNAL_VERIFIED }

enum class PrincipalType { USER, SYSTEM }

data class PrincipalRef(
    val type: PrincipalType,
    val id: UUID,
)

/**
 * One ingestion structure for every client. Web and Project-B send the same command; only [platform] differs.
 * The user is always the authenticated subject and is never taken from the request body.
 */
data class RecordViewing(
    val userId: UUID,
    val contentId: UUID,
    val viewedOn: LocalDate,
    val visibility: Visibility,
    val platform: Platform,
)

data class CorrectViewing(
    val userId: UUID,
    val recordId: UUID,
    val viewedOn: LocalDate,
    val expectedVersion: Int,
)

/** A content viewing record. Distinct from verification decisions, connection time and challenge progress. */
data class ViewingRecord(
    val recordId: UUID,
    val userId: UUID,
    val contentId: UUID,
    val viewedOn: LocalDate,
    val visibility: Visibility,
    val platform: Platform,
    val version: Int,
    val createdAt: Instant,
    val updatedAt: Instant,
)

/** A verification decision about a viewing record (verified activity record). */
data class Verification(
    val verificationId: UUID,
    val recordId: UUID,
    val status: VerificationStatus,
    val level: VerificationLevel,
    val decidedBy: PrincipalRef,
    val createdAt: Instant,
)

data class Correction(
    val correctionId: UUID,
    val recordId: UUID,
    val recordVersion: Int,
    val previousViewedOn: LocalDate,
    val correctedViewedOn: LocalDate,
    val correctedBy: UUID,
    val correctedAt: Instant,
)

/** Owner view of a record: the viewing record plus its current verification, round number and correction history. */
data class RecordView(
    val record: ViewingRecord,
    val verification: Verification,
    val round: Int,
    val corrections: List<Correction>,
)

enum class ReviewStatus { PENDING, APPROVED, REJECTED }

/** Local read model of content-service catalog data. content-service stays the source of truth. */
data class ContentReference(
    val contentId: UUID,
    val reviewStatus: ReviewStatus,
    val visibility: String?,
) {
    val approved: Boolean get() = reviewStatus == ReviewStatus.APPROVED
}

/**
 * Relation between a record owner and a viewer, read from social-service (the owner of follow and block data).
 * activity-service keeps no copy of it. [blocked] is true for a block in either direction; social-service does not tell which.
 */
data class Relation(
    val blocked: Boolean,
    val viewerFollowsOwner: Boolean,
)
