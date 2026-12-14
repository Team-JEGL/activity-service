-- E2-01 first cut (D-V41-30~32).
-- Each data type has its own table and is never merged into another one:
--   * content viewing records ........ viewing_record (+ viewing_record_correction history)
--   * verified activity records ....... activity_verification
--   * actual connection time / estimated activity time: NOT stored here (Presence/Usage, PB-D-05/06 and ai-team #48 pending)
--   * challenge progress: owned by challenge-service, consumed from activity.record.events, NOT stored here
-- Tables suffixed _reference are local read models of data owned by other services (content-service, social-service).
-- activity-service is not their source of truth and never writes them except from the owner's events.

create table content_reference (
    content_id uuid primary key,
    category_key text,
    review_status text not null check (review_status in ('PENDING', 'APPROVED', 'REJECTED')),
    visibility text check (visibility in ('PUBLIC', 'PRIVATE')),
    source_time timestamptz not null,
    updated_at timestamptz not null
);

create table social_block_reference (
    block_id uuid primary key,
    blocker_id uuid not null,
    blocked_id uuid not null,
    active boolean not null,
    version bigint not null check (version > 0),
    updated_at timestamptz not null
);

create index social_block_reference_pair on social_block_reference (blocker_id, blocked_id) where active;

create table consumed_event (
    event_id uuid primary key,
    type text not null,
    consumed_at timestamptz not null
);

create table viewing_record (
    id uuid primary key,
    user_id uuid not null,
    content_id uuid not null,
    viewed_on date not null,
    visibility text not null check (visibility in ('PRIVATE', 'FOLLOWERS', 'PUBLIC')),
    platform text not null check (platform in ('WEB', 'PROJECT_B')),
    version integer not null check (version > 0),
    created_at timestamptz not null,
    updated_at timestamptz not null,
    constraint viewing_record_daily unique (user_id, content_id, viewed_on)
);

create index viewing_record_owner on viewing_record (user_id, viewed_on desc, id desc);

create table viewing_record_correction (
    id uuid primary key,
    record_id uuid not null references viewing_record(id),
    record_version integer not null check (record_version > 1),
    previous_viewed_on date not null,
    corrected_viewed_on date not null,
    corrected_by uuid not null,
    corrected_at timestamptz not null,
    unique (record_id, record_version)
);

create table activity_verification (
    id uuid primary key,
    record_id uuid not null references viewing_record(id),
    status text not null check (status in ('SELF_REPORTED', 'PENDING', 'VERIFIED', 'NOT_VERIFIED', 'REVIEW_REQUIRED', 'INVALIDATED')),
    level text not null check (level in ('SELF_REPORTED', 'EVIDENCE_ATTACHED', 'PEER_CONFIRMED', 'EXTERNAL_VERIFIED')),
    decided_by_type text not null check (decided_by_type in ('USER', 'SYSTEM')),
    decided_by_id uuid not null,
    created_at timestamptz not null
);

create index activity_verification_record on activity_verification (record_id, created_at desc, id desc);

create table record_outbox (
    sequence bigint generated always as identity primary key,
    event_id uuid not null unique,
    record_id uuid not null references viewing_record(id),
    payload jsonb not null,
    created_at timestamptz not null,
    published_at timestamptz
);

create index record_outbox_pending on record_outbox (sequence) where published_at is null;
