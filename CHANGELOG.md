# Changelog

All notable changes to `kafka_wire` will be documented in this file.

## [0.1.0] - 2026-12-31

### Added
- **Error taxonomy & protocol error codes (`error.blood`):**
  - Zero-allocation `@derive(Copy, Eq, Show)` `KafkaError` covering truncation, varint overflow,
    invalid UTF-8, compact null/length errors, strictly ascending tagged-field order violations,
    unsupported versions, CRC32C mismatches, and anti-DoS safety limits.
  - Complete `KafkaErrorCode` enum covering standard Apache Kafka broker error codes (`-1`,
    `0..=136`, plus `Unknown { code }`), bidirectional `i16` conversion, and `is_retriable()`.
- **Binary wire primitives & framing (`wire.blood`):**
  - Big-endian fixed-width codecs (`i8`, `i16`, `i32`, `i64`, `u32`, `f64`, `bool`), 16-byte
    `Uuid`, ZigZag `VarInt` (32-bit) and `VarLong` (64-bit), and KIP-482 `UnsignedVarInt`.
  - Classic (`INT16`/`INT32`) and Flexible/Compact (`UNSIGNED_VARINT(len + 1)`, `0 = null`,
    `1 = empty`) strings, bytes, and arrays in both zero-copy view and owned forms.
  - KIP-482 `TaggedField` encoding/decoding with ascending tag-order validation and zero-alloc
    `skip_tagged_fields`.
  - `@derive(Copy)` `Reader` with 1-byte/2-byte varint fast paths and `Limits` anti-DoS bounds,
    plus single-pass reusable `Writer` with in-place TCP framing (`begin_frame`/`finish_frame`,
    `read_frame`, `encode_frame`).
- **Headers & API registry (`headers.blood`):**
  - `ApiKey` enum (`0..=94`) with `flexible_version()`, `request_header_version()`, and
    `response_header_version()` (including KIP-511 `ApiVersionsResponse` header v0 rule).
  - Zero-alloc `RequestHeaderView`/`ResponseHeaderView` and owned `RequestHeader` (v0–v2,
    preserving classic `INT16` nullable `client_id` in v2) & `ResponseHeader` (v0–v1).
- **KIP-98 RecordBatch v2 (`records.blood`):**
  - 61-byte `RecordBatchHeader`, `Compression` (`None`/`Gzip`/`Snappy`/`Lz4`/`Zstd`),
    `TimestampType`, and `BatchFlags`.
  - Zero-alloc `RecordBatchReader` with Castagnoli CRC32C verification via `std.hash.crc32c`,
    `RecordView` (`offset`/`timestamp`/`sequence` resolution), and `@derive(Copy)`
    `RecordHeaderIter`.
  - Owned `RecordBatch`/`Record`/`RecordHeader` model and single-pass `RecordBatchEncoder`
    computing `batch_length`, `last_offset_delta`, `max_timestamp`, `records_count`, and `crc32c`
    automatically.
- **9 Core Kafka RPC Messages (`messages_broker.blood`, `messages_data.blood`, `messages_groups.blood`):**
  - `ApiVersions` (v0–v3), `Metadata` (v0–v12), `Produce` (v3–v9), `Fetch` (v4–v12),
    `ListOffsets` (v1–v7), `OffsetCommit` (v2–v8), `OffsetFetch` (v1–v8),
    `FindCoordinator` (v0–v4), and `Heartbeat` (v0–v4) with full classic and flexible encoding.
- **Verification suite (28 tests):**
  - `wire_tests.blood`, `records_tests.blood`, `messages_tests.blood`, and `property_tests.blood`
    covering official `kafka-protocol-rs` RecordBatch vectors, `@budget(max_heap_allocs: 0)` proofs
    for headers and RecordBatch iteration, all 9 RPC APIs in classic & flexible versions,
    `std.Tape` property round-trips, and truncation/arbitrary-bytes fuzzing.
