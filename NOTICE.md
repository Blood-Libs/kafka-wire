# NOTICE

`kafka_wire` (`Blood-Libs/kafka-wire`) is an independent, clean-room pure Blood
implementation of the Apache Kafka Binary Wire Protocol (Request/Response Headers
v0–v2, KIP-482 flexible versions with compact encodings and tagged fields, core
client/broker RPC messages, and KIP-98 RecordBatch v2 with CRC32C verification).

## Upstream References Studied

1. **`kafka-protocol-rs` (`tychedelia/kafka-protocol-rs`)**
   - **Repository:** <https://github.com/tychedelia/kafka-protocol-rs>
   - **Crate version:** `kafka-protocol` `0.19.0`
   - **Commit SHA studied:** `1313b160c6ff980d9de2aec77e255d468b3a2309`
   - **Original Authors:** Diggory Blake, Charlotte McElwain, belltoy, and contributors
   - **Original License:** Dual-licensed under `MIT OR Apache-2.0`
   - **Modules studied:**
     - `src/protocol/{mod.rs,types.rs}`
     - `src/error.rs`
     - `src/records.rs`
     - `src/messages.rs`
     - `src/messages/{request_header,response_header,api_versions_*,metadata_*,produce_*,fetch_*,list_offsets_*,offset_commit_*,offset_fetch_*,find_coordinator_*,heartbeat_*}.rs`

2. **Apache Kafka Binary Protocol Specification**
   - **Specification:** <https://kafka.apache.org/protocol> (including KIP-98 RecordBatch v2 and KIP-482 Flexible Versions)
   - **Original Copyright:** The Apache Software Foundation
   - **Original License:** Apache License, Version 2.0

This repository contains no code copied verbatim from `kafka-protocol-rs` or
Apache Kafka; all Blood source files are original implementations written to
conform byte-for-byte with the Apache Kafka wire protocol and are licensed under
the MIT License (see `LICENSE`).
