# 0003. Kafka clients and event contracts for workloads

* **Status:** Accepted (platform plan Step K.0; approved by the owner on 2026-12-20). Applies to examples now.
  Platform Step 4.1 (event-contract ADR) adopts or rejects it for the agent event backbone.
* **Date:** 2026-12-20
* **Roadmap step:** K.0 (first user: `examples/11-kafka-markets`)

## Context
`11-kafka-markets` is the first workload that produces and consumes Kafka directly. Phase 4 will add many more, so
the conventions it picks will be copied. The platform fixes the cluster side
([AUTH.md §4.1, §4.7, §4.9](https://github.com/archistrate/archistrate-platform/blob/main/infrastructure/AUTH.md)):
* **Identity.** The principal is the token's `azp` (the Keycloak client id), and a `KafkaUser` of that name holds
  ACL-only authorization.
* **Listeners.**
  * `oauth` :9095 is external, through kgateway SNI;
  * `internal` :9096 is in-cluster, OAUTHBEARER or OAuth-over-PLAIN, admitting only listed namespaces;
  * both pin `iss=https://iam.<domain>/realms/platform` for OAUTHBEARER.
* **TLS.** Brokers use Strimzi cluster-CA certificates.

Facts that shape the client side (checked in K.0):
* **librdkafka** (the Rust `rdkafka` crate, ClickHouse) supports OIDC client credentials
  (`sasl.oauthbearer.method=oidc`) and trusts the token endpoint through `https.ca.location`.
* **Its defaults differ from the Java client:** `enable.idempotence=false`, and `partitioner=consistent_random`
  (CRC32) instead of murmur2. Rust and Java producers would put the same key on **different partitions**.
* **In-cluster tokens.** Tokens fetched from the in-cluster Keycloak Service carry an `http://…:8080` issuer, which
  OAUTHBEARER rejects. The `https://iam.<domain>` URL resolves in-cluster on kind through a CoreDNS rewrite, signed by
  a CA in the `kind-gateway-ca` ConfigMap.
* **Schemas.** Platform D16: JSON Schema in Git, checked by CI; a registry (Apicurio) later.

## Decision
1. **One identity per component.** Each component gets a confidential Keycloak client with service-account login.
   `clientId` = `KafkaUser` name = Kafka principal. Identities are never shared between components. ACLs are literal
   or prefixed on the unit's scope, never `*`.
2. **Listener and mechanism.**
   * In-cluster librdkafka clients: `internal`, SASL_SSL, OAUTHBEARER with `sasl.oauthbearer.method=oidc` against
     `https://iam.<domain>/realms/platform/protocol/openid-connect/token`. `ssl.ca.location` = the Strimzi cluster CA,
     copied in by ESO; `https.ca.location` = the gateway CA on kind (the system store elsewhere).
   * JVM clients (Spark): OAuth-over-PLAIN on `internal`, the platform's verified path.
   * Workstation tools: `oauth` through kgateway.
3. **Topic names.** `<scope>.<domain>.<entity>[.<qualifier>].v<major>`, lowercase, with dots between parts.
   * DLQ: `<topic>.dlq`. Scratch topics: `<scope>.scratch.*`.
   * `<scope>` is the example id (`ex11`) today, and the tenant or app id after Phase 1.
   * Topics are `KafkaTopic` CRs. Producers get no `Create` ACL, so nothing is auto-created.
4. **Groups and transactions.** Consumer groups are `<scope>.<component>`; transactional ids are
   `<scope>.<component>.<instance>`. Their ACLs are prefixed the same way.
5. **Keys and partitioning.** The key is the entity's stable id. librdkafka producers set `partitioner=murmur2_random`,
   so every client agrees with Java's default partitioner. A custom partitioner is a documented exception.
6. **Producer defaults.** `acks=all`, `enable.idempotence=true` (always explicit), `compression.type=zstd`,
   `allow.auto.create.topics=false` (librdkafka's producer default is `true`: a producer that once wrote to a topic
   refreshes its metadata, and if its identity holds `Create`, as the console does on scratch topics, the broker
   recreates the topic after a delete, with broker defaults instead of its configs; found in K.3a).
   `linger.ms` is sized so that a partition batch holds about 8 or more records at the expected per-partition rate.
   Low-rate producers therefore linger for hundreds of milliseconds, not the 5 ms default (measured: ~414 B on disk
   per record in one-record batches, ~86 B in batches of 8, with CloudEvents headers). Topics set
   `compression.type=zstd` and `min.insync.replicas=2` with RF 3.
7. **Payload.** A self-contained JSON value, validated against a JSON Schema 2020-12 file in the unit's `schemas/`.
   Each schema has valid and invalid fixtures, and CI validates them. Every event carries `producer_id`, a per-key
   `seq`, `event_time` and `ingest_time`. The Kafka record timestamp (CreateTime) is `ingest_time`.
8. **Headers.** CloudEvents Kafka protocol binding, binary content mode:
   * `ce_specversion`;
   * `ce_id` (a deterministic event id, also the dedup key);
   * `ce_source`;
   * `ce_type` (`dev.archistrate.<scope>.<domain>.<entity>.v<major>`);
   * `ce_time` (= `event_time`);
   * `ce_dataschema`;
   * `content-type`.

   The payload duplicates the fields analytics engines need, so they never parse headers.
9. **Evolution.** Within a major version, only optional fields are added, and consumers ignore unknown fields. A
   breaking change creates `….v<major+1>`, with a dual-write period and a documented cutover.
10. **Dead letters.** A record a consumer can't parse or validate goes, byte for byte, to `<topic>.dlq`, with
    `<scope>.dlq.{reason,error,source,consumer,time}` headers. Then the consumer commits past it and counts it. A
    poison record never blocks a partition.

## Consequences
* Rust, Spark and ClickHouse consumers agree on partitions and schemas without a schema registry. Moving to Apicurio
  later changes where schemas are served from, not their content.
* **Extra wiring per in-cluster client namespace:** a listener peer, a CA copy and, on kind, the gateway CA. These
  are platform grants (`11-kafka-markets` DESIGN.md §9, P2) until Phase 1 generates them.
* **Header duplication.** The CloudEvents headers duplicate a few payload fields and add ~280 raw bytes per record.
  Measured on disk with zstd, they cost ~130 B per record in one-record batches and ~8 B in batches of 64, so the
  batching rule (decision 6) also keeps them cheap. In return, Phase 4 gets a working binding to evaluate.
* **The partitioner rule** has to be checked: `verify.sh` asserts `murmur2(key) mod n` for a sample of keys.

## References
* `examples/11-kafka-markets/DESIGN.md` §2–§4; platform plan D16, Phase 4 (4.1), Phase K
* librdkafka `CONFIGURATION.md` (`sasl.oauthbearer.method`, `https.ca.location`, `partitioner`, `enable.idempotence`)
* CloudEvents Kafka protocol binding 1.0
