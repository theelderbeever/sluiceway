# sluiceway-contrib

Optional source and sink integrations for [Sluiceway](https://crates.io/crates/sluiceway)
pipelines. Each integration is behind its own feature, so applications compile only the external
dependencies they opt in to.

| Feature | Provides |
| --- | --- |
| `kafka` | `kafka::KafkaSource`, a Kafka-compatible consumer source (including Redpanda) |
| `kafka-sasl` | GSSAPI/Kerberos authentication; links the system Cyrus SASL library |
| `kafka-zstd` | zstd compression support in librdkafka |
| `metrics` | Kafka-specific metrics through the [`metrics`](https://crates.io/crates/metrics) facade |

```toml
sluiceway = "0.1.0"
sluiceway-contrib = { version = "0.1.0", features = ["kafka"] }
```

librdkafka, OpenSSL, and zlib are built from source and linked statically, so building requires
CMake and a C toolchain. `kafka-sasl` also needs the SASL development headers (for example
`libsasl2-dev` on Debian and Ubuntu).

## Kafka source

```rust,ignore
let mut config = ClientConfig::new();
config
    .set("bootstrap.servers", "localhost:9092")
    .set("group.id", "my-pipeline")
    .set("auto.offset.reset", "earliest");

let source = KafkaSource::from_config(config, &["events"])?
    .key_deserializer(decode_key)
    .payload_deserializer(decode_event)
    .build();

Pipeline::source(source)
    .transform(Identity)
    .sink(my_sink)
    .batched(BatchPolicy::try_new(100, Duration::from_secs(1))?)
    .run_until(shutdown)
    .await?;
```

The required payload deserializer and the optional key deserializer run directly against
librdkafka's borrowed byte slices, so large payloads are not copied before decoding. Without a key
deserializer, keys are discarded and the record key type is `()`. The source emits owned, typed
records with Kafka metadata and commits consumer-group offsets only after the pipeline's sinks
acknowledge the delivery.

A complete example lives in `examples/kafka_json.rs`:

```shell
cargo run -p sluiceway-contrib --features kafka --example kafka_json
```

It reads `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`) and `KAFKA_TOPIC` (default `events`).

### Delivery across rebalances

Delivery is at-least-once across consumer-group rebalances. Records already in flight from a revoked
partition are still delivered, but their offsets are never committed, so they cannot move the new
owner's committed offset backwards. Commits rejected because the group is rebalancing are deferred
and retried for partitions the consumer still owns instead of failing the pipeline.
`BrokerCommitter::strict()` restores fail-fast behavior.

Progress that the pipeline has acknowledged but not yet committed is not committed when its
partitions are revoked. With count- or timeout-based commit policies (`AfterRecords`,
`AfterRecordsOrTimeout`), the next owner may therefore reprocess up to one commit interval of
records. `CommitEach` keeps this window small.

### Consumer errors

Errors that librdkafka recovers from on its own, such as `PartitionEOF` (with
`enable.partition.eof=true`), broker transport failures, and leader or coordinator changes, are
skipped instead of stopping the pipeline. Authorization, unknown-topic, SSL, offset-reset, and fatal
errors still fail the source. `KafkaSourceBuilder::consume_error_classifier` overrides the
classification.

### Metrics

With the `metrics` feature:

| Metric | Kind | Labels |
| --- | --- | --- |
| `sluiceway_kafka_commit_skipped_total` | counter | `reason`: `revoked`, `reassigned`, `assignment_lost`, or `rebalance_error` |
| `sluiceway_kafka_consume_errors_skipped_total` | counter | `code`: the librdkafka error code |

## License

MIT
