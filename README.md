# Streaming Intelligence Workbench

Independent product design and engineering exploration. Not affiliated with IBM or Confluent. The scenario uses synthetic retail inventory to reproduce and correct duplicate processing. Kafka persists the inputs and outputs. Apache Flink executes both SQL variants locally.

## Interactive investigation workspace

A React/TypeScript workbench using IBM Carbon and Carbon AI Chat, backed by a local Python evidence API. Inspect Kafka records, compare executed Flink SQL, examine discrepancies and validate historical results. The default assistant is rule-based; optional local Ollama inference is documented separately.

```bash
python3 -B continuous/api.py
# In a separate terminal:
npm --prefix frontend ci
npm --prefix frontend run dev
```

Open http://127.0.0.1:5173/. Archived synthetic evidence can be browsed without Docker. See [frontend setup](frontend/README.md), [continuous processing](continuous/README.md), [AI behavior](continuous/AI_INVESTIGATION.md) and [design specification](docs/design/PRODUCT_SPEC.md).

![Investigation workspace](evidence/frontend/investigation.png)

The continuous capture reports 65 faulty versus 95 corrected units across five synthetic input records. The bounded replay below reports 60 versus 90 across four records. These are sandbox observations, not customer outcomes or production guarantees.

## Verified bounded replay result

Run `inventory-dd3b3qlb` completed locally on November 30, 2026.

| Variant | Kafka balance | Applied events | Flink job state |
|---|---:|---:|---|
| Faulty | 60 | 4 | FINISHED |
| Deduplicated | 90 | 3 | FINISHED |

Both inputs contained all four fixture records at offsets 0–3. Each output contained one record at partition 0, offset 0. The second ORD-101 is at input offset 3 and accounts for the 30-unit difference. The [structured verification report](evidence/inventory-dd3b3qlb/verification.json) includes broker coordinates, Flink job IDs, terminal job status, hashes of the submitted SQL, and a duplicate finding derived from the recorded inputs. The [evidence directory](evidence/inventory-dd3b3qlb/) includes raw Kafka captures, broker end offsets, Flink REST responses, and the executed SQL.

Recheck the preserved capture with `python3 scripts/verify.py evidence/inventory-dd3b3qlb inventory-dd3b3qlb`.

## Reproduce

Requires Docker with Compose, a Bash shell, and Python 3 for evidence verification. Docker must be available to the calling shell. From this project directory:

```bash
docker compose -p confluent-trust up -d --build --wait
./scripts/replay.sh
docker compose -p confluent-trust down
```

Each invocation creates four new single-partition topics on the private Compose network: one input and one output per variant. It publishes the [same fixture](fixtures/inventory.jsonl) independently to both inputs and confirms the broker has exactly four input records and one output record per variant. It saves broker records with offsets, resolved SQL, Flink client logs and REST job status, and a structured verification report under `runs/<run-id>/`. Compose shutdown preserves the Kafka volume. No host ports are exposed.

## Processing logic

| Kafka record | Event ID | Delta | Faulty includes it | Corrected includes it |
|---|---|---:|---|---|
| 0 | INV-001 | +100 | Yes | Yes |
| 1 | ORD-101 | −30 | Yes | Yes |
| 2 | SHP-201 | +20 | Yes | Yes |
| 3 | ORD-101 | −30 | Yes | No |

- [Faulty SQL](sql/faulty.sql) sums every delta per SKU. Counting ORD-101 twice lowers available inventory to 60.
- [Corrected SQL](sql/deduplicated.sql) ranks each `(sku, event_id)` by ascending `fixture_sequence`, then sums only the first occurrence per identity. The balance is 90.
- [Shared Kafka tables](sql/replay-tables.sql) read from the earliest retained offset to the latest offset resolved at job startup. The script finishes producing before it submits the job. Each bounded batch job emits a final JSON aggregate into its own Kafka topic using the same schema.

## Architecture decisions and limits

- **Identity and state.** The corrected query ranks records across the finite replay. It rebuilds state from input on every run. It has no persistent seen-ID window or checkpoint recovery contract. Equal sequence values with conflicting payloads have no defined winner. Changed orders, reversals, or corrections need their own event identity or explicit versioning and reconciliation.
- **Ordering.** The fixture sequence selects the deterministic winner. The single Kafka partition makes broker offsets easy to inspect. Kafka orders records within a partition. A multi-partition pipeline would need a stable business identity and ordering rule.
- **Retention.** Topics are configured for 24-hour retention, applied by Kafka at segment granularity. Retention governs source data availability and is independent of deduplication state. Archive inputs or preserve an offset-bounded snapshot for reproducibility beyond Kafka retention. The checked-in fixture can independently recreate this exact example.
- **Late arrival.** Data present before the bound is resolved participates even if it arrives out of sequence. Data after the bound requires another replay. A continuous deployment would need event-time and watermark rules, a deduplication horizon or durable identity store, and reconciliation for records arriving beyond that horizon.
- **Output delivery.** The sink is at-least-once. The verifier checks that the observed run actually wrote one record to each output topic. This does not establish exactly-once behavior during failures.
- **Scope.** The next inventory behavior to validate is a continuous query with a changelog-aware sink and a defined late-event policy. This bounded replay is distinct from the continuous investigation workspace described above. Cloud Flink and production remediation remain outside scope.

## Confluent tooling

The Confluent Agent Skills repository provides guidance on Kafka client behavior and identifies dialect differences between Confluent Cloud Flink and Apache Flink. This example uses Apache Kafka CLI and Apache Flink SQL Client for production and processing. The optional [Confluent MCP config](mcp/local-kafka.yaml) offers read-only Kafka inspection for a client on the same Compose network. Neither the replay nor its verifier needs an MCP client or cloud credentials.

A container-local HTTP smoke test with Confluent MCP 1.6.1 listed all four replay topics and confirmed the Kafka write tools were absent. The [MCP response](evidence/inventory-dd3b3qlb/confluent-mcp.json) records the tool inventory and broker topic listing.

For a stdio client, the documented launch pattern is:

```bash
docker run --rm -i --network confluent-trust_default \
  --mount "type=bind,source=$PWD/mcp/local-kafka.yaml,target=/config.yaml,readonly" \
  node:22.23.4 npx --yes @confluentinc/mcp-confluent@1.6.1 --config /config.yaml \
  --allow-tools list-topics,consume-messages
```

- [Confluent Agent Skills](https://github.com/confluentinc/agent-skills)
- [Confluent Cloud Flink SQL skill and dialect boundary](https://github.com/confluentinc/agent-skills/tree/main/skills/confluent-cloud-flink-sql)
- [Confluent open-source MCP configuration](https://github.com/confluentinc/mcp-confluent/blob/main/CONFIGURATION.md)
- [Apache Flink Kafka SQL connector and bounded offsets](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/table/kafka/)

## Public read-only demo

Run `npm --prefix frontend run build:public` to build the static demonstration. It reads two archived synthetic evidence JSON files, runs a deterministic assistant in the browser, and has no live event feed, execution API, or model provider. Deploy only the frontend directory using its Vercel configuration. Local Docker and Python workflows remain separate. The public demo is not a live Kafka/Flink deployment.

## License

Original project source: MIT. Third-party dependencies retain their licenses; see [dependency inventory](THIRD_PARTY_NOTICES.md). Brand names and marks are not included in the MIT grant.
