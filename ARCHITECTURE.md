# CommerceFlow architecture

## Business and functional requirements

Operations analysts need daily gross paid sales by order placement day and customer region.
Finance reviewers need to reconcile aggregate counts and cents with the most recent reported
order state. A cancellation changes the paid metric for its original placement day.

The load accepts newline-delimited versioned change events for customers, products and orders.
Persist accepted immutable event identity, quarantine malformed records and conflicting identity,
and refresh affected business keys. Analysts need fact-level lineage and a daily aggregation
whose sums and counts match the source grain. Divide concurrent loaders into serialized transactions
for the initial slice.

This project provides a batch CLI and an Airflow microbatch with scheduled or manual runs. The local target
is visibility after the warehouse commit and dbt build.
An interrupted batch can be replayed after rollback if its input is available. The default
Compose profile keeps one loopback-bound PostgreSQL service, and the generator contains no PII.

## System architecture

```mermaid
flowchart LR
    G[Seeded generator] --> F[JSONL batch file]
    F --> P[CommerceFlow Python CLI]
    P --> DB[(PostgreSQL 16)]
    DB --> V[Daily sales and reconciliation views]
    V --> U[Analyst and reviewer]
```

## Data flow

```mermaid
flowchart TD
    I[JSONL] --> C[Contract parsing and bounded COPY]
    C --> T[Transaction staging]
    T --> Q[Bronze quarantine]
    T --> B[Bronze accepted change events]
    B --> S[Silver latest orders]
    B --> H[Gold customer history and current product]
    S --> F[Gold order facts]
    H --> F
    F --> M[Gold daily paid sales]
```

```mermaid
erDiagram
    BRONZE_EVENT ||--o| SILVER_ORDER : latest_state
    BRONZE_EVENT ||--o| CUSTOMER_HISTORY : starts_version
    BRONZE_EVENT ||--o| PRODUCT_DIMENSION : latest_state
    SILVER_ORDER ||--|| ORDER_FACT : defines_grain
    CUSTOMER_HISTORY o|--o{ ORDER_FACT : matches_time
    PRODUCT_DIMENSION o|--o{ ORDER_FACT : matches_product
    ORDER_FACT }o--o| DAILY_SALE : contributes_when_paid
```

## Model and metric

| Relation | Grain and keys | Details |
| --- | --- | --- |
| Bronze events | One immutable source event ID | Raw JSON and normalized payload. Index kind/entity/time for state rebuild. |
| Bronze quarantine | One fingerprint and reason | Retain failed input, treating exact replay as the same failure. |
| Silver orders | One single-item order ID | Full-state event with separate change and placement times. Latest change time and ASCII event ID resolve ties. |
| Gold customer history | Customer ID and effective start | SCD2 half-open intervals `[valid_from, valid_to)`. Suppress repeated region values. Rebuild only affected customer history after late events. |
| Gold product | Product ID | Current category. Historical reports change when the current product category changes. |
| Gold order facts | One row per current order ID | Temporal region lookup at placement and current product category. Surface unresolved lookups and keep monetary values as integer cents. |
| Gold daily sales | UTC order date and region | Count and sum `quantity × unit_price_cents` for paid latest states. Local demo uses a single implicit currency. |

One order has one product line in this slice. Multiple lines require new order-line keys and
an explicit measure for unique orders. The source contract treats event IDs as immutable.
Conflicts inside an initial batch quarantine all versions of the ID. Across batches, an already
accepted event remains authoritative. An original placement timestamp is supplied on each full
order-state event. Correcting that date is an upstream business correction and can move the metric.

## Architecture decision records

| ADR | Decision | Alternatives considered and consequence |
| --- | --- | --- |
| CF-01 | Batch files and incremental ELT in one PostgreSQL instance | A pure Python ETL engine would avoid SQL dependencies but lose database constraints and flexible warehouse queries. Kafka/Debezium CDC can improve freshness once source WAL ordering, deletes and checkpoints are specified. |
| CF-02 | JSONL source, JSONB Bronze and typed relational tables | CSV is less convenient for versioned payloads. Parquet and Avro are useful lake interchange formats but add a conversion or serving layer at this size. |
| CF-03 | Retain event grain and serve daily aggregates as views | Storing only daily rows loses drill-down and late-correction traceability. Materialized views may help later if queries dominate cost and refresh freshness can be managed. |
| CF-04 | Atomic batch and serialized writers | Multiple writers may increase throughput. Per-key coordination adds lock-order and snapshot complexity. Retain simple lock semantics while a single loader meets the required volume. |
| CF-05 | SQL migrations and direct CLI for the first slice | dbt would improve lineage and model-level contracts. Airflow would add scheduling and retries. Add them after the first model and replay contracts are verified. |
| CF-06 | Add an opt-in transactional outbox and Debezium PostgreSQL connector | Keep business state and its event in the same source commit. A versioned event contract avoids coupling the warehouse to arbitrary source table changes. |
| CF-07 | Use Airflow for bounded capture, monitoring, validation and dbt build | A continuously running sink would lower latency and add another operational process. A scheduled DAG with explicit task boundaries supports retries and replay. |

## Capacity, security and recovery

At 100,000 events/day and 350 bytes/event, input is about 35 MB/day or 1.05 GB for 30 days,
before indexes, WAL, backups and compression. A larger deployment must measure actual
PostgreSQL amplification and replay cost. See the benchmark for the local single-node operation;
the estimated production volumes above are planning assumptions.

Local compute and storage run on the workstation with no paid service. A deployment could use
one managed PostgreSQL instance and object storage for input retention. Cost should be estimated
from selected instance hours, backup/storage GB-month, I/O and egress in the deployment region.
For an illustrative hosted demo on 2026-12-12, DigitalOcean lists single-node managed
PostgreSQL from USD 15/month and Standard Spaces storage at USD 5/month. The starting estimate
is USD 20/month using those two services. Worker compute, taxes, overages and a high-availability
topology are outside this estimate.
[PostgreSQL pricing](https://docs.digitalocean.com/products/databases/postgresql/details/pricing/) ·
[Spaces pricing](https://docs.digitalocean.com/products/spaces/details/pricing/)

The local trust boundary is the developer and loopback PostgreSQL connection. The CLI uses
parameterized queries, explicit input limits and an ignored credential file. The Compose database
owner is suitable for a single-user demo and scratch benchmarks. Production roles should separate
initialization, loader, read-only analyst and quarantine access. Use TLS, workload credentials,
encrypted backups, retention and audit records under deployment-specific controls.

| Failure | Observed or designed behavior |
| --- | --- |
| Duplicate file or concurrent replay | Immutable event IDs and an advisory transaction lock preserve counts. |
| One ID with changed payload | Quarantine conflicts and preserve accepted state. |
| Missing or incompatible fields | Quarantine with a stable reason and fingerprint. |
| Unknown dimension or late update | Fact remains visible as unresolved. A valid later dimension or history event resolves the lookup. |
| Crash before commit | PostgreSQL rolls back staged effects. Replay the original batch and reconcile. |
| Host loss | Local warehouse archive restore is tested. Recovery from host loss also requires coordinated source, Kafka and Airflow backups. |

## Live CDC and orchestration

```mermaid
flowchart LR
    P[Source publisher] --> S[(Source PostgreSQL state and outbox)]
    S -->|pgoutput WAL| C[Debezium Connect]
    C --> K[Single-partition Kafka outbox]
    K --> A[Airflow capture task]
    A --> W[(Warehouse state and offset)]
    W --> V[Warehouse validation task]
    V --> D[dbt build and reconciliation]
    D --> M[Analytics daily_sales]
```

The source publisher validates and inserts immutable events into `store.outbox` in the same
transaction that updates the source entity state. Debezium captures the table's initial snapshot
and later committed inserts with `pgoutput`. The event contract supports updates through new
event IDs and business cancellations as full order-state events.

The warehouse stores the topic identity, next offset and snapshot/WAL counters in
`bronze.cdc_checkpoint`. The record load and checkpoint update commit atomically. A failure
rolls them back together. The consumer stops if Kafka retention moved past the checkpoint or if
the topic was replaced. Keep the source slot, broker and warehouse volumes together and check
replication lag and retained WAL when operating the profile.

Airflow schedules the local DAG every five minutes by default. Execution is serialized and capture
retries are bounded. `bronze.cdc_health` retains per-run Kafka backlog, connector state, slot
state, WAL lag and local alerts. The archive drill verifies a warehouse PostgreSQL restore,
including dbt sales and the checkpoint, in a new database within the local cluster.

dbt builds `analytics.stg_orders`, `analytics.fct_orders` and `analytics.daily_sales`.
It tests order uniqueness, required attributes, accepted statuses and exact reconciliation
against the existing Gold report. The SQL warehouse continues to apply incremental entity
updates. The small analytics mart rebuilds on each successful DAG run.

The opt-in demo uses one Kafka broker, a separate source database, Docker-internal Kafka and
Connect endpoints and Airflow standalone with SQLite metadata. Local settings support distinct
source and warehouse passwords and a dedicated Debezium replication identity with SELECT on the
outbox. The Compose owner remains the warehouse bootstrap identity. Hosted production requires
a deployment-specific identity model, durable Airflow metadata, an alert destination and recovery
validation across the source, broker and warehouse. Throughput and recovery objectives require
measurements on the actual workload and target infrastructure.
