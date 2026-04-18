# stratum-tpch

**TPC-H Iceberg Data Platform with Column-Level Lineage Knowledge Graph**

A self-contained data platform running entirely in Docker Compose. No cloud account required — MinIO provides S3-compatible object storage locally.

---

## What It Does

- Generates TPC-H benchmark data as Parquet files and ingests through a **medallion pipeline** (bronze → silver → gold) using **Apache Spark SQL** writing to **Apache Iceberg** tables registered in **Nessie** (versioned, git-like catalog)
- Derives an **analytics layer** owned by a second data product (`analytics-data-product`) that consumes gold tables — demonstrating **cross-data-product lineage**
- Captures **OpenLineage** events with explicit **column-level lineage** (`ColumnLineageDatasetFacet`) from every Spark job
- Persists table and column lineage as a **property knowledge graph** in **Neo4j** (not a flat event log)
- Mirrors all lineage events to **Marquez** for a native visual lineage UI with namespace switching
- Answers natural language lineage questions via a **Text2Cypher** API backed by **Groq** (free tier, no credit card)
- Provides an interactive **Streamlit UI** for graph exploration and NL queries
- Exposes a **data product API contract** (`/lineage/*`) for marketplace discovery

---

## Platform Flow

```
  ┌──────────────────────────────────────────────────────────────────────────────┐
  │                         stratum-tpch  ·  Docker Compose                     │
  │                                                                              │
  │  ╔══════════════════════════════════════════════════════════════════════╗   │
  │  ║  DATA PIPELINE  ·  tpch-data-product                                ║   │
  │  ║                                                                      ║   │
  │  ║  [tpch_ingest]                                                       ║   │
  │  ║   generate_tpch (Python) ──► MinIO s3://stratum/raw/tpch/           ║   │
  │  ║   bronze_ingest × 8 (Spark) ─────────────────────────────────────► ║   │
  │  ║                                                                      ║   │
  │  ║  [tpch_silver]                                                       ║   │
  │  ║   silver_orders   · silver_lineitem  · silver_customer (Spark) ───► ║   │
  │  ║   Key derivation: revenue = ROUND(l_extendedprice*(1-l_discount),2) ║   │
  │  ║                                                                      ║   │
  │  ║  [tpch_gold]                                                         ║   │
  │  ║   dim_customer · dim_part · dim_supplier · dim_date (parallel) ────► ║   │
  │  ║   fact_orders · fact_lineitem (after dims) ────────────────────────► ║   │
  │  ║                                                                      ║   │
  │  ╠══════════════════════════════════════════════════════════════════════╣   │
  │  ║  DATA PIPELINE  ·  analytics-data-product           ← separate NS   ║   │
  │  ║                                                                      ║   │
  │  ║  [tpch_analytics]                                                    ║   │
  │  ║   revenue_by_segment · supplier_performance · order_trends (Spark)  ║   │
  │  ║   Consumes: gold.fact_lineitem, gold.fact_orders  (cross-product)   ║   │
  │  ╚══════════════╤════════════════════════════════════════════════════╤═╝   │
  │                 │ Iceberg tables                  OpenLineage events  │     │
  │                 ▼                                 (ColumnLineageFacet)│     │
  │  ┌──────────────────────────┐                          │              │     │
  │  │  Nessie  (:19120)        │◄─── Spark catalog        │              │     │
  │  │  Iceberg REST catalog    │     registration         │              │     │
  │  │  bronze/silver/gold/     │                          │              │     │
  │  │  analytics namespaces    │                          │              │     │
  │  └──────────────────────────┘          ┌──────────────▼──────────────┤     │
  │                                        │  Composite OL Transport     │     │
  │                                        └────────┬──────────┬─────────┘     │
  │                                                 │          │               │
  │                                    ┌────────────▼──┐  ┌───▼─────────────┐ │
  │                                    │  ol-consumer  │  │  Marquez API    │ │
  │                                    │  FastAPI:8000 │  │  :5000          │ │
  │                                    │  Cypher MERGE │  │  Marquez Web    │ │
  │                                    └──────┬────────┘  │  :3000          │ │
  │                                           │           └─────────────────┘ │
  │                                           ▼                               │
  │                              ┌─────────────────────────┐                 │
  │                              │  Neo4j  (:7474 / :7687)  │                 │
  │                              │  Column lineage graph    │                 │
  │                              │  DERIVED_FROM edges      │                 │
  │                              └──────────┬──────────────┘                 │
  │                                         │ Cypher + Text2Cypher           │
  │                              ┌──────────▼──────────────┐                 │
  │                              │  NLP API  FastAPI:8001   │                 │
  │                              │  Groq LLM (llama-3.1)   │                 │
  │                              └──────────┬──────────────┘                 │
  │                                         │                                │
  │                              ┌──────────▼──────────────┐                 │
  │                              │  Streamlit UI  :8501    │                 │
  │                              │  Ask · Graph · Runs ·   │                 │
  │                              │  Datasets               │                 │
  │                              └─────────────────────────┘                 │
  └──────────────────────────────────────────────────────────────────────────┘
```

---

## What Each Actor Sees

### Data Engineer — Airflow UI `localhost:8080`

Triggers DAGs in order, monitors task execution, inspects Spark logs on failure.

```
┌─────────────────────────────────────────────────────────────────────────┐
│  Airflow  ·  DAGs                                           admin ▾     │
├─────────────────────────────────────────────────────────────────────────┤
│  DAG              Last Run     Duration   Status                        │
│  ─────────────────────────────────────────────────────                  │
│  tpch_ingest      1 min ago    1m 47s     ████████████ success          │
│    generate_tpch  ──────────►  bronze_ingest_orders                    │
│                               bronze_ingest_lineitem  (× 8 parallel)   │
│                                                                         │
│  tpch_silver      5 min ago    2m 11s     ████████████ success          │
│    silver_orders ─┐                                                     │
│    silver_lineitem─┼── parallel                                         │
│    silver_customer─┘                                                    │
│                                                                         │
│  tpch_gold        3 min ago    3m 52s     ████████████ success          │
│    dims group (parallel) ──► facts group (sequential)                  │
│                                                                         │
│  tpch_analytics   just now     1m 05s     ████████████ success          │
│    revenue_by_segment · supplier_performance · order_trends            │
└─────────────────────────────────────────────────────────────────────────┘
```

---

### Data Analyst / Governance — Marquez UI `localhost:3000`

Browses namespaces, explores dataset lineage graphs visually, inspects column-level derivations.

```
┌─────────────────────────────────────────────────────────────────────────┐
│  Marquez  ·  Namespace:  [ tpch-data-product          ▾ ]              │
├─────────────────────────────────────────────────────────────────────────┤
│  Datasets                  Lineage Graph                                │
│  ─────────────────────                                                  │
│  ● bronze.orders            bronze.lineitem ──────────────────────┐    │
│  ● bronze.lineitem          bronze.orders   ──┐                   │    │
│  ● silver.lineitem                            ├──► silver.lineitem │    │
│  ● gold.fact_lineitem       bronze.customer ──┘        │           │    │
│  ● analytics.revenue_by_seg                            ▼           │    │
│                                              gold.fact_lineitem ◄──┘    │
│  [ Switch to analytics-data-product ▾ ]             │                  │
│  ● analytics.revenue_by_segment                     ▼                  │
│  ● analytics.supplier_perf       analytics.revenue_by_segment          │
│  ● analytics.order_trends                                               │
│                                                                         │
│  Column Lineage: analytics.revenue_by_segment.total_revenue            │
│  ─────────────────────────────────────────────────────────             │
│  total_revenue  ◄─  fact_lineitem.revenue                              │
│                       ◄─  silver.lineitem.revenue                      │
│                              ◄─  bronze.lineitem.l_extendedprice       │
│                              ◄─  bronze.lineitem.l_discount            │
└─────────────────────────────────────────────────────────────────────────┘
```

---

### Business User — Streamlit Explorer `localhost:8501`

Asks natural language questions, explores lineage interactively without writing code.

```
┌─────────────────────────────────────────────────────────────────────────┐
│  Stratum · Lineage Explorer                                             │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  Ask Lineage  │  Graph Explorer  │  Pipeline Runs  │  Datasets   │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                         │
│  Ask a lineage question:                                                │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  Where does total_revenue in analytics come from?          [Ask] │  │
│  └──────────────────────────────────────────────────────────────────┘  │
│                                                                         │
│  ┌──────────────────────────────────────────────────────────────────┐  │
│  │  total_revenue traces back 5 hops across 2 data products:       │  │
│  │                                                                  │  │
│  │  analytics-data-product                                         │  │
│  │    analytics.revenue_by_segment.total_revenue                   │  │
│  │      ↑ derived from                                             │  │
│  │  tpch-data-product                                              │  │
│  │    gold.fact_lineitem.revenue                                   │  │
│  │      ↑ derived from  silver.lineitem.revenue                   │  │
│  │         ↑ derived from  bronze.lineitem.l_extendedprice        │  │
│  │         ↑ derived from  bronze.lineitem.l_discount             │  │
│  └──────────────────────────────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────────┘
```

---

### Platform Engineer — Neo4j Browser `localhost:7474`

Runs Cypher queries directly on the knowledge graph, builds custom lineage tools, debugs impact analysis.

```
┌─────────────────────────────────────────────────────────────────────────┐
│  Neo4j Browser  ·  bolt://localhost:7687                                │
│  ─────────────────────────────────────────────────────────────────────  │
│  > MATCH path = (c:Column)-[:DERIVED_FROM*1..5]->(root:Column)         │
│    WHERE c.id CONTAINS 'total_revenue' RETURN path                     │
│                                                                         │
│  ┌─────────────────────────────────────────────────────────────────┐   │
│  │  ●─────────────────►●────────────►●────────►●       ●          │   │
│  │  total_revenue   fact.revenue  slv.revenue  l_extprice          │   │
│  │                                              └──────►●          │   │
│  │                                                    l_discount   │   │
│  └─────────────────────────────────────────────────────────────────┘   │
│                                                                         │
│  Nodes: 5  Relationships: 5  Type: Column  Label: DERIVED_FROM         │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## Services

| Service | Port | URL | Purpose |
|---|---|---|---|
| `airflow-webserver` | 8080 | http://localhost:8080 | DAG trigger and monitor UI |
| `minio` | 9000 / 9001 | http://localhost:9001 | S3-compatible object store (Parquet + Iceberg data files) |
| `nessie` | 19120 | http://localhost:19120 | Iceberg REST catalog (versioned, git-like) |
| `neo4j` | 7474 / 7687 | http://localhost:7474 | Column lineage knowledge graph + Browser UI |
| `ol-consumer` | 8000 | http://localhost:8000/docs | OpenLineage event sink → Neo4j |
| `marquez` | 5000 / 5001 | http://localhost:5000 | Marquez lineage API (OpenLineage-native) |
| `marquez-web` | 3000 | http://localhost:3000 | Marquez visual lineage UI with namespace browser |
| `nlp-api` | 8001 | http://localhost:8001/docs | Text2Cypher NLP lineage query API (Groq) |
| `streamlit` | 8501 | http://localhost:8501 | Lineage Explorer UI |
| `postgres` | 5432 | — | Airflow metadata + Nessie + Marquez catalog store |

---

## Quick Start

### Prerequisites

- **Docker Desktop ≥ 4.x** with at least **12 GB RAM** allocated
- **Groq API key** — free tier at https://console.groq.com (no credit card, 14 400 req/day)

---

### Step 1 — Clone and configure

```bash
git clone <repo-url> stratum-tpch
cd stratum-tpch
cp .env.example .env
```

Open `.env` and set your Groq key — everything else works with defaults:

```env
GROQ_API_KEY=<your-groq-api-key>   # required — get free key at console.groq.com
TPCH_SCALE_FACTOR=0.1              # 0.01 ≈ 10 MB  |  0.1 ≈ 100 MB  |  1 ≈ 1 GB
```

---

### Step 2 — Start the full stack

```bash
docker compose up -d
```

First startup builds Docker images and runs database migrations. Allow **3–5 minutes**.

```bash
docker compose ps                              # all services should be healthy
docker compose logs -f airflow-scheduler       # wait for "Scheduler started"
docker compose logs neo4j-init                 # should end with "Neo4j initialised."
```

---

### Step 3 — Run the TPC-H pipeline

Open **http://localhost:8080** (admin / admin) and trigger the four DAGs in order:

#### 3a. Bronze — Generate raw data and ingest to Iceberg

Trigger **`tpch_ingest`**:

1. **`generate_tpch`** (Python task) — generates all 8 TPC-H tables and uploads Parquet files to `s3://stratum/raw/tpch/<table>/part-0.parquet`
2. **`bronze_ingest_*`** × 8 (parallel Spark jobs) — read Parquet from MinIO, enforce schema via DDL, write to `nessie.bronze.*` Iceberg tables

> Spark JARs (`iceberg-spark-runtime`, `iceberg-aws-bundle`) are pre-downloaded into the Docker image at build time. No Maven/Ivy download happens at task runtime.

#### 3b. Silver — Cleanse and derive columns

Trigger **`tpch_silver`**:

- `silver_orders` — adds `order_year`, `order_month` (extracted from `o_orderdate`)
- `silver_lineitem` — adds `revenue = ROUND(l_extendedprice * (1 - l_discount), 2)` — **the key derived column whose lineage flows all the way to analytics**
- `silver_customer` — drops PII columns (`c_address`, `c_comment`), enforces NOT NULL

#### 3c. Gold — Build dimensional model

Trigger **`tpch_gold`**:

- **Dims** group (parallel): `dim_customer`, `dim_part`, `dim_supplier`, `dim_date`
- **Facts** group (after dims): `fact_orders`, `fact_lineitem`

Surrogate keys are assigned via `monotonically_increasing_id()`. The gold layer is fully rebuilt on each run (INSERT OVERWRITE).

#### 3d. Analytics — Cross-product aggregates

Trigger **`tpch_analytics`** (OpenLineage namespace: `analytics-data-product`):

- `revenue_by_segment` — joins `fact_lineitem` + `dim_customer`, groups by `c_mktsegment`
- `supplier_performance` — joins `fact_lineitem` + `dim_supplier`
- `order_trends` — monthly revenue trends from `fact_orders` + `fact_lineitem` + `dim_date`

These jobs are owned by a **separate data product** — their lineage events cross the product boundary in both Neo4j and Marquez.

---

### Step 4 — Explore lineage

#### Marquez Visual UI (recommended for lineage diagrams)

Open **http://localhost:3000**

Use the namespace switcher to explore `tpch-data-product` and `analytics-data-product` separately or together. Click any dataset node to open the column lineage panel — the 5-hop `total_revenue` chain is the showcase path.

#### Streamlit Explorer (recommended for NL queries)

Open **http://localhost:8501**

- **Ask Lineage** — natural language questions:
  - *"Where does the revenue column in analytics come from?"*
  - *"What columns does fact_lineitem.revenue depend on?"*
  - *"Which data products consume gold tables?"*
  - *"If bronze.lineitem.l_extendedprice changes, what analytics tables are affected?"*

- **Graph Explorer** — visual graph by dataset, with hop depth control

- **Pipeline Runs** — live task execution history with row counts

- **Datasets** — browse all Iceberg tables by layer

#### Neo4j Browser (developer / platform engineering)

Open **http://localhost:7474** (neo4j / neo4jpassword)

```cypher
-- Full column lineage for revenue (5-hop DERIVED_FROM chain)
MATCH path = (c:Column)-[:DERIVED_FROM*1..5]->(root:Column)
WHERE c.id CONTAINS 'total_revenue'
RETURN path

-- All dataset-to-dataset lineage across the platform
MATCH path = (a:Dataset)-[:UPSTREAM_OF*]->(b:Dataset)
RETURN path LIMIT 50

-- Cross-product dependency: what does analytics-data-product consume?
MATCH (dp:DataProduct {id: 'analytics-data-product'})-[:OWNS]->(j:Job)
      -[:CONSUMES]->(d:Dataset)<-[:OWNS]-(src:DataProduct)
RETURN DISTINCT src.id AS source_product, d.name AS dataset

-- Impact analysis: what breaks if bronze.lineitem.l_extendedprice changes?
MATCH path = (src:Column)-[:DERIVED_FROM*]->(dst:Column)
WHERE dst.id CONTAINS 'l_extendedprice'
RETURN src.id AS affected_column, length(path) AS hops
ORDER BY hops

-- All jobs and what they produced (with row counts)
MATCH (d:Dataset)-[:PRODUCED_BY]->(j:Job)
RETURN j.name AS job, d.name AS dataset, d.layer, d.row_count
ORDER BY d.layer
```

#### MinIO Console (data file browser)

Open **http://localhost:9001** (minioadmin / minioadmin)

```
stratum/
├── raw/tpch/                     ← Parquet files from generate_tpch task
│   ├── orders/part-0.parquet
│   ├── lineitem/part-0.parquet
│   └── ...
└── warehouse/                    ← Iceberg table files (Nessie-managed)
    ├── bronze/
    ├── silver/
    ├── gold/
    └── analytics/
```

---

### Step 5 — REST API

```bash
# Natural language lineage query
curl -X POST http://localhost:8001/lineage/query \
  -H "Content-Type: application/json" \
  -d '{"question": "Where does total_revenue in analytics come from?"}'

# Dataset lineage trace (upstream + downstream)
curl http://localhost:8001/lineage/dataset/fact_lineitem

# Column lineage trace (10-hop DERIVED_FROM traversal)
curl http://localhost:8001/lineage/column/silver.lineitem/revenue

# Cross-product impact analysis
curl http://localhost:8001/lineage/impact/bronze.lineitem

# Data product registration card (for marketplace discovery)
curl http://localhost:8001/lineage/data-product
```

---

## Architecture Decisions

### Why Spark SQL instead of PyIceberg

PyIceberg is excellent for reading Iceberg tables from Python, but it does not offer schema validation on write, pushdown predicates via the Spark SQL planner, or partition evolution. Spark SQL with `INSERT OVERWRITE ... USING iceberg` gives:

- **Schema validation at write time** — Spark checks the DataFrame schema against the Nessie catalog schema before writing a single byte. Any type mismatch fails the job, not the data.
- **Partition pruning** — Iceberg `years(l_shipdate)` partitions are respected automatically in downstream reads.
- **DDL as single source of truth** — `CREATE TABLE IF NOT EXISTS ... USING iceberg` in `spark/schemas/ddl.py` is executed before every write. Both the Nessie catalog metadata AND the Parquet file schema are derived from that one string. No drift possible.

### Why Nessie REST catalog (not Hadoop or Hive Metastore)

Nessie 0.99+ exposes the Iceberg REST catalog spec at `/iceberg`. Using `type=rest` in the SparkSession config means:

- **No extra JAR required** — iceberg-spark-runtime already includes the REST catalog client.
- **Branch/tag/merge semantics** — each Nessie branch is an isolated catalog view. Safe to test schema changes on a branch before merging to `main`.
- **Multi-engine** — Trino, Flink, Athena, and PyIceberg all speak the same REST spec, enabling any engine to read the same tables.

### Why iceberg-aws-bundle only (no hadoop-aws)

Iceberg 1.6.1 uses `S3FileIO` (AWS SDK v2, `software.amazon.awssdk.*`) to write data files. `iceberg-aws-bundle` is a shaded fat JAR that includes SDK v2 and everything `S3FileIO` needs.

Adding `hadoop-aws` alongside it introduces AWS SDK v1 (`com.amazonaws.*`) onto the same classpath. Both SDKs register `CredentialProvider` and `FileIO` implementations under the same service-loader contracts, causing `S3FileIO` to fail loading at startup with `NoClassDefFoundError` or silent class conflicts.

The solution: ship only two JARs (`iceberg-spark-runtime` + `iceberg-aws-bundle`), pre-baked into the Airflow Docker image via `curl`. For raw Parquet reads (bronze ingest), files are downloaded to `/tmp` before Spark reads them locally — so S3A is never needed at all.

### Why explicit ColumnLineageDatasetFacet (not openlineage-spark auto-extraction)

The `openlineage-spark` JAR uses bytecode instrumentation to auto-extract column lineage from Spark logical plans. This approach:

- Requires a specific version of the JAR matched to both Spark version AND Iceberg runtime version
- Adds significant JVM startup overhead
- Sometimes produces incorrect lineage for complex SQL rewrites

Instead, column lineage is declared explicitly in each job file (e.g., `SILVER_COLUMN_LINEAGE` in `silver_transform.py`). Because the SQL is written manually, the exact output → input column mappings are known. The operator assembles a `ColumnLineageDatasetFacet` and POSTs it with the OpenLineage event. This approach:

- Zero additional JARs
- 100% accurate — lineage reflects the actual SQL, not what Spark inferred
- Serves as living documentation of the data transformation logic

### Why two data products (tpch-data-product and analytics-data-product)

The OpenLineage job namespace is the data product identifier. By assigning `analytics-data-product` as the namespace for the analytics DAG, its events in the knowledge graph carry a different product identity than the upstream TPC-H pipeline. This creates cross-product `CONSUMES` edges in Neo4j and a cross-namespace boundary in Marquez:

```
(analytics-data-product) -[:CONSUMES]-> (nessie.gold.fact_lineitem owned by tpch-data-product)
```

Users can ask "which data products depend on the TPC-H gold tables?" and get a traceable answer across product boundaries. In a real data platform this maps to team ownership, SLA dependencies, and impact radius.

### Why UPSTREAM_OF is materialised at event time

Computing lineage at query time by joining `PRODUCED_BY` and `CONSUMES` edges works for shallow graphs but is expensive at depth:

```cypher
-- Slow for N-hop traversal
MATCH (src)-[:PRODUCED_BY]->(j:Job)-[:CONSUMES]->(dst)
```

The transformer materialises a direct `UPSTREAM_OF` edge between every `(input_dataset, output_dataset)` pair when the OpenLineage event arrives. Multi-hop traversal then becomes a native graph walk:

```cypher
-- Fast: pure index-free adjacency
MATCH path = (src)-[:UPSTREAM_OF*1..5]->(dst)
WHERE dst.name ENDS WITH 'fact_orders'
RETURN path
```

The same principle applies to column lineage: `DERIVED_FROM` edges are written from output column to each input column at event time, enabling `DERIVED_FROM*` traversal in Cypher.

### Why Neo4j alongside Marquez

Marquez stores lineage in PostgreSQL and is optimised for the OpenLineage event model — excellent for browsing jobs, datasets, and runs. Neo4j adds:

- **Variable-depth Cypher traversal** — `DERIVED_FROM*1..10` is a native graph walk; equivalent PostgreSQL recursive CTEs degrade past 4–5 hops
- **Text2Cypher** — Cypher's pattern syntax maps naturally to lineage questions in a way SQL cannot
- **Agent / LLM integration** — the NLP API exposes structured lineage paths that LLM agents can reason over directly
- **Custom facets** — the knowledge graph captures data product ownership, run state, and row counts as first-class nodes, not just JSON blobs

Both stores receive the same OpenLineage events via composite transport. Use Marquez for visual exploration, Neo4j for programmatic lineage queries and agent tooling.

---

## Lineage Graph Schema

```
(:DataProduct { id, name, domain, owner, version })
    │
    │ [:OWNS]  ← Job and Dataset are owned by a data product
    ▼
(:Job { id, name, dag_id, job_type })          (:Dataset { id, name, namespace, layer, row_count })
    │                                               │
    │ [:CONSUMES {run_id}]                          │ [:UPSTREAM_OF]   ← materialised at event time
    ▼                                               ▼
(:Dataset)                                     (:Dataset)
    │                                               │
    │ [:PRODUCED_BY {run_id}]                       │ [:FIELD_OF]
    ▼                                               ▼
(:Run { id, state, started_at, ended_at })     (:Column { id, name, dataset_id })
                                                    │
                                                    │ [:DERIVED_FROM]  ← materialised at event time
                                                    ▼
                                               (:Column)   ← one or more input columns
```

**Key column lineage path (5-hop, full depth):**

```
analytics.revenue_by_segment.total_revenue
  ← [DERIVED_FROM] ← gold.fact_lineitem.revenue
  ← [DERIVED_FROM] ← silver.lineitem.revenue
  ← [DERIVED_FROM] ← bronze.lineitem.l_extendedprice
                   ← bronze.lineitem.l_discount
```

**Node identity:**

| Node | Primary key format |
|---|---|
| DataProduct | `tpch-data-product` |
| Dataset | `nessie.gold.fact_lineitem` |
| Job | `tpch-data-product/tpch_gold.gold_build_fact_lineitem` |
| Run | UUID from OpenLineage run facet |
| Column | `nessie.silver.lineitem/revenue` |

---

## Data Product API Contract

```
GET  /lineage/data-product                      Product card + owned dataset list
POST /lineage/query                             NL lineage query (Text2Cypher)
GET  /lineage/dataset/{name}                    Upstream + downstream dataset trace
GET  /lineage/impact/{name}                     Impact analysis: what breaks if X changes
GET  /lineage/column/{dataset}/{column}         Column-level upstream trace (10-hop)
GET  /lineage/impact/column/{dataset}/{column}  Column-level downstream impact
```

A marketplace platform discovers products by calling `GET /lineage/data-product` and indexes the lineage query capability. Cross-product dependencies surface automatically because `analytics-data-product` lists `tpch-data-product` datasets in its consumed datasets.

---

## NLP Query Examples

```
# Column-level lineage
"Where does the revenue column in analytics come from?"
"What columns does silver.lineitem.revenue depend on?"
"Show the full lineage path for total_revenue"

# Cross-data-product dependencies
"Which data products consume gold tables?"
"What does analytics-data-product depend on from tpch-data-product?"

# Impact analysis
"If bronze.lineitem.l_extendedprice changes, what analytics tables are affected?"
"What breaks if I drop the discount column from bronze lineitem?"

# Dataset and run history
"What datasets does gold.fact_orders depend on?"
"Which jobs ran in the last successful pipeline execution?"
"How many rows does each gold table have?"
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `GROQ_API_KEY` | *(required)* | Groq API key for Text2Cypher — free at console.groq.com |
| `GROQ_MODEL` | `llama-3.1-8b-instant` | `llama-3.1-8b-instant` (fast) or `llama-3.3-70b-versatile` (quality) |
| `TPCH_SCALE_FACTOR` | `0.1` | TPC-H data size (0.01 ≈ 10 MB, 0.1 ≈ 100 MB, 1 ≈ 1 GB) |
| `MINIO_ROOT_USER` | `minioadmin` | MinIO admin username |
| `MINIO_ROOT_PASSWORD` | `minioadmin` | MinIO admin password |
| `MINIO_BUCKET` | `stratum` | Bucket name for raw Parquet + Iceberg warehouse |
| `NEO4J_PASSWORD` | `neo4jpassword` | Neo4j auth password |
| `POSTGRES_PASSWORD` | `postgres` | Shared Postgres password (Airflow + Nessie + Marquez) |
| `SPARK_DRIVER_MEMORY` | `4g` | Spark driver heap — raise to `6g`/`8g` for SF ≥ 1 |
| `SPARK_EXECUTOR_MEMORY` | `4g` | Spark executor heap |
| `SPARK_MEMORY_OVERHEAD` | `512m` | Off-heap overhead |
| `AIRFLOW_FERNET_KEY` | *(generate)* | `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` |

---

## Project Structure

```
stratum-tpch/
│
├── docker-compose.yml          All services with healthchecks + YAML anchors
├── .env.example                Template — only GROQ_API_KEY required
│
├── scripts/
│   └── generate_tpch.py        TPC-H data generator → MinIO Parquet
│
├── spark/
│   ├── config.py               SparkPipelineConfig frozen dataclass (all env-var-backed)
│   ├── spark_factory.py        create_spark_session() — Nessie REST catalog + S3FileIO/MinIO
│   ├── schemas/
│   │   └── ddl.py              BRONZE_ALL / SILVER_ALL / GOLD_ALL / ANALYTICS_ALL DDL strings
│   │                           Single source of truth for all Iceberg table schemas
│   └── jobs/
│       ├── bronze_ingest.py    MinIO Parquet → Iceberg bronze  (BRONZE_COLUMN_LINEAGE)
│       ├── silver_transform.py Cleanse + derive revenue column  (SILVER_COLUMN_LINEAGE)
│       ├── gold_build.py       Star schema with surrogate keys  (GOLD_COLUMN_LINEAGE)
│       └── analytics_build.py  Cross-product aggregates         (ANALYTICS_COLUMN_LINEAGE)
│                               Namespace: analytics-data-product
│
├── airflow/
│   ├── Dockerfile              apache/airflow:2.9.3 + OpenJDK 17 + PySpark + Iceberg JARs
│   ├── requirements.txt        pyspark, openlineage-airflow, pyarrow, boto3
│   ├── dags/
│   │   ├── tpch_ingest.py      generate_tpch >> bronze_ingest × 8 (parallel)
│   │   ├── tpch_silver.py      silver_transform × 3
│   │   ├── tpch_gold.py        gold_dims group >> gold_facts group
│   │   └── tpch_analytics.py   analytics_build × 3  (analytics-data-product namespace)
│   └── plugins/
│       └── spark_operators.py  TpchGenerateOperator, SparkJobOperator
│                               SparkJobOperator.get_openlineage_facets_on_complete()
│                               emits ColumnLineageDatasetFacet for each output dataset
│
├── lineage/
│   ├── ol_consumer/            FastAPI — receives OL events → writes to Neo4j
│   │   ├── main.py             POST /api/v1/lineage endpoint
│   │   ├── models.py           Pydantic RunEvent + ColumnLineageDatasetFacet models
│   │   ├── transformer.py      RunEvent → Cypher MERGEs incl. Column + DERIVED_FROM
│   │   └── neo4j_writer.py     Neo4j driver singleton + transaction helper
│   │
│   ├── nlp_api/                FastAPI — Text2Cypher NLP lineage API
│   │   ├── main.py             Mounts lineage router
│   │   ├── cypher_gen.py       Question → Cypher (Groq) → English answer
│   │   ├── graph_schema.py     Schema context injected into LLM prompt
│   │   └── data_product.py     /lineage/* endpoints including column-level traces
│   │
│   └── ui/
│       └── app.py              Streamlit 4-tab app (Ask / Graph / Runs / Datasets)
│
├── infra/
│   ├── neo4j/
│   │   ├── schema.cypher       Constraints + indexes for all node types
│   │   └── seed.cypher         Seed tpch-data-product + analytics-data-product nodes
│   ├── nessie/
│   │   └── application.properties  Nessie Quarkus config (JDBC + S3 warehouses)
│   └── postgres/
│       └── init.sql            CREATE DATABASE airflow_meta, nessie, marquez
│
└── tests/
    ├── conftest.py             SparkSession fixture (in-memory Hadoop catalog, no Nessie)
    ├── spark/
    │   ├── test_bronze.py      DDL idempotency, INSERT OVERWRITE, column lineage declarations
    │   ├── test_silver.py      Revenue derivation, NOT NULL enforcement
    │   ├── test_gold.py        Surrogate key uniqueness, FK integrity
    │   └── test_analytics.py   Aggregate correctness, cross-product columns
    ├── operators/
    │   └── test_spark_operators.py
    │                           TpchGenerateOperator + SparkJobOperator unit tests
    └── lineage/
        └── test_transformer.py ColumnLineageDatasetFacet → correct Cypher output
```

---

## Troubleshooting

**Bronze task exits silently / JVM crash**
The Airflow image pre-bakes `iceberg-spark-runtime-3.5_2.12-1.6.1.jar` and `iceberg-aws-bundle-1.6.1.jar` via `curl` in the Dockerfile `RUN` layer. If the image is stale, rebuild: `docker compose up -d --build`. Do **not** add `hadoop-aws` or `aws-java-sdk-bundle` — they conflict with SDK v2 classes inside `iceberg-aws-bundle` and prevent `S3FileIO` from loading.

**`generate_tpch` task fails — cannot reach MinIO**
Verify `MINIO_ENDPOINT=http://minio:9000` in the Airflow container environment. From inside Docker Compose, containers resolve each other by service name. `http://localhost:9000` will not work.

**Spark OOM — `Java heap space` / `OutOfMemoryError`**
The default `SPARK_DRIVER_MEMORY=4g` covers SF=0.1. If you see heap OOM (especially on `lineitem`, the largest table), either:
- Increase memory in `.env`: `SPARK_DRIVER_MEMORY=6g SPARK_EXECUTOR_MEMORY=6g`, then `docker compose up -d`
- Or reduce data volume: `TPCH_SCALE_FACTOR=0.01` in `.env` (~10 MB, runs in under 1 minute)

Docker Desktop must have at least **8 GB RAM** allocated (Settings → Resources) for SF=0.1 with 4g driver memory.

**Bronze ingest fails — `Path does not exist`**
The `generate_tpch` task must complete before any `bronze_ingest_*` task runs. Check `generate_tpch` task logs in Airflow for upload errors.

**Silver/gold writes fail — schema mismatch**
The DDL in `spark/schemas/ddl.py` is the source of truth. If you modify a DDL string after a table already exists in Nessie, drop the table via Nessie API or use a new Nessie branch. Iceberg does not auto-migrate schemas.

**Marquez shows no datasets after pipeline runs**
Check that the composite OL transport in `docker-compose.yml` includes both `ol-consumer` and `marquez` entries. Verify `docker compose logs marquez` — the API must be healthy before Airflow tasks run. If Marquez started after the pipeline, re-trigger the DAGs.

**If Marquez postgres DB does not exist on first run**
Run manually: `docker compose exec postgres psql -U postgres -c "CREATE DATABASE marquez;"` then `docker compose restart marquez marquez-web`.

**OL events not reaching Neo4j**
Check `docker compose logs ol-consumer` — each received event logs `Event COMPLETE | job=...`. Verify the composite transport in `docker-compose.yml` includes `http://ol-consumer:8000`.

**Column lineage not appearing in Neo4j**
Column lineage is emitted only on `COMPLETE` events. Ensure at least one DAG run completed fully. Query: `MATCH (c:Column) RETURN count(c)` — should be non-zero after a full bronze→silver run.

**Neo4j Browser shows empty graph**
Run a full DAG chain first. Re-run seed: `docker compose restart neo4j-init`.

**NLP API returns "query failed to execute"**
The LLM generated invalid Cypher. Check `docker compose logs nlp-api` for the raw Cypher string. Switch to the higher-quality model: set `GROQ_MODEL=llama-3.3-70b-versatile` in `.env`.

**MinIO Console shows empty bucket**
Check `docker compose logs bootstrap` — should end with bucket and namespace creation confirmations. Re-run: `docker compose restart bootstrap`.
