"""
Neo4j graph schema context injected into the LLM prompt for Text2Cypher.

Keeping this as a string constant (not derived from the live schema) means
the LLM always has the full picture even before data is loaded, and avoids
a schema introspection round-trip on every query.
"""

SCHEMA_CONTEXT = """
Node labels and their key properties:

  DataProduct  { id, name, domain, owner, version, description, namespace, registered_at }
  Dataset      { id, name, namespace, layer, data_product_id, row_count, updated_at }
  Job          { id, name, dag_id, job_type, data_product_id }
                 job_type values: 'ingestion' | 'transformation' | 'aggregation'
  Run          { id, state, started_at, ended_at }
                 state values: 'START' | 'COMPLETE' | 'FAIL'
  Column       { id, name, dataset_id, data_product_id, updated_at }

Relationship types:

  (:Dataset)-[:PRODUCED_BY { run_id }]->(:Job)
  (:Job)-[:CONSUMES { run_id }]->(:Dataset)
  (:Job)-[:PART_OF_RUN]->(:Run)
  (:Job)-[:OWNED_BY]->(:DataProduct)
  (:Dataset)-[:BELONGS_TO]->(:DataProduct)
  (:Dataset)-[:UPSTREAM_OF]->(:Dataset)       // 1-hop: direct producer → consumer
  (:Column)-[:FIELD_OF]->(:Dataset)           // column belongs to a dataset
  (:Column)-[:DERIVED_FROM]->(:Column)        // output column ← source column(s)

Layer values: 'raw' | 'bronze' | 'silver' | 'gold' | 'analytics' | 'unknown'

Data product identifiers (IMPORTANT — use dp.id, NOT dp.name for these values):
  dp.id = 'tpch-data-product'       dp.name = 'TPC-H Iceberg Data Product'
  dp.id = 'analytics-data-product'  dp.name = 'TPC-H Analytics Data Product'

  When filtering on a DataProduct node always use: WHERE dp.id = '<value>'
  Never use dp.name for these identifier strings.

Dataset name examples:
  raw/tpch/orders, bronze/orders, silver/lineitem, gold/fact_orders,
  gold/dim_customer, analytics/revenue_by_segment

Column id format: '<namespace>/<dataset_name>/<column_name>'
  Example: 's3://stratum/silver/lineitem/revenue'
  Example: 's3://stratum/bronze/lineitem/l_extendedprice'

Job name examples (pattern: <data_product_id>/<dag_id>.<task_id>):
  tpch-data-product/tpch_ingest.bronze_orders
  tpch-data-product/tpch_silver.silver_lineitem
  tpch-data-product/tpch_gold.build_fact_lineitem
  analytics-data-product/tpch_analytics.build_revenue_by_segment

Key derived column lineage path:
  analytics/revenue_by_segment/total_revenue
    -[:DERIVED_FROM]-> gold/fact_lineitem/revenue
    -[:DERIVED_FROM]-> silver/lineitem/revenue
    -[:DERIVED_FROM]-> bronze/lineitem/l_extendedprice
    -[:DERIVED_FROM]-> bronze/lineitem/l_discount

Important Cypher notes:
  - Use MATCH, not OPTIONAL MATCH, unless explicitly looking for missing links.
  - Use UPSTREAM_OF for dataset-level lineage traversal with *1.. for multi-hop.
  - Use DERIVED_FROM for column-level lineage traversal with *1.. for multi-hop.
  - All string comparisons are case-sensitive.
  - Return human-readable fields (name, layer, state) not internal ids.
  - Column ids contain slashes; use CONTAINS or ENDS WITH for matching.

Example queries:
  // Full dataset lineage
  MATCH path = (src:Dataset)-[:UPSTREAM_OF*1..5]->(dst:Dataset)
  WHERE dst.name ENDS WITH 'fact_orders'
  RETURN path

  // Column lineage depth
  MATCH path = (c:Column)-[:DERIVED_FROM*1..5]->(root:Column)
  WHERE c.id CONTAINS 'revenue'
  RETURN path

  // Datasets in the bronze layer (always filter by d.layer, no DataProduct join needed)
  MATCH (d:Dataset)
  WHERE d.layer = 'bronze'
  RETURN d.name, d.layer, d.namespace LIMIT 50

  // Cross-product dependencies (use dp.id, not dp.name)
  MATCH (dp1:DataProduct)-[:OWNS|BELONGS_TO*1..2]-(d:Dataset)<-[:CONSUMES]-(j:Job)-[:OWNED_BY]->(dp2:DataProduct)
  WHERE dp1.id <> dp2.id
  RETURN dp1.id, d.name, dp2.id

  // Impact of changing a source column
  MATCH path = (c:Column)-[:DERIVED_FROM*]->(src:Column)
  WHERE src.id CONTAINS 'l_extendedprice'
  RETURN c.id AS affected_column, length(path) AS hops
"""
