// ── tpch-data-product ─────────────────────────────────────────────────────────
MERGE (dp:DataProduct {id: 'tpch-data-product'})
SET
  dp.name         = 'TPC-H Iceberg Data Product',
  dp.domain       = 'analytics',
  dp.owner        = 'data-engineering',
  dp.version      = '1.0.0',
  dp.description  = 'TPC-H benchmark dataset ingested as Iceberg tables through bronze → silver → gold medallion pipeline',
  dp.namespace    = 'tpch-data-product',
  dp.lineage_api  = 'http://nlp-api:8001',
  dp.registered_at = datetime();

// ── analytics-data-product ────────────────────────────────────────────────────
// Separate data product that CONSUMES gold tables from tpch-data-product.
// Cross-product CONSUMES edges are created by the transformer when analytics
// jobs emit OpenLineage events with namespace='analytics-data-product'.
MERGE (dp:DataProduct {id: 'analytics-data-product'})
SET
  dp.name         = 'TPC-H Analytics Data Product',
  dp.domain       = 'analytics',
  dp.owner        = 'analytics-team',
  dp.version      = '1.0.0',
  dp.description  = 'Aggregated analytics reports consuming TPC-H gold tables — demonstrates cross-data-product column lineage',
  dp.namespace    = 'analytics-data-product',
  dp.lineage_api  = 'http://nlp-api:8001',
  dp.registered_at = datetime();
