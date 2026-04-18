// ── Uniqueness Constraints ─────────────────────────────────────────────────────
CREATE CONSTRAINT dp_id_unique  IF NOT EXISTS FOR (dp:DataProduct) REQUIRE dp.id IS UNIQUE;
CREATE CONSTRAINT ds_id_unique  IF NOT EXISTS FOR (ds:Dataset)     REQUIRE ds.id IS UNIQUE;
CREATE CONSTRAINT job_id_unique IF NOT EXISTS FOR (j:Job)          REQUIRE j.id IS UNIQUE;
CREATE CONSTRAINT run_id_unique IF NOT EXISTS FOR (r:Run)          REQUIRE r.id IS UNIQUE;
CREATE CONSTRAINT col_id_unique IF NOT EXISTS FOR (c:Column)       REQUIRE c.id IS UNIQUE;

// ── Lookup Indexes ─────────────────────────────────────────────────────────────
CREATE INDEX ds_name_idx      IF NOT EXISTS FOR (ds:Dataset) ON (ds.name);
CREATE INDEX ds_layer_idx     IF NOT EXISTS FOR (ds:Dataset) ON (ds.layer);
CREATE INDEX ds_namespace_idx IF NOT EXISTS FOR (ds:Dataset) ON (ds.namespace);
CREATE INDEX ds_product_idx   IF NOT EXISTS FOR (ds:Dataset) ON (ds.data_product_id);
CREATE INDEX job_dag_idx      IF NOT EXISTS FOR (j:Job)      ON (j.dag_id);
CREATE INDEX job_type_idx     IF NOT EXISTS FOR (j:Job)      ON (j.job_type);
CREATE INDEX job_product_idx  IF NOT EXISTS FOR (j:Job)      ON (j.data_product_id);
CREATE INDEX run_state_idx    IF NOT EXISTS FOR (r:Run)      ON (r.state);
CREATE INDEX run_started_idx  IF NOT EXISTS FOR (r:Run)      ON (r.started_at);
CREATE INDEX col_name_idx     IF NOT EXISTS FOR (c:Column)   ON (c.name);
CREATE INDEX col_dataset_idx  IF NOT EXISTS FOR (c:Column)   ON (c.dataset_id);
