"""
Stratum Lineage Explorer — Streamlit UI

Tabs:
  Ask Lineage   — natural language query → NLP API → answer + Cypher
  Graph Explorer — select a dataset, visualise upstream/downstream as interactive graph
  Pipeline Runs  — recent Airflow runs with status, duration, row counts
  Datasets       — browse all datasets by layer
"""

from __future__ import annotations

import json
import os
import tempfile

import pandas as pd
import requests
import streamlit as st
from neo4j import GraphDatabase
from pyvis.network import Network

# ── Config ────────────────────────────────────────────────────────────────────

NLP_API = os.environ.get("NLP_API_URL", "http://localhost:8001")
NEO4J_URI = os.environ.get("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.environ.get("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.environ.get("NEO4J_PASSWORD", "neo4jpassword")

LAYER_COLORS = {
    "raw":     "#6c757d",
    "bronze":  "#cd7f32",
    "silver":  "#aaaaaa",
    "gold":    "#ffd700",
    "unknown": "#cccccc",
}

# ── Neo4j helper ──────────────────────────────────────────────────────────────

@st.cache_resource
def _driver():
    return GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))


def neo4j_query(cypher: str, params: dict | None = None) -> list[dict]:
    with _driver().session() as s:
        result = s.run(cypher, params or {})
        return [dict(r) for r in result]


# ── Page setup ────────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="Stratum Lineage Explorer",
    page_icon="🔗",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.title("Stratum Lineage Explorer")
st.caption("TPC-H Iceberg Data Product — Neo4j Knowledge Graph")

# ── Sidebar: diagnostics ──────────────────────────────────────────────────────

with st.sidebar:
    st.header("Diagnostics")

    # NLP API health
    try:
        r = requests.get(f"{NLP_API}/health", timeout=3)
        if r.status_code == 200:
            st.success(f"NLP API: OK ({NLP_API})")
        else:
            st.error(f"NLP API: HTTP {r.status_code}")
    except Exception as e:
        st.error(f"NLP API: unreachable\n`{e}`")

    # Neo4j connectivity + node counts
    try:
        counts = neo4j_query(
            """
            CALL {
              MATCH (n:Dataset)    RETURN 'Dataset'    AS label, count(n) AS n
              UNION ALL
              MATCH (n:Job)        RETURN 'Job'        AS label, count(n) AS n
              UNION ALL
              MATCH (n:Run)        RETURN 'Run'        AS label, count(n) AS n
              UNION ALL
              MATCH (n:Column)     RETURN 'Column'     AS label, count(n) AS n
            }
            RETURN label, n ORDER BY label
            """
        )
        st.success(f"Neo4j: connected ({NEO4J_URI})")
        if counts:
            for row in counts:
                st.write(f"  **{row['label']}**: {row['n']}")
        else:
            st.warning("Neo4j is empty — run a DAG first.")
    except Exception as e:
        st.error(f"Neo4j: cannot connect\n`{e}`")

    st.markdown("---")
    st.caption(f"NLP API: `{NLP_API}`\nNeo4j: `{NEO4J_URI}`")

tab_ask, tab_graph, tab_runs, tab_datasets = st.tabs([
    "Ask Lineage", "Graph Explorer", "Pipeline Runs", "Datasets"
])

# ── Tab 1: Ask Lineage ────────────────────────────────────────────────────────

with tab_ask:
    st.subheader("Ask a lineage question")
    st.markdown(
        "Examples: *What feeds into fact_orders?* · "
        "*Which jobs ran yesterday?* · "
        "*If bronze orders changes, what breaks?*"
    )

    # Suggestion buttons auto-fill the input and submit
    suggestions = [
        "What is the full lineage of gold/fact_orders?",
        "Show all datasets in the bronze layer",
        "Which jobs consumed the orders table?",
        "What are the upstream sources for gold/dim_customer?",
        "How many rows does each gold table have?",
        "Which jobs failed in the last run?",
    ]
    st.markdown("**Suggested questions** — click to ask immediately")
    s_cols = st.columns(3)
    for i, s in enumerate(suggestions):
        if s_cols[i % 3].button(s, key=f"sugg_{i}", use_container_width=True):
            st.session_state["_ask_question"] = s

    st.markdown("---")

    # If a suggestion was clicked, pre-populate the input key then clear the trigger
    _prefill = st.session_state.pop("_ask_question", None)
    if _prefill:
        st.session_state["question_input"] = _prefill

    col_input, col_btn = st.columns([5, 1])
    with col_input:
        question = st.text_input(
            label="Question",
            placeholder="What datasets does gold.fact_orders depend on?",
            label_visibility="collapsed",
            key="question_input",
        )
    with col_btn:
        ask_clicked = st.button("Ask", type="primary", use_container_width=True)

    # Also auto-submit when a suggestion pre-filled the input
    if _prefill:
        ask_clicked = True

    if ask_clicked and question:
        with st.spinner("Querying lineage graph..."):
            try:
                resp = requests.post(
                    f"{NLP_API}/query",
                    json={"question": question},
                    timeout=60,
                )
                resp.raise_for_status()
                data = resp.json()
            except requests.exceptions.ConnectionError as e:
                st.error(f"Cannot reach NLP API at `{NLP_API}` — is the nlp-api container running?\n\n`{e}`")
                data = None
            except requests.exceptions.Timeout:
                st.error("NLP API timed out after 60 s — the LLM or Neo4j may be slow to respond.")
                data = None
            except Exception as e:
                st.error(f"Unexpected API error: {e}")
                data = None

        if data:
            if data.get("error"):
                st.error(f"**Query error:** {data['error']}")
                if data.get("cypher"):
                    with st.expander("Generated Cypher (failed)", expanded=True):
                        st.code(data["cypher"], language="cypher")
                    st.caption("Check the NLP API logs (`docker compose logs nlp-api`) for the full stack trace.")
            else:
                records = data.get("records", [])
                answer = data.get("answer", "No answer")

                if not records:
                    st.warning(
                        f"**No matching data found.**\n\n{answer}\n\n"
                        "_Possible causes: the pipeline has not run yet, or the generated Cypher "
                        "didn't match any nodes. Check the Cypher below and confirm data exists in "
                        "the **Datasets** tab._"
                    )
                else:
                    st.success(answer)

                col_cypher, col_records = st.columns(2)
                with col_cypher:
                    with st.expander("Generated Cypher", expanded=not bool(records)):
                        st.code(data.get("cypher", ""), language="cypher")
                with col_records:
                    if records:
                        with st.expander(f"Raw results ({len(records)} rows)", expanded=False):
                            st.dataframe(pd.DataFrame(records), use_container_width=True)

# ── Tab 2: Graph Explorer ─────────────────────────────────────────────────────

with tab_graph:
    st.subheader("Lineage Graph")

    try:
        datasets = neo4j_query(
            "MATCH (d:Dataset) RETURN d.name AS name, d.layer AS layer ORDER BY d.layer, d.name"
        )
        dataset_names = [f"{r['layer']}/{r['name'].split('/')[-1]}" for r in datasets]
    except Exception:
        dataset_names = []

    col_sel, col_depth = st.columns([3, 1])
    with col_sel:
        selected = st.selectbox(
            "Select a dataset to explore",
            options=dataset_names or ["(no data yet — run a pipeline first)"],
        )
    with col_depth:
        depth = st.slider("Hop depth", min_value=1, max_value=5, value=3)

    if st.button("Render Graph", type="primary") and dataset_names:
        raw_name = selected.split("/", 1)[-1] if "/" in selected else selected
        with st.spinner("Fetching lineage..."):
            rows = neo4j_query(
                f"""
                MATCH path = (a:Dataset)-[:UPSTREAM_OF*1..{depth}]-(b:Dataset)
                WHERE a.name ENDS WITH $name OR b.name ENDS WITH $name
                RETURN a.name AS src, a.layer AS src_layer,
                       b.name AS dst, b.layer AS dst_layer
                """,
                {"name": raw_name},
            )

        if not rows:
            st.info("No lineage relationships found for this dataset.")
        else:
            net = Network(height="500px", width="100%", directed=True, bgcolor="#0e1117", font_color="white")
            net.set_options(json.dumps({
                "physics": {"stabilization": {"iterations": 100}},
                "edges": {"arrows": {"to": {"enabled": True}}},
            }))

            seen_nodes: set[str] = set()

            def _add_node(name: str, layer: str):
                if name not in seen_nodes:
                    color = LAYER_COLORS.get(layer, "#cccccc")
                    label = name.split("/")[-1]
                    net.add_node(name, label=label, title=f"{layer}: {name}", color=color)
                    seen_nodes.add(name)

            for row in rows:
                _add_node(row["src"], row.get("src_layer", "unknown"))
                _add_node(row["dst"], row.get("dst_layer", "unknown"))
                net.add_edge(row["src"], row["dst"])

            with tempfile.NamedTemporaryFile(suffix=".html", delete=False, mode="w") as f:
                net.save_graph(f.name)
                html = open(f.name).read()

            st.components.v1.html(html, height=520, scrolling=False)

            st.markdown(
                " ".join([f"<span style='color:{c}'>■</span> {l}" for l, c in LAYER_COLORS.items() if l != 'unknown']),
                unsafe_allow_html=True,
            )

# ── Tab 3: Pipeline Runs ──────────────────────────────────────────────────────

with tab_runs:
    st.subheader("Recent Pipeline Runs")

    if st.button("Refresh", key="refresh_runs"):
        st.cache_data.clear()

    try:
        runs = neo4j_query(
            """
            MATCH (j:Job)-[:PART_OF_RUN]->(r:Run)
            RETURN j.name AS job, j.job_type AS type,
                   r.state AS state, r.started_at AS started,
                   r.ended_at AS ended, r.id AS run_id
            ORDER BY r.started_at DESC
            LIMIT 100
            """
        )
        if runs:
            df = pd.DataFrame(runs)

            def _state_icon(s):
                return {"COMPLETE": "✅", "FAIL": "❌", "START": "🔄", "RUNNING": "⏳"}.get(s, "❓")

            df["status"] = df["state"].apply(_state_icon)
            st.dataframe(
                df[["status", "job", "type", "started", "ended"]],
                use_container_width=True,
                hide_index=True,
            )

            col1, col2, col3 = st.columns(3)
            col1.metric("Total Runs", len(runs))
            col2.metric("Completed", sum(1 for r in runs if r["state"] == "COMPLETE"))
            col3.metric("Failed", sum(1 for r in runs if r["state"] == "FAIL"))
        else:
            st.info("No runs recorded yet. Trigger a DAG in Airflow to see runs here.")
    except Exception as e:
        st.error(f"Could not connect to Neo4j: {e}")

# ── Tab 4: Datasets ───────────────────────────────────────────────────────────

with tab_datasets:
    st.subheader("Dataset Catalogue")

    layer_filter = st.multiselect(
        "Filter by layer",
        options=["raw", "bronze", "silver", "gold"],
        default=["bronze", "silver", "gold"],
    )

    try:
        layer_clause = ", ".join(f"'{l}'" for l in layer_filter) if layer_filter else "'bronze','silver','gold'"
        all_ds = neo4j_query(
            f"""
            MATCH (d:Dataset)
            WHERE d.layer IN [{layer_clause}]
            OPTIONAL MATCH (d)-[:BELONGS_TO]->(dp:DataProduct)
            RETURN d.name AS name, d.layer AS layer,
                   d.namespace AS namespace,
                   d.row_count AS row_count,
                   d.updated_at AS updated_at,
                   dp.name AS data_product
            ORDER BY d.layer, d.name
            """
        )

        if all_ds:
            df = pd.DataFrame(all_ds)
            df["row_count"] = df["row_count"].fillna(0).astype(int)

            for layer in layer_filter:
                layer_df = df[df["layer"] == layer]
                if not layer_df.empty:
                    color = LAYER_COLORS.get(layer, "#ccc")
                    st.markdown(f"<h4 style='color:{color}'>▪ {layer.upper()} ({len(layer_df)})</h4>", unsafe_allow_html=True)
                    st.dataframe(
                        layer_df[["name", "row_count", "updated_at", "namespace"]],
                        use_container_width=True,
                        hide_index=True,
                    )
        else:
            st.info("No datasets found. Run the tpch_ingest DAG first.")
    except Exception as e:
        st.error(f"Could not connect to Neo4j: {e}")
