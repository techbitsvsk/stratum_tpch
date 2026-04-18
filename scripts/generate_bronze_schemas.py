"""
generate_bronze_schemas.py

Run this script to regenerate iceberg/schemas/bronze.py from DuckDB's actual
Arrow output. Ensures the Iceberg schema always matches what the ingest operator
writes — no more field-type mismatches at append/overwrite time.

Usage:
    pip install duckdb pyarrow
    python scripts/generate_bronze_schemas.py
"""

import sys
import textwrap
from pathlib import Path

import duckdb
import pyarrow as pa

TPCH_TABLES = [
    "orders", "lineitem", "customer", "part",
    "supplier", "nation", "region", "partsupp",
]

ARROW_TO_ICEBERG = {
    pa.int8():   "LongType()",
    pa.int16():  "LongType()",
    pa.int32():  "LongType()",
    pa.int64():  "LongType()",
    pa.float32(): "FloatType()",
    pa.float64(): "DoubleType()",
    pa.string(): "StringType()",
    pa.large_string(): "StringType()",
    pa.utf8():   "StringType()",
    pa.large_utf8(): "StringType()",
    pa.date32(): "DateType()",
    pa.bool_():  "BooleanType()",
}


def arrow_type_to_iceberg(t: pa.DataType) -> str:
    if isinstance(t, pa.lib.Decimal128Type):
        return f"DecimalType({t.precision}, {t.scale})"
    if t in ARROW_TO_ICEBERG:
        return ARROW_TO_ICEBERG[t]
    raise ValueError(f"Unsupported Arrow type: {t}")


def generate_schema_code(table_name: str, arrow_schema: pa.Schema) -> str:
    const_name = table_name.upper()
    lines = [f"{const_name} = Schema("]
    for i, field in enumerate(arrow_schema):
        iceberg_type = arrow_type_to_iceberg(field.type)
        nullable = "False" if not field.nullable else "True"
        comma = "," if i < len(arrow_schema) - 1 else ""
        padded_id   = str(i + 1).ljust(2)
        padded_name = f'"{field.name}"'.ljust(20)
        padded_type = iceberg_type.ljust(22)
        lines.append(f"    NestedField({padded_id}, {padded_name}, {padded_type}, required={nullable}){comma}")
    lines.append(")")
    return "\n".join(lines)


def main():
    conn = duckdb.connect()
    conn.execute("INSTALL tpch; LOAD tpch;")
    conn.execute("CALL dbgen(sf=0.01)")  # tiny scale factor — just need the schema

    schemas = {}
    for tbl in TPCH_TABLES:
        arrow_tbl: pa.Table = conn.execute(f"SELECT * FROM {tbl} LIMIT 0").arrow()
        schemas[tbl] = generate_schema_code(tbl, arrow_tbl.schema)
        print(f"  ✓ {tbl}: {len(arrow_tbl.schema)} fields")
    conn.close()

    imports = textwrap.dedent("""\
        \"\"\"
        Bronze layer Iceberg schemas — auto-generated from DuckDB TPC-H Arrow output.
        Run scripts/generate_bronze_schemas.py to regenerate after DuckDB version changes.
        All fields are optional to match DuckDB's nullable Arrow inference.
        \"\"\"

        from pyiceberg.schema import Schema
        from pyiceberg.types import (
            NestedField, LongType, StringType, DecimalType, DateType,
            IntegerType, FloatType, DoubleType, BooleanType,
        )

    """)

    all_block_parts = [f'    "{tbl}":   {tbl.upper()},' for tbl in TPCH_TABLES]
    all_block = "\n".join(["\n# Map table name → schema", "ALL: dict = {"] + all_block_parts + ["}"])

    content = imports + "\n\n".join(schemas.values()) + "\n" + all_block + "\n"

    out = Path(__file__).parent.parent / "iceberg" / "schemas" / "bronze.py"
    out.write_text(content)
    print(f"\nWrote {out}")


if __name__ == "__main__":
    main()
