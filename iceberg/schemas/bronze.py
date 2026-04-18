"""
Bronze layer Iceberg schemas — auto-generated from DuckDB TPC-H Arrow output.
Run scripts/generate_bronze_schemas.py to regenerate after DuckDB version changes.
All fields optional to match DuckDB's nullable Arrow inference.
"""

from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField, LongType, StringType, DecimalType, DateType,
)

ORDERS = Schema(
    NestedField(1,  "o_orderkey",      LongType(),         required=False),
    NestedField(2,  "o_custkey",       LongType(),         required=False),
    NestedField(3,  "o_orderstatus",   StringType(),       required=False),
    NestedField(4,  "o_totalprice",    DecimalType(15, 2), required=False),
    NestedField(5,  "o_orderdate",     DateType(),         required=False),
    NestedField(6,  "o_orderpriority", StringType(),       required=False),
    NestedField(7,  "o_clerk",         StringType(),       required=False),
    NestedField(8,  "o_shippriority",  LongType(),         required=False),
    NestedField(9,  "o_comment",       StringType(),       required=False),
)

LINEITEM = Schema(
    NestedField(1,  "l_orderkey",      LongType(),         required=False),
    NestedField(2,  "l_partkey",       LongType(),         required=False),
    NestedField(3,  "l_suppkey",       LongType(),         required=False),
    NestedField(4,  "l_linenumber",    LongType(),         required=False),
    NestedField(5,  "l_quantity",      DecimalType(15, 2), required=False),
    NestedField(6,  "l_extendedprice", DecimalType(15, 2), required=False),
    NestedField(7,  "l_discount",      DecimalType(15, 2), required=False),
    NestedField(8,  "l_tax",           DecimalType(15, 2), required=False),
    NestedField(9,  "l_returnflag",    StringType(),       required=False),
    NestedField(10, "l_linestatus",    StringType(),       required=False),
    NestedField(11, "l_shipdate",      DateType(),         required=False),
    NestedField(12, "l_commitdate",    DateType(),         required=False),
    NestedField(13, "l_receiptdate",   DateType(),         required=False),
    NestedField(14, "l_shipinstruct",  StringType(),       required=False),
    NestedField(15, "l_shipmode",      StringType(),       required=False),
    NestedField(16, "l_comment",       StringType(),       required=False),
)

CUSTOMER = Schema(
    NestedField(1, "c_custkey",    LongType(),         required=False),
    NestedField(2, "c_name",       StringType(),       required=False),
    NestedField(3, "c_address",    StringType(),       required=False),
    NestedField(4, "c_nationkey",  LongType(),         required=False),
    NestedField(5, "c_phone",      StringType(),       required=False),
    NestedField(6, "c_acctbal",    DecimalType(15, 2), required=False),
    NestedField(7, "c_mktsegment", StringType(),       required=False),
    NestedField(8, "c_comment",    StringType(),       required=False),
)

PART = Schema(
    NestedField(1, "p_partkey",     LongType(),         required=False),
    NestedField(2, "p_name",        StringType(),       required=False),
    NestedField(3, "p_mfgr",        StringType(),       required=False),
    NestedField(4, "p_brand",       StringType(),       required=False),
    NestedField(5, "p_type",        StringType(),       required=False),
    NestedField(6, "p_size",        LongType(),         required=False),
    NestedField(7, "p_container",   StringType(),       required=False),
    NestedField(8, "p_retailprice", DecimalType(15, 2), required=False),
    NestedField(9, "p_comment",     StringType(),       required=False),
)

SUPPLIER = Schema(
    NestedField(1, "s_suppkey",   LongType(),         required=False),
    NestedField(2, "s_name",      StringType(),       required=False),
    NestedField(3, "s_address",   StringType(),       required=False),
    NestedField(4, "s_nationkey", LongType(),         required=False),
    NestedField(5, "s_phone",     StringType(),       required=False),
    NestedField(6, "s_acctbal",   DecimalType(15, 2), required=False),
    NestedField(7, "s_comment",   StringType(),       required=False),
)

NATION = Schema(
    NestedField(1, "n_nationkey", LongType(),   required=False),
    NestedField(2, "n_name",      StringType(), required=False),
    NestedField(3, "n_regionkey", LongType(),   required=False),
    NestedField(4, "n_comment",   StringType(), required=False),
)

REGION = Schema(
    NestedField(1, "r_regionkey", LongType(),   required=False),
    NestedField(2, "r_name",      StringType(), required=False),
    NestedField(3, "r_comment",   StringType(), required=False),
)

PARTSUPP = Schema(
    NestedField(1, "ps_partkey",    LongType(),         required=False),
    NestedField(2, "ps_suppkey",    LongType(),         required=False),
    NestedField(3, "ps_availqty",   LongType(),         required=False),
    NestedField(4, "ps_supplycost", DecimalType(15, 2), required=False),
    NestedField(5, "ps_comment",    StringType(),       required=False),
)

# Map table name → schema
ALL: dict = {
    "orders":   ORDERS,
    "lineitem": LINEITEM,
    "customer": CUSTOMER,
    "part":     PART,
    "supplier": SUPPLIER,
    "nation":   NATION,
    "region":   REGION,
    "partsupp": PARTSUPP,
}
