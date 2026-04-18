"""
Silver layer Iceberg schemas.

Changes from bronze:
  - Trailing whitespace trimmed (STRING columns)
  - Derived columns added (e.g. order_year, revenue)
  - All required fields enforced (nulls rejected upstream)
"""

from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField, LongType, StringType, DecimalType, DateType,
    IntegerType,
)

ORDERS = Schema(
    NestedField(1,  "o_orderkey",      LongType(),         required=True),
    NestedField(2,  "o_custkey",       LongType(),         required=True),
    NestedField(3,  "o_orderstatus",   StringType(),       required=True),
    NestedField(4,  "o_totalprice",    DecimalType(15, 2), required=True),
    NestedField(5,  "o_orderdate",     DateType(),         required=True),
    NestedField(6,  "o_orderpriority", StringType(),       required=True),
    NestedField(7,  "o_clerk",         StringType(),       required=True),
    NestedField(8,  "o_shippriority",  IntegerType(),      required=True),
    # Derived
    NestedField(9,  "order_year",      IntegerType(),      required=True),
    NestedField(10, "order_month",     IntegerType(),      required=True),
)

LINEITEM = Schema(
    NestedField(1,  "l_orderkey",      LongType(),         required=True),
    NestedField(2,  "l_partkey",       LongType(),         required=True),
    NestedField(3,  "l_suppkey",       LongType(),         required=True),
    NestedField(4,  "l_linenumber",    IntegerType(),      required=True),
    NestedField(5,  "l_quantity",      DecimalType(15, 2), required=True),
    NestedField(6,  "l_extendedprice", DecimalType(15, 2), required=True),
    NestedField(7,  "l_discount",      DecimalType(15, 2), required=True),
    NestedField(8,  "l_tax",           DecimalType(15, 2), required=True),
    NestedField(9,  "l_returnflag",    StringType(),       required=True),
    NestedField(10, "l_linestatus",    StringType(),       required=True),
    NestedField(11, "l_shipdate",      DateType(),         required=True),
    # Derived
    NestedField(12, "revenue",         DecimalType(15, 2), required=True),
)

CUSTOMER = Schema(
    NestedField(1,  "c_custkey",    LongType(),         required=True),
    NestedField(2,  "c_name",       StringType(),       required=True),
    NestedField(3,  "c_nationkey",  LongType(),         required=True),
    NestedField(4,  "c_phone",      StringType(),       required=True),
    NestedField(5,  "c_acctbal",    DecimalType(15, 2), required=True),
    NestedField(6,  "c_mktsegment", StringType(),       required=True),
)

ALL: dict = {
    "orders":   ORDERS,
    "lineitem": LINEITEM,
    "customer": CUSTOMER,
}
