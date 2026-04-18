"""
Gold layer Iceberg schemas — dimensional model (star schema).

Tables:
  fact_orders    — order-level facts, FK to all dims
  fact_lineitem  — line-item facts
  dim_customer   — customer dimension (SCD1)
  dim_part       — part dimension
  dim_supplier   — supplier dimension
  dim_date       — date dimension (derived from order/ship dates)
"""

from pyiceberg.schema import Schema
from pyiceberg.types import (
    NestedField, LongType, StringType, DecimalType, DateType,
    IntegerType,
)

FACT_ORDERS = Schema(
    NestedField(1,  "order_sk",         LongType(),         required=True),
    NestedField(2,  "o_orderkey",       LongType(),         required=True),
    NestedField(3,  "customer_sk",      LongType(),         required=True),
    NestedField(4,  "date_sk",          IntegerType(),      required=True),
    NestedField(5,  "o_orderstatus",    StringType(),       required=True),
    NestedField(6,  "o_totalprice",     DecimalType(15, 2), required=True),
    NestedField(7,  "o_orderpriority",  StringType(),       required=True),
    NestedField(8,  "o_shippriority",   IntegerType(),      required=True),
    NestedField(9,  "lineitem_count",   IntegerType(),      required=True),
)

FACT_LINEITEM = Schema(
    NestedField(1,  "lineitem_sk",      LongType(),         required=True),
    NestedField(2,  "l_orderkey",       LongType(),         required=True),
    NestedField(3,  "l_linenumber",     IntegerType(),      required=True),
    NestedField(4,  "part_sk",          LongType(),         required=True),
    NestedField(5,  "supplier_sk",      LongType(),         required=True),
    NestedField(6,  "ship_date_sk",     IntegerType(),      required=True),
    NestedField(7,  "l_quantity",       DecimalType(15, 2), required=True),
    NestedField(8,  "l_extendedprice",  DecimalType(15, 2), required=True),
    NestedField(9,  "l_discount",       DecimalType(15, 2), required=True),
    NestedField(10, "l_tax",            DecimalType(15, 2), required=True),
    NestedField(11, "revenue",          DecimalType(15, 2), required=True),
    NestedField(12, "l_returnflag",     StringType(),       required=True),
    NestedField(13, "l_linestatus",     StringType(),       required=True),
)

DIM_CUSTOMER = Schema(
    NestedField(1,  "customer_sk",  LongType(),         required=True),
    NestedField(2,  "c_custkey",    LongType(),         required=True),
    NestedField(3,  "c_name",       StringType(),       required=True),
    NestedField(4,  "c_mktsegment", StringType(),       required=True),
    NestedField(5,  "c_nationkey",  LongType(),         required=True),
    NestedField(6,  "c_acctbal",    DecimalType(15, 2), required=True),
)

DIM_PART = Schema(
    NestedField(1,  "part_sk",      LongType(),    required=True),
    NestedField(2,  "p_partkey",    LongType(),    required=True),
    NestedField(3,  "p_name",       StringType(),  required=True),
    NestedField(4,  "p_brand",      StringType(),  required=True),
    NestedField(5,  "p_type",       StringType(),  required=True),
    NestedField(6,  "p_size",       IntegerType(), required=True),
    NestedField(7,  "p_mfgr",       StringType(),  required=True),
)

DIM_SUPPLIER = Schema(
    NestedField(1, "supplier_sk",  LongType(),         required=True),
    NestedField(2, "s_suppkey",    LongType(),         required=True),
    NestedField(3, "s_name",       StringType(),       required=True),
    NestedField(4, "s_nationkey",  LongType(),         required=True),
    NestedField(5, "s_acctbal",    DecimalType(15, 2), required=True),
)

DIM_DATE = Schema(
    NestedField(1, "date_sk",       IntegerType(), required=True),  # YYYYMMDD int
    NestedField(2, "full_date",     DateType(),    required=True),
    NestedField(3, "year",          IntegerType(), required=True),
    NestedField(4, "month",         IntegerType(), required=True),
    NestedField(5, "day",           IntegerType(), required=True),
    NestedField(6, "quarter",       IntegerType(), required=True),
    NestedField(7, "day_of_week",   IntegerType(), required=True),
    NestedField(8, "is_weekend",    StringType(),  required=True),
)

ALL: dict = {
    "fact_orders":   FACT_ORDERS,
    "fact_lineitem": FACT_LINEITEM,
    "dim_customer":  DIM_CUSTOMER,
    "dim_part":      DIM_PART,
    "dim_supplier":  DIM_SUPPLIER,
    "dim_date":      DIM_DATE,
}
