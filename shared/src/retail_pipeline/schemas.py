"""Arrow schemas for every landed dataset.

The column names and types mirror the seed CSVs in the original duckdb_dbt
project, so the dbt sources (models/bronze/_bronze__sources.yml) work unchanged.
Timestamps are kept as strings on purpose: the bronze layer is where casting
happens.
"""

from __future__ import annotations

import pyarrow as pa

SALES = pa.schema(
    [
        ("order_id", pa.string()),
        ("customer_id", pa.string()),
        ("product_id", pa.string()),
        ("order_ts", pa.string()),
        ("quantity", pa.int32()),
        ("unit_price_cents", pa.int32()),
        ("discount_cents", pa.int32()),
        ("channel", pa.string()),
        ("store_id", pa.string()),
    ]
)

GA_SESSIONS = pa.schema(
    [
        ("session_id", pa.string()),
        ("customer_id", pa.string()),
        ("session_start_ts", pa.string()),
        ("source", pa.string()),
        ("medium", pa.string()),
        ("campaign", pa.string()),
        ("device_category", pa.string()),
        ("page_views", pa.int32()),
        ("session_duration_sec", pa.int32()),
        ("converted", pa.string()),
    ]
)

INVENTORY_SNAPSHOTS = pa.schema(
    [
        ("snapshot_date", pa.string()),
        ("store_id", pa.string()),
        ("product_id", pa.string()),
        ("on_hand_units", pa.int32()),
        ("reorder_point", pa.int32()),
        ("safety_stock", pa.int32()),
    ]
)

CUSTOMERS = pa.schema(
    [
        ("customer_id", pa.string()),
        ("first_name", pa.string()),
        ("last_name", pa.string()),
        ("email", pa.string()),
        ("signup_date", pa.string()),
        ("country", pa.string()),
        ("loyalty_tier", pa.string()),
    ]
)

PRODUCTS = pa.schema(
    [
        ("product_id", pa.string()),
        ("sku", pa.string()),
        ("product_name", pa.string()),
        ("category", pa.string()),
        ("subcategory", pa.string()),
        ("list_price_cents", pa.int32()),
        ("cost_cents", pa.int32()),
        ("supplier_id", pa.string()),
        ("is_active", pa.string()),
    ]
)
