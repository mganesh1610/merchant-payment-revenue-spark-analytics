"""Explicit dlt-style resource schema contracts and SHA-256 source integrity definitions."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Tuple


OLIST_RAW_BASE_URL = "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets/"
OLIST_API_BASE_URL = "https://api.github.com/repos/olist/work-at-olist-data/contents/datasets/"


@dataclass(frozen=True)
class ColumnContract:
    name: str
    data_type: str
    nullable: bool = True
    primary_key: bool = False


@dataclass(frozen=True)
class ResourceContract:
    name: str
    table_name: str
    source_file: str
    expected_sha256: str
    write_disposition: str
    primary_key: Tuple[str, ...]
    columns: Tuple[ColumnContract, ...]


DLT_RESOURCE_CONTRACTS: Tuple[ResourceContract, ...] = (
    ResourceContract(
        name="orders",
        table_name="raw_finops__orders",
        source_file="olist_orders_dataset.csv",
        expected_sha256="8df58ef3d2d7e9944010f7beecd9b75367f5588ec6e3c91cec19ae3345ef9ecf",
        write_disposition="merge",
        primary_key=("order_id",),
        columns=(
            ColumnContract("order_id", "TEXT", nullable=False, primary_key=True),
            ColumnContract("customer_id", "TEXT", nullable=False),
            ColumnContract("order_status", "TEXT", nullable=False),
            ColumnContract("order_purchase_timestamp", "TEXT", nullable=True),
            ColumnContract("order_approved_at", "TEXT", nullable=True),
            ColumnContract("order_delivered_carrier_date", "TEXT", nullable=True),
            ColumnContract("order_delivered_customer_date", "TEXT", nullable=True),
            ColumnContract("order_estimated_delivery_date", "TEXT", nullable=True),
        ),
    ),
    ResourceContract(
        name="customers",
        table_name="raw_finops__customers",
        source_file="olist_customers_dataset.csv",
        expected_sha256="c26c17f59f3027a6a0dbeb8f1fa373c38f3323ecc84f225a8f4820e5bb288df8",
        write_disposition="merge",
        primary_key=("customer_id",),
        columns=(
            ColumnContract("customer_id", "TEXT", nullable=False, primary_key=True),
            ColumnContract("customer_unique_id", "TEXT", nullable=False),
            ColumnContract("customer_zip_code_prefix", "TEXT", nullable=True),
            ColumnContract("customer_city", "TEXT", nullable=True),
            ColumnContract("customer_state", "TEXT", nullable=True),
        ),
    ),
    ResourceContract(
        name="sellers",
        table_name="raw_finops__sellers",
        source_file="olist_sellers_dataset.csv",
        expected_sha256="31eb9bd50d684526a78f2389413ce61841e97692de7b828fe7d956b534586312",
        write_disposition="merge",
        primary_key=("seller_id",),
        columns=(
            ColumnContract("seller_id", "TEXT", nullable=False, primary_key=True),
            ColumnContract("seller_zip_code_prefix", "TEXT", nullable=True),
            ColumnContract("seller_city", "TEXT", nullable=True),
            ColumnContract("seller_state", "TEXT", nullable=True),
        ),
    ),
    ResourceContract(
        name="products",
        table_name="raw_finops__products",
        source_file="olist_products_dataset.csv",
        expected_sha256="3e6569628a17fbc75fd206ee357b59e20364b9afa90f5b6cd5b4d624c58aa9cc",
        write_disposition="merge",
        primary_key=("product_id",),
        columns=(
            ColumnContract("product_id", "TEXT", nullable=False, primary_key=True),
            ColumnContract("product_category_name", "TEXT", nullable=True),
            ColumnContract("product_weight_g", "REAL", nullable=True),
        ),
    ),
    ResourceContract(
        name="order_items",
        table_name="raw_finops__order_items",
        source_file="olist_order_items_dataset.csv",
        expected_sha256="4f6abdbbc94036d0df4a76fa0520c072e31a40119d70f7f370fba1e2285d2bcb",
        write_disposition="merge",
        primary_key=("order_id", "order_item_id"),
        columns=(
            ColumnContract("order_id", "TEXT", nullable=False, primary_key=True),
            ColumnContract("order_item_id", "INTEGER", nullable=False, primary_key=True),
            ColumnContract("product_id", "TEXT", nullable=False),
            ColumnContract("seller_id", "TEXT", nullable=False),
            ColumnContract("shipping_limit_date", "TEXT", nullable=True),
            ColumnContract("price_cents", "INTEGER", nullable=False),
            ColumnContract("freight_cents", "INTEGER", nullable=False),
        ),
    ),
    ResourceContract(
        name="order_payments",
        table_name="raw_finops__order_payments",
        source_file="olist_order_payments_dataset.csv",
        expected_sha256="61674868ed7b872aac3dcd95bf774448a88f6426b183f21be55f75af021ffdec",
        write_disposition="merge",
        primary_key=("order_id", "payment_sequential"),
        columns=(
            ColumnContract("order_id", "TEXT", nullable=False, primary_key=True),
            ColumnContract("payment_sequential", "INTEGER", nullable=False, primary_key=True),
            ColumnContract("payment_type", "TEXT", nullable=False),
            ColumnContract("payment_installments", "INTEGER", nullable=False),
            ColumnContract("payment_cents", "INTEGER", nullable=False),
        ),
    ),
)
