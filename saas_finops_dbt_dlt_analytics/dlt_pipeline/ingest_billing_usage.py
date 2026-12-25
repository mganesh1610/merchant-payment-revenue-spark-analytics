"""dlt-compatible ingestion & normalization runner for FinOps billing and compute usage tables."""
from __future__ import annotations

import csv
import hashlib
import sqlite3
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Tuple

from .contracts import (
    DLT_RESOURCE_CONTRACTS,
    OLIST_API_BASE_URL,
    OLIST_RAW_BASE_URL,
    ResourceContract,
)


def compute_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _download_with_retry(url: str, dest: Path, headers: Dict[str, str], max_attempts: int = 5) -> None:
    for attempt in range(max_attempts):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=30) as resp:
                dest.write_bytes(resp.read())
            return
        except urllib.error.HTTPError as exc:
            if exc.code in (429, 502, 503, 504) and attempt < max_attempts - 1:
                time.sleep(1.5 * (attempt + 1))
                continue
            raise


def ensure_verified_sources(cache_dir: Path, force: bool = False) -> Dict[str, Dict[str, Any]]:
    """Ensure all contracted Olist CSV files exist locally and match SHA-256 checksums."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    verified: Dict[str, Dict[str, Any]] = {}

    for contract in DLT_RESOURCE_CONTRACTS:
        dest = cache_dir / contract.source_file
        if force or not dest.is_file():
            try:
                _download_with_retry(
                    OLIST_RAW_BASE_URL + contract.source_file,
                    dest,
                    headers={"User-Agent": "saas-finops-dbt-dlt/1.0"},
                )
            except urllib.error.HTTPError:
                _download_with_retry(
                    OLIST_API_BASE_URL + contract.source_file,
                    dest,
                    headers={
                        "User-Agent": "saas-finops-dbt-dlt/1.0",
                        "Accept": "application/vnd.github.raw",
                    },
                )

        actual_sha = compute_sha256(dest)
        if actual_sha != contract.expected_sha256:
            raise ValueError(
                f"SHA-256 mismatch for {contract.source_file}: expected {contract.expected_sha256}, got {actual_sha}"
            )
        verified[contract.name] = {
            "file": contract.source_file,
            "path": str(dest),
            "sha256": actual_sha,
            "bytes": dest.stat().st_size,
        }

    return verified


def _clean_text(val: str | None) -> str | None:
    if val is None:
        return None
    stripped = val.strip()
    return stripped if stripped else None


def _to_cents(val: str) -> int:
    return int(round(float(val) * 100))


def _row_dlt_id(resource_name: str, pk_values: Tuple[Any, ...]) -> str:
    payload = f"{resource_name}|{'|'.join(str(v) for v in pk_values)}"
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _extract_orders(path: Path) -> Iterable[Tuple[Any, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            yield (
                r["order_id"],
                r["customer_id"],
                r["order_status"],
                _clean_text(r.get("order_purchase_timestamp")),
                _clean_text(r.get("order_approved_at")),
                _clean_text(r.get("order_delivered_carrier_date")),
                _clean_text(r.get("order_delivered_customer_date")),
                _clean_text(r.get("order_estimated_delivery_date")),
            )


def _extract_customers(path: Path) -> Iterable[Tuple[Any, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            yield (
                r["customer_id"],
                r["customer_unique_id"],
                _clean_text(r.get("customer_zip_code_prefix")),
                _clean_text(r.get("customer_city")),
                _clean_text(r.get("customer_state")),
            )


def _extract_sellers(path: Path) -> Iterable[Tuple[Any, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            yield (
                r["seller_id"],
                _clean_text(r.get("seller_zip_code_prefix")),
                _clean_text(r.get("seller_city")),
                _clean_text(r.get("seller_state")),
            )


def _extract_products(path: Path) -> Iterable[Tuple[Any, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            weight_raw = _clean_text(r.get("product_weight_g"))
            yield (
                r["product_id"],
                _clean_text(r.get("product_category_name")),
                float(weight_raw) if weight_raw is not None else None,
            )


def _extract_order_items(path: Path) -> Iterable[Tuple[Any, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            yield (
                r["order_id"],
                int(r["order_item_id"]),
                r["product_id"],
                r["seller_id"],
                _clean_text(r.get("shipping_limit_date")),
                _to_cents(r["price"]),
                _to_cents(r["freight_value"]),
            )


def _extract_order_payments(path: Path) -> Iterable[Tuple[Any, ...]]:
    with path.open("r", encoding="utf-8") as handle:
        for r in csv.DictReader(handle):
            inst_raw = _clean_text(r.get("payment_installments"))
            yield (
                r["order_id"],
                int(r["payment_sequential"]),
                _clean_text(r.get("payment_type")) or "unknown",
                int(float(inst_raw)) if inst_raw is not None else 1,
                _to_cents(r["payment_value"]),
            )


_EXTRACTORS: Dict[str, Callable[[Path], Iterable[Tuple[Any, ...]]]] = {
    "orders": _extract_orders,
    "customers": _extract_customers,
    "sellers": _extract_sellers,
    "products": _extract_products,
    "order_items": _extract_order_items,
    "order_payments": _extract_order_payments,
}


class DltFinOpsPipeline:
    """dlt-style declarative ingestion pipeline enforcing schema contracts and merge disposition."""

    def __init__(self, pipeline_name: str = "saas_finops_ingestion", dataset_name: str = "raw_finops") -> None:
        self.pipeline_name = pipeline_name
        self.dataset_name = dataset_name

    def _create_table_sql(self, contract: ResourceContract) -> str:
        col_defs = []
        for col in contract.columns:
            null_clause = "NOT NULL" if not col.nullable else ""
            col_defs.append(f"{col.name} {col.data_type} {null_clause}".strip())
        col_defs.extend(["_dlt_load_id TEXT NOT NULL", "_dlt_id TEXT NOT NULL"])
        pk_clause = f"PRIMARY KEY ({', '.join(contract.primary_key)})"
        col_defs.append(pk_clause)
        return f"CREATE TABLE IF NOT EXISTS {contract.table_name} (\n  " + ",\n  ".join(col_defs) + "\n);"

    def _merge_sql(self, contract: ResourceContract) -> str:
        col_names = [c.name for c in contract.columns] + ["_dlt_load_id", "_dlt_id"]
        placeholders = ", ".join(["?"] * len(col_names))
        pk_set = set(contract.primary_key)
        update_cols = [c for c in col_names if c not in pk_set]
        update_clause = ", ".join(f"{c} = excluded.{c}" for c in update_cols)
        conflict_cols = ", ".join(contract.primary_key)
        return (
            f"INSERT INTO {contract.table_name} ({', '.join(col_names)}) "
            f"VALUES ({placeholders}) "
            f"ON CONFLICT({conflict_cols}) DO UPDATE SET {update_clause};"
        )

    def run(self, conn: sqlite3.Connection, cache_dir: Path) -> Dict[str, Any]:
        """Verify source SHA-256 digests, validate column contracts, and merge into SQLite tables."""
        verified_sources = ensure_verified_sources(cache_dir)
        load_id = f"dlt_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}"
        inserted_at = datetime.now(timezone.utc).isoformat()

        cur = conn.cursor()
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS _dlt_loads (
                load_id TEXT PRIMARY KEY,
                pipeline_name TEXT NOT NULL,
                schema_name TEXT NOT NULL,
                status INTEGER NOT NULL,
                inserted_at TEXT NOT NULL
            );
            """
        )

        resource_stats: Dict[str, Dict[str, Any]] = {}
        total_rows = 0
        max_order_ts = ""

        for contract in DLT_RESOURCE_CONTRACTS:
            cur.execute(self._create_table_sql(contract))
            source_path = Path(verified_sources[contract.name]["path"])
            extractor = _EXTRACTORS[contract.name]

            col_index = {c.name: idx for idx, c in enumerate(contract.columns)}
            pk_indices = [col_index[pk] for pk in contract.primary_key]
            non_null_indices = [idx for idx, c in enumerate(contract.columns) if not c.nullable]

            batch: List[Tuple[Any, ...]] = []
            seen_pks: set[Tuple[Any, ...]] = set()
            duplicate_pk_count = 0

            for raw_tuple in extractor(source_path):
                for nn_idx in non_null_indices:
                    if raw_tuple[nn_idx] is None or raw_tuple[nn_idx] == "":
                        raise ValueError(
                            f"Contract violation in {contract.name}: NULL/empty non-nullable column {contract.columns[nn_idx].name}"
                        )
                pk_tuple = tuple(raw_tuple[i] for i in pk_indices)
                if pk_tuple in seen_pks:
                    duplicate_pk_count += 1
                seen_pks.add(pk_tuple)

                if contract.name == "orders" and raw_tuple[3]:
                    if raw_tuple[3] > max_order_ts:
                        max_order_ts = raw_tuple[3]

                dlt_id = _row_dlt_id(contract.name, pk_tuple)
                batch.append((*raw_tuple, load_id, dlt_id))

            cur.executemany(self._merge_sql(contract), batch)
            total_rows += len(batch)
            resource_stats[contract.name] = {
                "table_name": contract.table_name,
                "write_disposition": contract.write_disposition,
                "rows_loaded": len(batch),
                "duplicate_pks_detected": duplicate_pk_count,
                "sha256": verified_sources[contract.name]["sha256"],
            }

        cur.execute(
            "INSERT OR REPLACE INTO _dlt_loads (load_id, pipeline_name, schema_name, status, inserted_at) VALUES (?, ?, ?, ?, ?)",
            (load_id, self.pipeline_name, self.dataset_name, 0, inserted_at),
        )
        conn.commit()

        return {
            "pipeline_name": self.pipeline_name,
            "dataset_name": self.dataset_name,
            "dlt_load_id": load_id,
            "inserted_at_utc": inserted_at,
            "incremental_watermark_max_order_ts": max_order_ts,
            "total_rows_loaded": total_rows,
            "contracts_validated": len(DLT_RESOURCE_CONTRACTS),
            "resources": resource_stats,
        }
