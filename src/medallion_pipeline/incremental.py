"""Incremental Silver loading driven by a watermark of processed Bronze batches.

The watermark is a small JSON file listing the batches already merged into Silver. A run cleans
only the Bronze batches missing from it and merges them into the existing Silver tables, so cost
follows the size of the delivery instead of the size of the history.

Merge rules mirror a full rebuild: the newest ``updated_at`` wins for customers and products (so a
late, older record never overwrites a newer one), the newest ingestion wins for orders, and the
lines of a re-delivered order replace its previous lines. An order whose newest version has no
valid line leaves Silver for quarantine.

Late-arriving dimensions are handled too: an order quarantined earlier because its customer was
unknown, or because one of its lines named an unknown product, is re-evaluated from Bronze once
that customer or product has arrived, as a full rebuild would do.

Replays are handled the same way: when a batch merged before is delivered again, a record the
replay no longer contains falls back to its newest version from another batch or leaves Silver,
and the orders that depended on a customer or product that left are re-evaluated.
"""

import json
from collections.abc import Callable
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from medallion_pipeline.config import ENTITIES, LakePaths
from medallion_pipeline.silver import (
    REJECTION_REASONS,
    SilverTables,
    Split,
    clean_order_items,
    clean_orders,
    keep_latest,
    split_orders_without_valid_items,
    validate_customers,
    validate_products,
)
from medallion_pipeline.tables import read_table

WATERMARK_FILE = "watermark.json"


def watermark_path(paths: LakePaths) -> Path:
    return paths.state / WATERMARK_FILE


def read_watermark(paths: LakePaths) -> set[str]:
    """Batches already merged into Silver; empty when no incremental state exists."""
    path = watermark_path(paths)
    if not path.exists():
        return set()
    return set(json.loads(path.read_text(encoding="utf-8"))["processed_batches"])


def write_watermark(paths: LakePaths, batches: set[str]) -> None:
    path = watermark_path(paths)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"processed_batches": sorted(batches)}, indent=2), encoding="utf-8")
    tmp.replace(path)  # atomic, so a crash never leaves a half-written watermark


def bronze_batches(bronze: dict[str, DataFrame]) -> set[str]:
    batches: set[str] = set()
    for df in bronze.values():
        batches |= {row["_batch_id"] for row in df.select("_batch_id").distinct().collect()}
    return batches


def read_silver(spark: SparkSession, paths: LakePaths) -> SilverTables:
    return SilverTables(
        **{name: read_table(spark, paths.silver / name) for name in ENTITIES},
        quarantine={name: read_table(spark, paths.quarantine / name) for name in ENTITIES},
    )


def late_arriving_orders(
    quarantine: dict[str, DataFrame], customers: DataFrame, products: DataFrame
) -> DataFrame:
    """Order IDs whose quarantine may be stale because a missing dimension row has arrived.

    These are orders quarantined for ``known_customer`` whose customer is now in Silver, and
    orders with a line quarantined for ``known_product`` whose product is now in Silver.
    """
    by_customer = (
        quarantine["orders"]
        .filter(F.array_contains(REJECTION_REASONS, "known_customer"))
        .join(customers.select("customer_id"), "customer_id", "left_semi")
        .select("order_id")
    )
    by_product = (
        quarantine["order_items"]
        .filter(F.array_contains(REJECTION_REASONS, "known_product"))
        .join(products.select("product_id"), "product_id", "left_semi")
        .select("order_id")
    )
    return by_customer.unionByName(by_product).filter(F.col("order_id").isNotNull()).distinct()


def _versions_from_other_batches(
    bronze: DataFrame, key: str, keys: DataFrame, new_batches: set[str]
) -> DataFrame:
    """Bronze rows of ``keys`` delivered outside ``new_batches`` (those are cleaned anyway)."""
    return bronze.filter(~F.col("_batch_id").isin(*new_batches)).join(
        keys, F.trim(bronze[key]) == keys[key], "left_semi"
    )


def _merge_dimension(
    existing: DataFrame,
    bronze: DataFrame,
    new_batches: set[str],
    key: str,
    validate: Callable[[DataFrame], Split],
) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Merge one dimension; returns its Silver rows, new rejected rows and keys that vanished.

    A key whose Silver row came from a replayed batch may be missing from the replay, so that
    row is dropped and every version of the key delivered in other batches competes again with
    the new rows, as in a full rebuild. Only the valid rows of those other batches are used:
    their rejected rows are already in quarantine.
    """
    replayed = existing.filter(F.col("_batch_id").isin(*new_batches))
    replayed_keys = replayed.select(key).distinct()
    new = validate(bronze.filter(F.col("_batch_id").isin(*new_batches)))
    refill = validate(_versions_from_other_batches(bronze, key, replayed_keys, new_batches)).valid
    merged = keep_latest(
        existing.join(replayed_keys, key, "left_anti").unionByName(new.valid).unionByName(refill),
        key,
        F.col("updated_at").desc(),
        F.col("_ingested_at").desc(),
    )
    vanished = replayed_keys.join(merged.select(key), key, "left_anti")
    return merged, new.rejected, vanished


def orders_to_reevaluate(
    existing: SilverTables,
    customers: DataFrame,
    products: DataFrame,
    vanished_customers: DataFrame,
    vanished_products: DataFrame,
    new_batches: set[str],
) -> DataFrame:
    """Order IDs whose Silver or quarantine outcome may change beyond the new rows themselves.

    - Late-arriving dimensions (:func:`late_arriving_orders`).
    - Orders with a Silver or quarantine row from a replayed batch: the replay may no longer
      contain them, so an older version, or none, must win as in a full rebuild.
    - Orders that point to a customer, or have a line that points to a product, which left Silver
      because the replay of its batch no longer contains it.
    """
    replayed = F.col("_batch_id").isin(*new_batches)
    candidates = [
        late_arriving_orders(existing.quarantine, customers, products),
        existing.orders.filter(replayed).select("order_id"),
        existing.quarantine["orders"].filter(replayed).select("order_id"),
        existing.orders.join(vanished_customers, "customer_id", "left_semi").select("order_id"),
        existing.order_items.join(vanished_products, "product_id", "left_semi").select("order_id"),
    ]
    ids = reduce(DataFrame.unionByName, candidates)
    return ids.filter(F.col("order_id").isNotNull()).distinct()


def merge_silver(
    existing: SilverTables, bronze: dict[str, DataFrame], new_batches: set[str]
) -> SilverTables:
    """Clean the Bronze rows of ``new_batches`` and merge them into ``existing``.

    ``new_batches`` may include batches merged before (a replay). Their earlier rows are then
    replaced by the replay, and a record the replay no longer contains falls back to its newest
    version in other batches, or leaves Silver, exactly as a full rebuild would decide.
    """
    delta = {name: df.filter(F.col("_batch_id").isin(*new_batches)) for name, df in bronze.items()}

    customers, customers_rejected, vanished_customers = _merge_dimension(
        existing.customers, bronze["customers"], new_batches, "customer_id", validate_customers
    )
    products, products_rejected, vanished_products = _merge_dimension(
        existing.products, bronze["products"], new_batches, "product_id", validate_products
    )

    # The merged dimensions and the order IDs to re-evaluate feed every join below. Each use would
    # copy their whole lineage into the plan, so they are materialized once: the plans of the
    # merged orders stay close to a plain merge instead of growing several times larger.
    customers, products = customers.localCheckpoint(), products.localCheckpoint()

    # Every Bronze version of an order to re-evaluate is cleaned again, so the newest one wins
    # exactly as in a full rebuild. Their earlier Silver rows and quarantine rows are replaced.
    reevaluate = orders_to_reevaluate(
        existing, customers, products, vanished_customers, vanished_products, new_batches
    ).localCheckpoint()
    reevaluate_bronze = _versions_from_other_batches(
        bronze["orders"], "order_id", reevaluate, new_batches
    )

    orders_new = clean_orders(delta["orders"].unionByName(reevaluate_bronze), customers)
    items_new = clean_order_items(orders_new.valid, products)
    emptied_new = split_orders_without_valid_items(orders_new.valid, items_new.valid).rejected
    # An emptied order still competes for "newest version" like a full rebuild does: when it
    # wins, the order leaves Silver instead of falling back to an older version.
    orders = keep_latest(
        existing.orders.join(reevaluate, "order_id", "left_anti").unionByName(
            orders_new.valid.drop("items")
        ),
        "order_id",
        F.col("_ingested_at").desc(),
    ).join(
        emptied_new.select("order_id", "_batch_id", "_ingested_at"),
        ["order_id", "_batch_id", "_ingested_at"],
        "left_anti",
    )
    redelivered = orders_new.valid.select("order_id").distinct()
    items = (
        existing.order_items.join(redelivered, "order_id", "left_anti")
        .join(reevaluate, "order_id", "left_anti")
        .unionByName(items_new.valid)
    )

    rejected_new = {
        "customers": customers_rejected,
        "products": products_rejected,
        "orders": orders_new.rejected.unionByName(emptied_new, allowMissingColumns=True),
        "order_items": items_new.rejected,
    }
    # Replaying a batch must not duplicate its quarantined rows, and the old quarantine rows of
    # a re-evaluated order are replaced by the outcome of its new evaluation.
    kept = {
        name: existing.quarantine[name].filter(~F.col("_batch_id").isin(*new_batches))
        for name in ENTITIES
    }
    for name in ("orders", "order_items"):
        kept[name] = kept[name].join(reevaluate, "order_id", "left_anti")
    quarantine = {name: kept[name].unionByName(rejected_new[name]) for name in ENTITIES}
    return SilverTables(
        customers=customers,
        products=products,
        orders=orders,
        order_items=items,
        quarantine=quarantine,
    )
