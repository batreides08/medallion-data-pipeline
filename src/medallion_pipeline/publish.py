"""All-or-nothing publishing of the candidate lake across tables.

Delta commits each table atomically, but a run publishes about a dozen tables, one commit each. A
crash halfway would leave the live lake with some tables from the new run and some from the old
one: Gold could describe Silver rows that are not published, and the quality gate never saw that
mix.

Before the first table is replaced, :func:`publish_candidate` writes a journal
(``state/publish_journal.json``) with the live version of every table it is about to change. The
journal is removed only after the last table is committed. If it is still there, the publish did
not finish, and :func:`recover_publish` restores every listed table to the version it had before,
using Delta ``RESTORE``. A restore is itself a new commit, so the versions of the interrupted
publish stay readable for inspection.
"""

import json
import logging
import shutil
from dataclasses import dataclass
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from medallion_pipeline.config import LakePaths
from medallion_pipeline.tables import copy_table, is_table

logger = logging.getLogger(__name__)

JOURNAL_NAME = "publish_journal.json"
_LAYERS = ("silver", "quarantine", "gold")


@dataclass(frozen=True)
class RolledBackTable:
    """One live table that :func:`recover_publish` put back to its pre-publish state."""

    table: str
    restored_to: int | None  # None: the table did not exist before, so it was removed


def journal_path(paths: LakePaths) -> Path:
    return paths.state / JOURNAL_NAME


def latest_version(spark: SparkSession, table: Path) -> int | None:
    """Newest committed version of the Delta table at ``table``, or None if there is none."""
    if not is_table(table):
        return None
    (row,) = DeltaTable.forPath(spark, table.as_posix()).history(1).select("version").collect()
    return int(row["version"])


def candidate_tables(candidate: LakePaths) -> list[str]:
    """Tables built in the candidate lake, as ``layer/name``, in publishing order."""
    tables: list[str] = []
    for layer in _LAYERS:
        root = candidate.root / layer
        if root.is_dir():
            tables += [f"{layer}/{p.name}" for p in sorted(root.iterdir()) if p.is_dir()]
    return tables


def _write_journal(paths: LakePaths, batch_id: str, versions: dict[str, int | None]) -> None:
    path = journal_path(paths)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(
        json.dumps({"batch_id": batch_id, "tables": versions}, indent=2), encoding="utf-8"
    )
    # A rename is atomic, so a crash never leaves a journal that is half written.
    tmp.replace(path)


def read_journal(paths: LakePaths) -> dict | None:
    path = journal_path(paths)
    if not path.exists():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def recover_publish(spark: SparkSession, paths: LakePaths) -> list[RolledBackTable]:
    """Undo a publish that did not finish. Does nothing when no journal is left.

    Every table in the journal whose live version differs from the recorded one is restored to
    it. A table that did not exist before the publish is removed. The journal is deleted last, so
    a crash during recovery is repaired by the next call (a table already restored is restored
    again, which adds a commit but does not change its data).
    """
    journal = read_journal(paths)
    if journal is None:
        return []
    logger.warning(
        "Publish of batch %s did not finish; rolling the live tables back", journal["batch_id"]
    )
    rolled_back: list[RolledBackTable] = []
    for name, before in journal["tables"].items():
        live = paths.root / name
        if before is None:
            # Also clears files of a first write that crashed before its first commit.
            if not live.exists():
                continue
            shutil.rmtree(live)
        elif latest_version(spark, live) == before:
            continue
        else:
            DeltaTable.forPath(spark, live.as_posix()).restoreToVersion(before)
        logger.warning("Rolled back %s to %s", name, "absent" if before is None else before)
        rolled_back.append(RolledBackTable(name, before))
    journal_path(paths).unlink()
    return rolled_back


def publish_candidate(spark: SparkSession, paths: LakePaths, batch_id: str) -> list[str]:
    """Copy every candidate table over its live table, all or nothing.

    A journal left by an earlier attempt is recovered first, so a retried publish starts from the
    last complete state instead of recording half-published versions as the ones to go back to.
    Returns the published tables as ``layer/name``.
    """
    recover_publish(spark, paths)
    tables = candidate_tables(paths.candidate)
    _write_journal(paths, batch_id, {t: latest_version(spark, paths.root / t) for t in tables})
    for table in tables:
        copy_table(spark, paths.candidate.root / table, paths.root / table)
    journal_path(paths).unlink()
    return tables
