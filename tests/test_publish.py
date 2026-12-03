import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from medallion_pipeline import pipeline, publish
from medallion_pipeline.cli import main
from medallion_pipeline.config import LakePaths
from medallion_pipeline.data_generator import ExpectedCounts, generate_raw_data
from medallion_pipeline.incremental import read_watermark
from medallion_pipeline.orchestrator import RetryPolicy
from medallion_pipeline.publish import (
    RolledBackTable,
    candidate_tables,
    journal_path,
    latest_version,
    publish_candidate,
    read_journal,
    recover_publish,
)
from medallion_pipeline.tables import read_table, table_versions, write_table

pytestmark = pytest.mark.parquet_io

TABLES = ("silver/customers", "quarantine/customers", "gold/daily_revenue")


def _write(spark: SparkSession, path: Path, label: str) -> None:
    write_table(spark.createDataFrame([(1, label)], "id int, label string"), path)


def _labels(spark: SparkSession, paths: LakePaths) -> dict[str, str]:
    return {t: read_table(spark, paths.root / t).first()["label"] for t in TABLES}


@pytest.fixture
def lake_with_candidate(spark: SparkSession, tmp_path: Path) -> LakePaths:
    """Live tables holding ``old`` (version 0) and a candidate lake holding ``new``."""
    paths = LakePaths(tmp_path)
    for table in TABLES:
        _write(spark, paths.root / table, "old")
        _write(spark, paths.candidate.root / table, "new")
    return paths


def _fail_on_call(monkeypatch: pytest.MonkeyPatch, failing_call: int) -> None:
    real_copy = publish.copy_table
    calls = 0

    def flaky_copy(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == failing_call:
            raise OSError("disk full")
        return real_copy(*args, **kwargs)

    monkeypatch.setattr(publish, "copy_table", flaky_copy)


def test_candidate_tables_lists_every_layer_in_order(lake_with_candidate: LakePaths) -> None:
    assert candidate_tables(lake_with_candidate.candidate) == [
        "silver/customers",
        "quarantine/customers",
        "gold/daily_revenue",
    ]


def test_latest_version_of_a_missing_table_is_none(spark: SparkSession, tmp_path: Path) -> None:
    assert latest_version(spark, tmp_path / "nothing") is None


def test_complete_publish_replaces_every_table_and_removes_the_journal(
    spark: SparkSession, lake_with_candidate: LakePaths
) -> None:
    paths = lake_with_candidate
    assert publish_candidate(spark, paths, "batch-2") == list(TABLES)
    assert _labels(spark, paths) == dict.fromkeys(TABLES, "new")
    assert not journal_path(paths).exists()


def test_interrupted_publish_leaves_a_journal_and_is_rolled_back(
    spark: SparkSession, lake_with_candidate: LakePaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = lake_with_candidate
    _fail_on_call(monkeypatch, 3)

    with pytest.raises(OSError, match="disk full"):
        publish_candidate(spark, paths, "batch-2")

    # The crash left a mix: two tables from the new run, one from the old.
    assert _labels(spark, paths) == {
        "silver/customers": "new",
        "quarantine/customers": "new",
        "gold/daily_revenue": "old",
    }
    assert read_journal(paths) == {"batch_id": "batch-2", "tables": dict.fromkeys(TABLES, 0)}

    rolled_back = recover_publish(spark, paths)

    assert rolled_back == [
        RolledBackTable("silver/customers", 0),
        RolledBackTable("quarantine/customers", 0),
    ]
    assert _labels(spark, paths) == dict.fromkeys(TABLES, "old")
    assert not journal_path(paths).exists()
    # The restore is a new commit; the interrupted version stays readable for inspection.
    path = paths.root / "silver/customers"
    assert table_versions(spark, path) == [0, 1, 2]
    assert read_table(spark, path, version=1).first()["label"] == "new"


def test_a_table_created_by_an_interrupted_publish_is_removed(
    spark: SparkSession, lake_with_candidate: LakePaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = lake_with_candidate
    _write(spark, paths.candidate.root / "gold/brand_new", "new")
    _fail_on_call(monkeypatch, 4)  # gold/brand_new is published, gold/daily_revenue fails

    with pytest.raises(OSError):
        publish_candidate(spark, paths, "batch-2")
    assert (paths.gold / "brand_new").is_dir()

    assert RolledBackTable("gold/brand_new", None) in recover_publish(spark, paths)
    assert not (paths.gold / "brand_new").exists()


def test_retried_publish_records_the_versions_from_before_the_first_attempt(
    spark: SparkSession, lake_with_candidate: LakePaths, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = lake_with_candidate
    _fail_on_call(monkeypatch, 2)
    with pytest.raises(OSError):
        publish_candidate(spark, paths, "batch-2")

    real_write_journal = publish._write_journal
    recorded: list[dict] = []

    def spy(paths_, batch_id, versions):
        recorded.append(dict(versions))
        real_write_journal(paths_, batch_id, versions)

    monkeypatch.setattr(publish, "_write_journal", spy)
    publish_candidate(spark, paths, "batch-2")

    # silver/customers was at version 1 after the failed attempt and restored to 0 (version 2),
    # so the retry records 2: the state it can safely go back to, which holds the old data.
    assert recorded == [{"silver/customers": 2, "quarantine/customers": 0, "gold/daily_revenue": 0}]
    assert read_table(spark, paths.silver / "customers", version=2).first()["label"] == "old"
    assert _labels(spark, paths) == dict.fromkeys(TABLES, "new")
    assert not journal_path(paths).exists()


def test_recover_without_a_journal_does_nothing(spark: SparkSession, tmp_path: Path) -> None:
    assert recover_publish(spark, LakePaths(tmp_path)) == []


def test_cli_recover_without_a_journal_needs_no_spark(tmp_path: Path) -> None:
    assert main(["recover", "--data-dir", str(tmp_path)]) == 0


def test_cli_recover_rolls_back_an_interrupted_publish(
    spark: SparkSession,
    lake_with_candidate: LakePaths,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths = lake_with_candidate
    _fail_on_call(monkeypatch, 2)
    with pytest.raises(OSError):
        publish_candidate(spark, paths, "batch-2")
    monkeypatch.setattr("medallion_pipeline.cli.create_spark_session", lambda: spark)
    monkeypatch.setattr(spark, "stop", lambda: None)

    assert main(["recover", "--data-dir", str(paths.root)]) == 0

    assert _labels(spark, paths) == dict.fromkeys(TABLES, "old")
    assert not journal_path(paths).exists()


@pytest.fixture
def fresh_lake(tmp_path: Path) -> tuple[LakePaths, ExpectedCounts]:
    paths = LakePaths(tmp_path)
    return paths, generate_raw_data(paths.raw)


def test_next_run_rolls_back_a_crashed_publish_before_reading_the_lake(
    spark: SparkSession,
    fresh_lake: tuple[LakePaths, ExpectedCounts],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, _ = fresh_lake
    pipeline.run_pipeline(spark, paths, "batch-1")
    published = {t: latest_version(spark, paths.root / t) for t in candidate_tables_of(paths)}

    _fail_on_call(monkeypatch, 4)
    with pytest.raises(OSError):
        pipeline.run_pipeline(spark, paths, "batch-2", incremental=True)
    assert read_journal(paths)["tables"] == published
    assert read_watermark(paths) == {"batch-1"}
    monkeypatch.undo()

    seen_journal: list[bool] = []
    real_merge = pipeline.merge_silver

    def merge_spy(*args, **kwargs):
        seen_journal.append(journal_path(paths).exists())
        return real_merge(*args, **kwargs)

    monkeypatch.setattr(pipeline, "merge_silver", merge_spy)
    result = pipeline.run_pipeline(spark, paths, "batch-2", incremental=True)

    assert seen_journal == [False]  # rolled back before the merge read live Silver
    assert result.task_attempts["publish"] == 1
    assert not journal_path(paths).exists()
    assert read_watermark(paths) == {"batch-1", "batch-2"}


def test_publish_task_retry_rolls_back_and_publishes_everything(
    spark: SparkSession,
    fresh_lake: tuple[LakePaths, ExpectedCounts],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paths, _ = fresh_lake
    _fail_on_call(monkeypatch, 5)

    result = pipeline.run_pipeline(spark, paths, "batch-1", retry_policy=RetryPolicy(1, 0))

    assert result.task_attempts["publish"] == 2
    assert not journal_path(paths).exists()
    report = json.loads(result.report_path.read_text(encoding="utf-8"))
    assert {t["name"]: t["status"] for t in report["tasks"]}["publish"] == "succeeded"
    # The four tables written by the first attempt did not exist before it, so the retry removed
    # them and created each table again: every live table has exactly one version.
    for table in candidate_tables_of(paths):
        assert table_versions(spark, paths.root / table) == [0], table


def candidate_tables_of(paths: LakePaths) -> list[str]:
    """Published tables of a lake, named like the journal does."""
    return [
        f"{layer.name}/{p.name}"
        for layer in (paths.silver, paths.quarantine, paths.gold)
        for p in sorted(layer.iterdir())
        if p.is_dir()
    ]
