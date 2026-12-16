import random

import pytest

from datasette_enrichments import Enrichment, get_enrichments
from datasette_enrichments.activity import (
    ERROR_SIZE,
    RECENT_SIZE,
    SAMPLE_SIZE,
    Activity,
    Entry,
)
from datasette_enrichments.utils import wait_for_job

pytest_plugins = ("test_enrichments",)


def saved_entries(datasette, job_id):
    (data,) = datasette._test_db.execute(
        "select data from _enrichment_activity where job_id = ?", (job_id,)
    ).fetchone()
    return Activity(data).entries()


async def run_job(datasette, enrichment, table="t", query="", **config):
    db = datasette.get_database("data")
    if isinstance(enrichment, str):
        enrichment = (await get_enrichments(datasette))[enrichment]
    await enrichment.initialize(datasette, db, table, config)
    job_id = await enrichment.enqueue(datasette, db, table, query, config)
    await wait_for_job(datasette, job_id, "data", timeout=3)
    return saved_entries(datasette, job_id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "table, query, keys",
    [
        ("rowid_table", "", ["1", "2"]),
        # After enrichment the row no longer matches the filter.
        ("t", "s=goodbye", ["2"]),
    ],
)
async def test_changes_by_key(datasette, table, query, keys):
    entries = await run_job(datasette, "uppercasedemo", table, query, columns=["s"])
    assert [(e.key, e.message) for e in entries] == [(k, "Changed s") for k in keys]


@pytest.mark.asyncio
async def test_composite_key(datasette):
    entries = await run_job(datasette, "hashrows", "compound_pk_table")
    assert [(e.key, e.message) for e in entries] == [("dog, a", "Changed sha_256")]


@pytest.mark.asyncio
async def test_all_rows_in_input_order_across_batches(datasette):
    entries = await run_job(datasette, "haserrors", "has_50_rows")
    assert [(e.seq, e.key) for e in entries] == [(i, str(i)) for i in range(1, 51)]
    batch = [(False, "No change to this row")] * 8 + [(True, "Error")] * 2
    assert [(e.error, e.message) for e in entries] == batch * 5


@pytest.mark.asyncio
async def test_custom_activity_and_error_precedence(datasette):
    class Report(Enrichment):
        slug = "report"
        name = "Report"

        async def enrich_batch(self, rows, activity, db, job_id):
            assert activity is self.activity
            self.activity(rows[1], "Replaced")
            activity(rows[0], "Skipped\n  empty value")
            await self.log_error(db, job_id, [rows[1]["id"]], "Private details")
            return 1

    report = Report()
    entries = await run_job(datasette, report)
    assert report.activity is None
    assert [(e.key, e.message, e.error) for e in entries] == [
        ("1", "Skipped empty value", False),
        ("2", "Error", True),
    ]


@pytest.mark.asyncio
async def test_batch_exception(datasette):
    datasette._trigger_enrich_batch_error = True
    entries = await run_job(datasette, "uppercasedemo", "compound_pk_table")
    assert [(e.key, e.message, e.error) for e in entries] == [("dog, a", "Error", True)]


@pytest.mark.asyncio
async def test_resume_keeps_previous_activity(datasette):
    from test_enrichments import wait_for_status

    db = datasette.get_database("data")
    enrichment = (await get_enrichments(datasette))["queue"]
    await enrichment.initialize(datasette, db, "t", {})
    job_id = await enrichment.enqueue(datasette, db, "t", "", {})
    for result in ("first", "pause"):
        await datasette.enrichment_queue.put(result)
    assert await wait_for_status(datasette, job_id, "paused") == "paused"
    (first,) = saved_entries(datasette, job_id)

    await datasette.enrichment_queue.put("second")
    await enrichment.start_enrichment_in_process(datasette, db, job_id)
    await wait_for_job(datasette, job_id, "data", timeout=3)
    entries = saved_entries(datasette, job_id)
    assert entries[0] == first
    assert [(e.seq, e.key, e.message) for e in entries] == [
        (1, "1", "Changed queue_result"),
        (2, "2", "Changed queue_result"),
    ]


def test_sampling_across_uneven_batches():
    rng = random.Random(42)
    width = 64
    rows = [
        Entry(i, rng.random(), error=i % 23 == 0)
        for i in range(1, SAMPLE_SIZE * width + 1)
    ]
    activity = Activity()
    for start in range(0, len(rows), 37):
        activity.add(rows[start : start + 37])
        assert len(activity.entries()) <= SAMPLE_SIZE + RECENT_SIZE + ERROR_SIZE

    # One uniformly chosen representative from each consecutive block.
    assert activity.sample == [
        min(rows[i : i + width], key=lambda e: e.priority)
        for i in range(0, len(rows), width)
    ]
    assert activity.recent == rows[-RECENT_SIZE:]
    assert (
        activity.errors
        == sorted((e for e in rows if e.error), key=lambda e: e.priority)[:ERROR_SIZE]
    )
    seqs = [e.seq for e in activity.entries()]
    assert seqs == sorted(set(seqs))


def test_since_spreads_a_burst_and_ends_on_the_latest_row():
    activity = Activity()
    activity.add([Entry(i, 0) for i in range(1, 51)])
    assert [e.seq for e in activity.since(10)] == list(range(14, 51, 4))
    assert [e.seq for e in activity.since(48)] == [49, 50]
    assert activity.since(50) == []


@pytest.mark.asyncio
async def test_bounded_progress_response(datasette):
    await run_job(datasette, "haserrors", "has_50_rows")
    db = datasette.get_database("data")
    await db.execute_write("update _enrichment_jobs set status='running' where id=1")
    path = "/-/enrich/data/-/jobs?table=has_50_rows&_progress="
    root = {"id": "root"}
    assert (await datasette.client.get(path + "1:0")).status_code == 403
    assert (await datasette.client.get(path + "bad", actor=root)).status_code == 400
    response = await datasette.client.get(path + "1:0", actor=root)
    assert response.status_code == 200
    assert response.text.count("data-seq=") == RECENT_SIZE
    assert 'data-seq="50"' in response.text
    assert "enrichment-job-list" not in response.text
    assert (
        "data-seq=" not in (await datasette.client.get(path + "1:50", actor=root)).text
    )
    other = await datasette.client.get(
        "/-/enrich/data/-/jobs?table=t&_progress=1:0", actor=root
    )
    assert "data-seq=" not in other.text


@pytest.mark.asyncio
async def test_empty_job_completes_without_activity(datasette):
    assert await run_job(datasette, "uppercasedemo", query="id=99") == []


@pytest.mark.asyncio
async def test_escaped_and_clipped_activity(datasette):
    class Report(Enrichment):
        slug = "report"
        name = "Report"

        async def enrich_batch(self, rows, activity):
            activity(rows[0], "<b>word</b>" + "a" * 300)

    entries = await run_job(datasette, Report())
    assert len(entries[0].message) == 161
    page = await datasette.client.get("/data/t?_enrichment_job=1", actor={"id": "root"})
    assert "&lt;b&gt;word&lt;/b&gt;" in page.text
    assert "<b>word</b>" not in page.text
