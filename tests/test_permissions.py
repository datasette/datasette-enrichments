import pytest
import pytest_asyncio
from datasette.app import Datasette
from datasette.resources import DatabaseResource

from datasette_enrichments import get_enrichments
from datasette_enrichments.utils import wait_for_job

pytest_plugins = ("test_enrichments",)
pytestmark = pytest.mark.asyncio

EDITOR = {"id": "editor"}
PICKER = "/-/enrich/data/has_50_rows"
JOBS = "/-/enrich/data/-/jobs"
PROGRESS = "/-/enrichment-jobs/data"


@pytest_asyncio.fixture
async def restricted(datasette):
    ds = Datasette(
        [datasette.get_database("data").path],
        config={
            "permissions": {"enrichments": {"id": ["editor", "blocked"]}},
            "databases": {
                "data": {
                    "allow": {"id": ["editor", "reader"]},
                    "tables": {"has_50_rows": {"allow": False}},
                }
            },
        },
    )
    await ds.invoke_startup()
    try:
        yield ds
    finally:
        ds.close()


@pytest_asyncio.fixture
async def jobs(restricted):
    # Record real progress and activity for a visible and a hidden table.
    db = restricted.get_database("data")
    enrichment = (await get_enrichments(restricted))["haserrors"]
    for table in ("t", "has_50_rows"):
        job_id = await enrichment.enqueue(restricted, db, table, "", {})
        await wait_for_job(restricted, job_id, "data", timeout=3)
    return restricted.client


@pytest.mark.parametrize("path", [PICKER, PICKER + "/uppercasedemo"])
async def test_hidden_table_forms(restricted, path):
    response = await restricted.client.get(path, actor=EDITOR)
    assert response.status_code == 403


async def test_hidden_table_refused_before_initialize(restricted):
    response = await restricted.client.post(
        PICKER + "/uppercasedemo", actor=EDITOR, data={"columns": "name"}
    )
    assert not hasattr(restricted, "_initialize_called_with")
    assert response.status_code == 403
    assert not await restricted.get_database("data").table_exists("_enrichment_jobs")


@pytest.mark.parametrize(
    "path",
    [
        JOBS + "?table=has_50_rows",
        JOBS + "?table=has_50_rows&_progress=2:0",
        JOBS + "/2",
        PROGRESS + "/2",
    ],
)
async def test_hidden_table_jobs(jobs, path):
    assert (await jobs.get(path, actor=EDITOR)).status_code == 403


@pytest.mark.parametrize("action", ["pause", "resume", "cancel"])
async def test_hidden_job_controls_leave_state_unchanged(datasette, jobs, action):
    # Put the job in a state where the requested action would otherwise work.
    conn = datasette._test_db
    with conn:
        conn.execute(
            "update _enrichment_jobs set status = ? where id = 2",
            ("paused" if action == "resume" else "running",),
        )
    before = list(conn.iterdump())
    response = await jobs.post(f"{JOBS}/2/{action}", actor=EDITOR)
    assert response.status_code == 403
    assert list(conn.iterdump()) == before


async def test_database_jobs_only_include_visible_tables(jobs):
    response = await jobs.get(JOBS, actor=EDITOR)
    assert response.status_code == 200
    assert 'data-job-id="1"' in response.text
    assert 'data-job-id="2"' not in response.text
    assert "has_50_rows" not in response.text


async def test_database_menu_only_counts_visible_jobs(jobs):
    database = await jobs.get("/data", actor=EDITOR)
    assert "View and manage 1 enrichment job for this database" in database.text


async def test_visible_job_progress_and_controls(datasette, jobs):
    conn = datasette._test_db
    with conn:
        # SQLite table names are case-insensitive, including in the job history.
        conn.execute(
            "update _enrichment_jobs set status = 'running', table_name = 'T' where id = 1"
        )
    table = await jobs.get("/data/t", actor=EDITOR)
    assert 'data-job-id="1"' in table.text
    assert "View and manage 1 enrichment job for this table" in table.text
    listing = await jobs.get(JOBS + "?table=t", actor=EDITOR)
    assert 'data-job-id="1"' in listing.text
    progress = await jobs.get(JOBS + "?table=t&_progress=1:0", actor=EDITOR)
    assert progress.status_code == 200
    assert 'data-seq="2"' in progress.text
    legacy = await jobs.get(PROGRESS + "/1", actor=EDITOR)
    assert legacy.json()["total"] == 2
    detail = await jobs.get(JOBS + "/1", actor=EDITOR)
    assert 'data-action="pause"' in detail.text
    response = await jobs.post(JOBS + "/1/pause", actor=EDITOR)
    assert response.status_code == 302
    status = conn.execute("select status from _enrichment_jobs where id=1").fetchone()
    assert status == ("paused",)


@pytest.mark.parametrize(
    "path", ["/-/enrich/data/t", JOBS, JOBS + "/1", PROGRESS + "/1"]
)
async def test_enrichments_without_database_access(restricted, jobs, path):
    actor = {"id": "blocked"}
    resource = DatabaseResource("data")
    # A grant of enrichments alone does not grant access to the database.
    assert not await restricted.allowed(
        action="enrichments", actor=actor, resource=resource
    )
    assert not await restricted.allowed(
        action="view-database", actor=actor, resource=resource
    )
    assert (await jobs.get(path, actor=actor)).status_code == 403


async def test_missing_job_progress_does_not_create_tables(restricted):
    response = await restricted.client.get(PROGRESS + "/1", actor=EDITOR)
    assert response.status_code == 404
    assert not await restricted.get_database("data").table_exists("_enrichment_jobs")


async def test_progress_requires_enrichments_even_for_table_reader(jobs):
    actor = {"id": "reader"}
    assert (await jobs.get("/data/t", actor=actor)).status_code == 200
    assert (await jobs.get(PROGRESS + "/1", actor=actor)).status_code == 403
