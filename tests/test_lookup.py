import json

import pytest
from datasette.app import Datasette

from datasette_enrichments import ensure_tables
from datasette_enrichments.lookup import Lookup, lookup_matches, validate_lookup
from datasette_enrichments.utils import wait_for_job

pytest_plugins = ("test_enrichments",)
pytestmark = pytest.mark.asyncio


async def run_lookup(datasette, table, config, filters=""):
    db = datasette.get_database("data")
    lookup = Lookup()
    await lookup.initialize(db, table, config)
    job_id = await lookup.enqueue(
        datasette, db, table, filters, config, actor_id="root"
    )
    await wait_for_job(datasette, job_id, "data", timeout=3)
    return job_id


async def test_lookup_filtered_job_and_rerun(datasette):
    conn = datasette._test_db
    conn.executescript("""
        create table "people list" ("person id" text primary key, "select" text collate nocase);
        create index names on "people list"("select");
        insert into "people list" values
            ('a','Ada'), ('b','Sam'), ('c','SAM'), ('d','sam'), ('e',null);
        create table orders (batch text, n integer, "by" text, primary key(batch, n));
        insert into orders values
            ('one',1,'ada'), ('one',2,'SAM'), ('one',3,'unknown'), ('one',4,null),
            ('one',5,'Ada'), ('two',1,'Ada');
        """)
    config = {
        "source_column": "by",
        "lookup_table": "people list",
        "lookup_column": "select",
        "output_column": 'author "id"',
    }
    db = datasette.get_database("data")
    matches = await lookup_matches(db, config, ["ada", None, "Ada", "unknown", "SAM"])
    assert matches[:4] == [["a"], [], ["a"], []]
    assert len(matches[4]) == 2

    job_id = await run_lookup(datasette, "orders", config, "batch=one")
    assert await db.foreign_keys_for_table("orders") == [
        {
            "column": 'author "id"',
            "other_table": "people list",
            "other_column": "person id",
        }
    ]
    assert conn.execute("pragma table_info(orders)").fetchall()[-1][2] == "TEXT"

    def results():
        return [
            row[0]
            for row in conn.execute(
                'select "author ""id""" from orders order by batch, n'
            )
        ]

    assert results() == ["a", None, None, None, "a", None]
    assert conn.execute(
        "select done_count, error_count from _enrichment_jobs where id = ?", (job_id,)
    ).fetchone() == (5, 2)
    errors = conn.execute(
        "select row_pks, error from _enrichment_errors where job_id = ?", (job_id,)
    ).fetchall()
    assert len(errors) == 2
    assert any(
        json.loads(ids) == [["one", 2]] and "Multiple" in error for ids, error in errors
    )
    assert any(
        json.loads(ids) == [["one", 3]] and "No matching" in error
        for ids, error in errors
    )
    assert conn.execute('select count(*) from "people list"').fetchone() == (5,)

    # A rerun fills newly resolvable rows but preserves existing references.
    with conn:
        conn.execute("""insert into "people list" values ('f', 'unknown')""")
        conn.execute("update orders set [by] = 'unknown' where n = 1")
    await run_lookup(datasette, "orders", config, "batch=one")
    assert results() == ["a", None, "f", None, "a", None]


async def test_lookup_existing_implicit_fk_and_rowid(datasette):
    conn = datasette._test_db
    conn.executescript("""
        create table items (code text, resolved integer references t);
        insert into items values ('01',null), ('2',null), ('invalid',1), (null,null);
        """)
    config = {
        "source_column": "code",
        "lookup_table": "t",
        "lookup_column": "id",
        "output_column": "resolved",
    }
    job_id = await run_lookup(datasette, "items", config)
    assert conn.execute("select resolved from items order by rowid").fetchall() == [
        (1,),
        (2,),
        (1,),
        (None,),
    ]
    assert conn.execute(
        "select error_count from _enrichment_jobs where id = ?", (job_id,)
    ).fetchone() == (0,)


async def test_lookup_activity_reports_applied_updates_and_skips(datasette):
    db = datasette.get_database("data")
    await ensure_tables(db)
    await db.execute_write_script("""
        insert into _enrichment_jobs (id, error_count) values (1, 0);
        create table countries (code integer primary key, name text);
        insert into countries values (74, 'France'), (80, 'Congo'), (81, 'Congo');
        create table orders (id integer primary key, country text, country_id integer references countries(code));
        insert into orders values
            (1, 'France', null), (2, 'France', 74), (3, null, null),
            (4, 'Unknown', null), (5, 'Congo', null), (6, 'France', null);
    """)
    rows = [dict(row) for row in await db.execute("select * from orders order by id")]
    # An edit after the batch was read must not be reported as a successful match.
    await db.execute_write("update orders set country = 'Italy' where id = 6")
    config = {
        "source_column": "country",
        "lookup_table": "countries",
        "lookup_column": "name",
        "output_column": "country_id",
    }
    events = []
    count = await Lookup().enrich_batch(
        db,
        "orders",
        rows,
        ["id"],
        config,
        job_id=1,
        activity=lambda row, message: events.append((row["id"], message)),
    )
    assert count == 4
    assert events == [
        (1, "France → countries.code 74"),
        (2, "Skipped · country_id already set"),
        (3, "Skipped · country is NULL"),
        (6, "Skipped · row changed"),
    ]
    assert [
        r[0] for r in await db.execute("select country_id from orders order by id")
    ] == [
        74,
        74,
        None,
        None,
        None,
        None,
    ]
    errors = await db.execute("select row_pks from _enrichment_errors where job_id = 1")
    assert sorted(json.loads(row[0]) for row in errors) == [[4], [5]]


async def test_lookup_validation(datasette):
    db = datasette.get_database("data")
    await db.execute_write_script("""
        alter table t add column plain text;
        alter table t add column other integer references t(id);
        alter table t add column wrong text references has_50_rows(name);
        """)
    config = {
        "source_column": "s",
        "lookup_table": "has_50_rows",
        "lookup_column": "name",
        "output_column": "resolved",
    }
    assert await validate_lookup(db, "t", config) == ("id", False)
    for invalid in (
        {"lookup_table": "missing"},
        {"lookup_table": "compound_pk_table"},
        {"lookup_table": "rowid_table"},
        {"source_column": "missing"},
        {"lookup_column": "missing"},
        *(
            {"output_column": name}
            for name in ("", "s", "ID", "rowid", "plain", "other", "wrong")
        ),
    ):
        with pytest.raises(ValueError):
            await Lookup().initialize(db, "t", {**config, **invalid})
    assert "resolved" not in await db.table_columns("t")


async def test_lookup_binary_values_and_null_keys(datasette):
    conn = datasette._test_db
    conn.executescript("""
        create table labels (id text primary key, token blob);
        insert into labels values ('binary', x'FF00'), ('text', 'hi'), (null, 'broken');
        create table entries (id blob primary key, token blob);
        insert into entries values (x'01', x'FF00'), (x'02', 'hi'), (x'03', 'broken'), (null, 'hi');
        """)
    config = {
        "source_column": "token",
        "lookup_table": "labels",
        "lookup_column": "token",
        "output_column": "label_id",
    }
    job_id = await run_lookup(datasette, "entries", config)
    assert conn.execute("select label_id from entries order by rowid").fetchall() == [
        ("binary",),
        ("text",),
        (None,),
        (None,),
    ]
    assert conn.execute(
        "select error_count from _enrichment_jobs where id = ?", (job_id,)
    ).fetchone() == (2,)


LOOKUP_PATH = "/-/enrich/data/t/lookup"
LOOKUP_FORM = {
    "source_column": "s",
    "lookup_table": "has_50_rows",
    "lookup_column": "name",
    "output_column": "resolved",
}


async def test_lookup_preview_and_submission(datasette):
    conn = datasette._test_db
    conn.executescript("""
        update has_50_rows set name = 'hello' where id = 1;
        update has_50_rows set name = 'goodbye' where id in (2, 3);
        insert into t (s) values ('missing'), (null), ('hello');
        """)
    db = datasette.get_database("data")
    actor = {"id": "root"}
    filters = "?id__lt=5"
    preview = LOOKUP_PATH + "/preview" + filters
    response = await datasette.client.post(preview, data=LOOKUP_FORM, actor=actor)
    assert response.status_code == 200
    data = response.json()
    assert data["pk"] == "id"
    assert data["exists"] is False
    assert data["sampled"] == 4
    assert data["skipped"] == 1
    assert data["counts"] == {"matched": 1, "ambiguous": 1, "missing": 1}
    assert data["examples"][0] == {"value": "hello", "status": "matched", "id": "1"}
    assert "resolved" not in await db.table_columns("t")
    assert not await db.table_exists("_enrichment_jobs")

    response = await datasette.client.post(
        LOOKUP_PATH + filters,
        data=LOOKUP_FORM,
        actor=actor,
        headers={"X-Enrichment-Dialog": "1"},
    )
    assert response.status_code == 200
    assert response.json()["redirect"] == "/data/t?id__lt=5&_enrichment_job=1"
    await wait_for_job(datasette, 1, "data", timeout=3)
    assert conn.execute("select resolved from t order by id").fetchall() == [
        (1,),
        (None,),
        (None,),
        (None,),
        (None,),
    ]
    assert conn.execute(
        "select row_count, error_count, actor_id from _enrichment_jobs"
    ).fetchall() == [(4, 2, "root")]
    response = await datasette.client.post(preview, data=LOOKUP_FORM, actor=actor)
    assert response.json()["exists"] is True
    assert response.json()["skipped"] == 2


async def test_lookup_invalid_submission(datasette):
    actor = {"id": "root"}
    form = {**LOOKUP_FORM, "output_column": "s"}
    response = await datasette.client.post(
        LOOKUP_PATH + "/preview", data=form, actor=actor
    )
    assert response.status_code == 400
    assert "output column" in response.json()["error"]
    response = await datasette.client.post(LOOKUP_PATH, data=form, actor=actor)
    assert response.status_code == 200
    assert "Choose a separate output column" in response.text
    assert not await datasette.get_database("data").table_exists("_enrichment_jobs")


async def test_lookup_permissions(datasette):
    actor = {"id": "editor"}
    ds = Datasette(
        [datasette.get_database("data").path],
        config={
            "permissions": {"enrichments": actor},
            "databases": {"data": {"tables": {"has_50_rows": {"allow": False}}}},
        },
    )
    await ds.invoke_startup()
    try:
        response = await ds.client.get(LOOKUP_PATH, actor=actor)
        assert response.status_code == 200
        assert "has_50_rows" not in response.text
        preview = LOOKUP_PATH + "/preview"
        reverse = {
            **LOOKUP_FORM,
            "source_column": "name",
            "lookup_table": "t",
            "lookup_column": "s",
        }
        shared = LOOKUP_PATH + "/-/preview"
        for path in (LOOKUP_PATH, preview, shared):
            assert (await ds.client.post(path, data=LOOKUP_FORM)).status_code == 403
            # The editor cannot use the denied table as a source either.
            denied = path.replace("/t/", "/has_50_rows/")
            response = await ds.client.post(denied, data=reverse, actor=actor)
            assert response.status_code == 403

        response = await ds.client.post(preview, data=LOOKUP_FORM, actor=actor)
        assert response.status_code == 403
        # The shared preview rejects hidden tables at the form choices step.
        response = await ds.client.post(shared, data=LOOKUP_FORM, actor=actor)
        assert response.status_code == 400
        assert "has_50_rows" not in response.text
        response = await ds.client.post(LOOKUP_PATH, data=LOOKUP_FORM, actor=actor)
        assert response.status_code == 200
        assert 'role="alert"' in response.text
        db = ds.get_database("data")
        assert "resolved" not in await db.table_columns("t")
        assert not await db.table_exists("_enrichment_jobs")
    finally:
        ds.close()
