from dataclasses import is_dataclass

import pytest
from datasette import hookimpl
from datasette.plugins import pm
from datasette_secrets import Secret
from wtforms import Form, PasswordField, SelectMultipleField, StringField

from datasette_enrichments import Enrichment, Preview

pytest_plugins = ("test_enrichments",)
pytestmark = pytest.mark.asyncio
URL = "/-/enrich/data/t/previewdemo/-/preview"
ROOT = {"id": "root"}


@pytest.fixture
def preview_plugin(monkeypatch):
    monkeypatch.delenv("DATASETTE_SECRETS_PREVIEW_KEY", raising=False)
    calls = []

    class Config(Form):
        prefix = StringField("Prefix")
        columns = SelectMultipleField("Columns", choices=["id", "s"])
        passphrase = PasswordField("Passphrase")

        def validate_prefix(self, field):
            pytest.fail("Previews must not run validators")

    class Demo(Enrichment):
        name = "Preview demo"
        slug = "previewdemo"
        secret = Secret(name="PREVIEW_KEY", description="Required to run the job")

        async def get_config_form(self):
            return Config

        async def initialize(self):
            pytest.fail("Previews must not initialize a job")

        async def enrich_batch(self):
            pytest.fail("Previews must not run a job")

        async def preview_batch(
            self, rows, pks, config, db, table, datasette, request, actor_id
        ):
            assert db is datasette.get_database("data")
            assert actor_id == request.actor["id"]
            calls.append((table, pks, rows, config))
            prefix = config["prefix"]
            if not prefix:
                return None
            if prefix == "invalid":
                raise ValueError("Choose another prefix")
            if prefix == "expand":
                return Preview(
                    columns=[f"c{i}" for i in range(15)],
                    rows=[[i] * 15 for i in range(20)],
                    summary="Expanded sample",
                    errors={2: "Check the second input"},
                )
            return Preview(
                columns=["ID", "Result"],
                rows=[[row["id"], prefix + row["s"]] for row in rows],
            )

    class Plugin:
        @hookimpl
        def register_enrichments(self):
            return [Demo()]

    plugin = Plugin()
    pm.register(plugin)
    try:
        yield calls
    finally:
        pm.unregister(plugin)


async def test_preview_uses_filtered_rows_and_public_fields_only(
    datasette, preview_plugin
):
    before = list(datasette._test_db.iterdump())
    response = await datasette.client.post(
        URL + "?id=2",
        actor=ROOT,
        data={
            "prefix": "Say ",
            "columns": ["s", "id"],
            "passphrase": "private",
            "enrichment_secret": "private",
        },
    )
    assert response.status_code == 200
    data = response.json()
    assert data["sampled"] == 1
    assert data["columns"] == ["ID", "Result"]
    assert data["rows"] == [[2, "Say goodbye"]]
    assert preview_plugin == [
        (
            "t",
            ["id"],
            [{"id": 2, "s": "goodbye"}],
            {"prefix": "Say ", "columns": ["s", "id"]},
        )
    ]
    assert not hasattr(datasette, "_enrichments_stashed_secrets")
    assert list(datasette._test_db.iterdump()) == before


async def test_preview_bounds_inputs_and_outputs_separately(datasette, preview_plugin):
    response = await datasette.client.post(
        "/-/enrich/data/has_50_rows/previewdemo/-/preview"
        "?id__gt=12&_size=1&_next=39&_sort_desc=id",
        actor=ROOT,
        data={"prefix": "expand"},
    )
    assert response.status_code == 200
    data = response.json()
    assert data["sampled"] == 5
    assert data["more_rows"] and data["more_columns"]
    assert "no-store" in response.headers["cache-control"]
    assert [row["id"] for row in preview_plugin[0][2]] == [13, 14, 15, 16, 17]
    assert data["columns"] == [f"c{i}" for i in range(12)]
    assert data["rows"] == [[i] * 12 for i in range(10)]
    assert data["summary"] == "Expanded sample"
    assert data["errors"] == {"2": "Check the second input"}


async def test_preview_incomplete_and_invalid_configuration(datasette, preview_plugin):
    response = await datasette.client.post(URL, actor=ROOT, data={"prefix": ""})
    assert response.status_code == 200 and response.json() is None
    response = await datasette.client.post(URL, actor=ROOT, data={"prefix": "invalid"})
    assert response.status_code == 400
    assert response.json()["error"] == "Choose another prefix"


async def test_preview_permissions_and_legacy_enrichment(datasette, preview_plugin):
    assert (await datasette.client.get(URL, actor=ROOT)).status_code == 405
    denied = await datasette.client.post(URL, data={"prefix": "Say "})
    assert denied.status_code == 403
    legacy = await datasette.client.post(
        "/-/enrich/data/t/uppercasedemo/-/preview", actor=ROOT, data={"columns": "s"}
    )
    assert legacy.status_code == 404
    assert not preview_plugin


async def test_preview_dataclass_defaults():
    assert is_dataclass(Preview)
    first = Preview(columns=["value"], rows=[[None]])
    first.errors[1] = "Bad input"
    second = Preview(columns=[], rows=[])
    assert second.errors == {} and second.summary == ""
