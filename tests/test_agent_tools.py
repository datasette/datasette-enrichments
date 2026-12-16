"""Run with uv run --with datasette-agent python -m pytest tests/test_agent_tools.py."""

import json
from html import unescape
from urllib.parse import parse_qs, urlsplit

import pytest
from datasette import Forbidden, hookimpl
from datasette.app import Datasette
from datasette.plugins import pm
from datasette.utils import tilde_encode
from wtforms import BooleanField, Form, PasswordField, TextAreaField

from datasette_enrichments import Enrichment
from datasette_enrichments.lookup import Lookup

get_agent_tools = pytest.importorskip("datasette_agent.tools").get_agent_tools
pytest_plugins = ("test_enrichments",)
pytestmark = pytest.mark.asyncio
ROOT = {"id": "root"}


async def call(ds, name, *, actor=ROOT, database="data", table="t", **arguments):
    tools = {tool.name: tool for tool in await get_agent_tools(ds)}

    # Check the entire test database for changes to rows, columns or job tables.
    def dump(conn):
        return list(conn.iterdump())

    db = ds.get_database("data")
    before = await db.execute_fn(dump)
    if database is not None:
        arguments["database"] = database
    if table is not None:
        arguments["table"] = table
    result = await tools[name].fn(datasette=ds, actor=actor, **arguments)
    assert await db.execute_fn(dump) == before
    assert not hasattr(ds, "_initialize_called_with")
    return json.loads(result)


async def test_tool_descriptions_keep_plugin_details_out_of_initial_context(datasette):
    tools = {tool.name: tool for tool in await get_agent_tools(datasette)}
    assert not tools["enrichment_docs"].input_schema.get("required")
    for name in ("enrichment_docs", "suggest_enrichment"):
        tool = tools[name]
        assert {"database", "table", "slug"} <= tool.input_schema["properties"].keys()
        initial = tool.description + json.dumps(tool.input_schema)
        assert "uppercasedemo" not in initial
        assert "Convert selected columns to uppercase" not in initial
        assert "STRING_SECRET" not in initial
        assert "lookup_targets" not in initial


async def test_docs_without_arguments_teach_the_workflow(datasette, monkeypatch):
    async def unexpected_form(self):
        pytest.fail("General documentation should not build table-specific forms")

    monkeypatch.setattr(Lookup, "get_config_form", unexpected_form)
    docs = await call(datasette, "enrichment_docs", database=None, table=None)
    assert docs["ok"] is True
    for term in ("suggest_enrichment", "filters", "options"):
        assert term in docs["guide"]
    assert "columns" not in docs
    by_slug = {item["slug"]: item for item in docs["enrichments"]}
    assert set(docs["slugs"]) == by_slug.keys()
    assert {"lookup", "uppercasedemo"} <= by_slug.keys()
    assert (
        by_slug["uppercasedemo"]["description"]
        == "Convert selected columns to uppercase"
    )
    assert by_slug["lookup"]["instructions"] == Lookup.agent_docs
    for item in docs["enrichments"]:
        assert not {"fields", "lookup_targets", "columns"}.intersection(item)
    lookup = await call(
        datasette, "enrichment_docs", database=None, table=None, slug="lookup"
    )
    assert lookup["enrichments"] == [by_slug["lookup"]]


@pytest.mark.parametrize("database,table", [("data", None), (None, "t")])
async def test_docs_require_a_complete_target(datasette, database, table):
    docs = await call(datasette, "enrichment_docs", database=database, table=table)
    assert docs["ok"] is False and docs["error"]
    assert "enrichments" not in docs


async def test_docs_describe_installed_enrichments_and_their_forms(datasette):
    result = await call(datasette, "enrichment_docs")
    assert result["ok"] is True
    assert result["columns"] == ["id", "s"]
    by_slug = {item["slug"]: item for item in result["enrichments"]}
    assert set(result["slugs"]) == by_slug.keys()
    assert {"lookup", "hashrows", "uppercasedemo", "secretreplace"} <= by_slug.keys()
    assert by_slug["hashrows"]["fields"] == {}
    uppercase = by_slug["uppercasedemo"]
    assert uppercase["name"] == "Convert to uppercase"
    assert uppercase["description"] == "Convert selected columns to uppercase"
    columns = uppercase["fields"]["columns"]
    assert columns["label"] == "Columns"
    assert columns["type"] == "MultiCheckboxField"
    assert columns["multiple"] is True
    assert columns["choices"] == [
        {"value": "id", "label": "id"},
        {"value": "s", "label": "s"},
    ]


@pytest.mark.parametrize("slug", ["", "  \t "])
async def test_blank_docs_slug_is_equivalent_to_omitting_it(datasette, slug):
    docs = await call(datasette, "enrichment_docs")
    assert docs["ok"] is True
    assert await call(datasette, "enrichment_docs", slug=slug) == docs


async def test_docs_for_one_enrichment_use_the_actual_table_and_actor(datasette):
    result = await call(datasette, "enrichment_docs", slug="lookup")
    assert result["ok"] is True
    (lookup,) = result["enrichments"]
    assert lookup["slug"] == "lookup"
    assert "lookup_targets" in lookup["instructions"]
    assert lookup["lookup_targets"]["has_50_rows"]["columns"] == ["id", "name"]
    fields = lookup["fields"]
    assert fields["source_column"]["default"] == "s"
    assert "Only empty references" in fields["output_column"]["help"]
    targets = {option["value"] for option in fields["lookup_table"]["choices"]}
    assert "has_50_rows" in targets
    assert "t" not in targets


async def test_lookup_suggestion_checks_column_against_selected_table(datasette):
    # "s" is available on foo/bar but not has_50_rows.
    result = await call(
        datasette,
        "suggest_enrichment",
        slug="lookup",
        options={"lookup_table": "has_50_rows", "lookup_column": "s"},
    )
    assert result["ok"] is False and "lookup table" in result["error"]


async def test_suggestion_keeps_filters_and_repeated_options_separate(datasette):
    result = await call(
        datasette,
        "suggest_enrichment",
        slug="uppercasedemo",
        options={"columns": ["id", "s"]},
        filters={"id": 1},
    )
    assert result["ok"] is True
    assert result["row_count"] == 1
    url = urlsplit(result["path"])
    assert url.path == "/data/t"
    assert parse_qs(url.query) == {"id": ["1"]}
    fragment, _, options = url.fragment.partition("?")
    assert fragment == "enrich/uppercasedemo"
    assert parse_qs(options) == {"columns": ["id", "s"]}
    assert "data-agent-panel-link" in result["_html"]
    assert result["path"] in unescape(result["_html"])
    table = await datasette.client.get(url.path + "?" + url.query, actor=ROOT)
    assert table.status_code == 200


async def test_suggestion_quotes_table_name_and_free_text(datasette):
    value = 'Café + "tea" & #1 = 50%\n<red>'
    result = await call(
        datasette,
        "suggest_enrichment",
        table="foo/bar",
        slug="secretreplace",
        options={"column": "s", "string": value},
        filters={"s": "one"},
    )
    assert result["ok"] is True
    assert result["row_count"] == 1
    url = urlsplit(result["path"])
    assert url.path == "/data/" + tilde_encode("foo/bar")
    assert parse_qs(url.query) == {"s": ["one"]}
    fragment, _, options = url.fragment.partition("?")
    assert fragment == "enrich/secretreplace"
    assert parse_qs(options) == {"column": ["s"], "string": [value]}
    assert "<red>" not in result["_html"]


async def test_suggestion_without_a_form_skips_initialize(datasette):
    result = await call(datasette, "suggest_enrichment", slug="hashrows")
    assert result["ok"] is True
    assert result["row_count"] == 2
    assert result["path"] == "/data/t#enrich/hashrows"


async def test_secret_is_not_part_of_docs_or_suggestion(datasette, monkeypatch):
    monkeypatch.delenv("DATASETTE_SECRETS_STRING_SECRET", raising=False)
    docs = await call(datasette, "enrichment_docs", slug="secretreplace")
    assert docs["ok"] is True
    assert set(docs["enrichments"][0]["fields"]) == {"column", "string"}
    result = await call(
        datasette,
        "suggest_enrichment",
        slug="secretreplace",
        options={
            "column": "s",
            "string": "hello",
            "enrichment_secret": "private-value",
        },
    )
    assert result["ok"] is False and result["error"]
    assert "private-value" not in json.dumps(result)
    assert not hasattr(datasette, "_enrichments_stashed_secrets")


async def test_custom_form_fields_and_password_with_an_arbitrary_name(datasette):
    class Config(Form):
        mapping = TextAreaField("Mapping")
        overwrite = BooleanField("Overwrite", default=True)
        access = PasswordField("Access", default="private-default")

    class Custom(Enrichment):
        slug = "custom"
        name = "Custom"

        async def get_config_form(self):
            return Config

        async def enrich_batch(self):
            pytest.fail("Suggestions must never run an enrichment")

    class Plugin:
        @hookimpl
        def register_enrichments(self):
            return [Custom()]

    plugin = Plugin()
    pm.register(plugin)
    try:
        docs = await call(datasette, "enrichment_docs", slug="custom")
        assert docs["ok"] is True
        fields = docs["enrichments"][0]["fields"]
        assert set(fields) == {"mapping", "overwrite"}
        assert fields["overwrite"]["default"] is True
        assert "private-default" not in json.dumps(docs)
        suggestion = await call(
            datasette,
            "suggest_enrichment",
            slug="custom",
            options={"access": "private-value"},
        )
        assert suggestion["ok"] is False and suggestion["error"]
        assert "private-value" not in json.dumps(suggestion)
        mapping = {"a & b": "a_b"}
        suggestion = await call(
            datasette,
            "suggest_enrichment",
            slug="custom",
            options={"mapping": mapping, "overwrite": False},
        )
        assert suggestion["ok"] is True
        fragment = urlsplit(suggestion["path"]).fragment
        options = parse_qs(fragment.partition("?")[2], keep_blank_values=True)
        assert options["overwrite"] == [""]
        assert json.loads(options["mapping"][0]) == mapping
    finally:
        pm.unregister(plugin)


@pytest.mark.parametrize("name", ["enrichment_docs", "suggest_enrichment"])
async def test_unknown_slug_respects_permissions(datasette, name, monkeypatch):
    async def forbidden(self):
        raise Forbidden("Unavailable on this table")

    monkeypatch.setattr(Lookup, "get_config_form", forbidden)
    docs = await call(datasette, "enrichment_docs")
    available = {item["slug"] for item in docs["enrichments"]}
    assert "uppercasedemo" in available and "lookup" not in available
    denied = await call(datasette, name, actor=None, slug="does-not-exist")
    assert denied["ok"] is False and denied["error"]
    assert not {"slugs", "columns", "path"}.intersection(denied)
    missing = await call(datasette, name, slug="does-not-exist")
    assert missing["ok"] is False and missing["error"]
    assert isinstance(missing["slugs"], list)
    assert set(missing["slugs"]) == available


async def test_tools_require_both_enrichment_and_table_access(datasette):
    editor = {"id": "editor"}
    ds = Datasette(
        [datasette.get_database("data").path],
        config={
            "permissions": {
                "enrichments": {"id": ["editor", "blocked"]},
                "view-table": {"id": ["editor", "reader"]},
            },
            "databases": {"data": {"tables": {"has_50_rows": {"allow": False}}}},
        },
    )
    await ds.invoke_startup()
    try:
        general = await call(
            ds, "enrichment_docs", actor=editor, database=None, table=None
        )
        assert general["ok"] is True
        for actor_id in ("blocked", "reader"):
            denied = await call(
                ds, "enrichment_docs", actor={"id": actor_id}, database=None, table=None
            )
            assert denied["ok"] is False
            assert not {"guide", "slugs", "enrichments"}.intersection(denied)
        docs = await call(ds, "enrichment_docs", actor=editor, slug="lookup")
        assert docs["ok"] is True
        assert "has_50_rows" not in json.dumps(docs)
        for name in ("enrichment_docs", "suggest_enrichment"):
            private = await call(
                ds, name, actor=editor, table="has_50_rows", slug="hashrows"
            )
            assert private["ok"] is False and private["error"]
            reader = await call(ds, name, actor={"id": "reader"}, slug="hashrows")
            assert reader["ok"] is False and reader["error"]
    finally:
        ds.close()


@pytest.mark.parametrize(
    "arguments",
    [
        {"options": {"unknown": "s"}},
        {"options": {"columns": ["missing-column"]}},
        {"filters": {"missing-column": "s"}},
        {"filters": {"_where": "id = 1"}},
        {"filters": {"_size": 1}},
        {"filters": {"_next": "1"}},
        {"filters": {"_shape": "array"}},
    ],
)
async def test_suggestions_reject_unknown_options_and_table_controls(
    datasette, arguments
):
    result = await call(
        datasette, "suggest_enrichment", slug="uppercasedemo", **arguments
    )
    assert result["ok"] is False and result["error"]
    assert "path" not in result and "_html" not in result
