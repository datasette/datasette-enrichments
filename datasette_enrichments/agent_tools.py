"""Optional Datasette Agent tools for reviewing enrichments before running them."""

import json
import re
from importlib.resources import files
from urllib.parse import urlencode

from datasette import Forbidden
from datasette.utils import async_call_with_supported_arguments, tilde_encode
from datasette.utils.asgi import Request
from datasette_agent.tools import AgentTool
from markupsafe import Markup

from . import get_enrichments
from .permissions import can_enrich, visible_tables
from .utils import shareable_field


def get_agent_tools():
    # Keep the schemas independent of the installed plugins and table schema.
    target = {"database": {"type": "string"}, "table": {"type": "string"}}
    form_schema = {
        "type": "object",
        "properties": {
            **target,
            "slug": {"type": "string"},
            "options": {"type": "object"},
            "filters": {"type": "object", "description": "Datasette column filters"},
        },
        "required": ["database", "table", "slug"],
    }
    return [
        AgentTool(
            name="enrichment_docs",
            description="Learn how enrichments work and which ones are installed.",
            input_schema={
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
            fn=enrichment_docs,
        ),
        AgentTool(
            name="enrichment_options",
            description=(
                "List enrichment form fields, defaults and choices for a table. "
                "Pass an enrichment ID such as 'lookup' in slug to see just that "
                "enrichment. Otherwise, list all available enrichments."
            ),
            input_schema={
                "type": "object",
                "properties": {**target, "slug": {"type": "string"}},
                "required": ["database", "table"],
            },
            fn=enrichment_options,
        ),
        AgentTool(
            name="preview_enrichment",
            description="Test enrichment options on a sample of matching rows. Returns results and errors without opening a form or starting a job. Omit secrets.",
            input_schema=form_schema,
            fn=preview_enrichment,
        ),
        AgentTool(
            name="show_enrichment_form",
            description="Show the user a prefilled enrichment form for review. Only the user can start the job. Omit secrets.",
            input_schema=form_schema,
            fn=show_enrichment_form,
        ),
    ]


class EnrichmentToolError(Exception):
    pass


def _error(message):
    return json.dumps({"ok": False, "error": message})


async def _target(datasette, actor, database, table):
    if not isinstance(database, str) or not isinstance(table, str):
        raise EnrichmentToolError("Supply a database and table name.")
    db = datasette.databases.get(database)
    if (
        db is None
        or database == "_internal"
        or not await can_enrich(datasette, actor, database, table)
        or not db.is_mutable
        or not await db.table_exists(table)
    ):
        raise EnrichmentToolError("Choose a writable table you can view and enrich.")
    return db


async def _can_discover(datasette, actor):
    for database, db in datasette.databases.items():
        if database == "_internal" or not db.is_mutable:
            continue
        if await can_enrich(datasette, actor, database) and await visible_tables(
            datasette, actor, db
        ):
            return True
    return False


def _overview(enrichment):
    doc = {
        "slug": enrichment.slug,
        "name": enrichment.name,
        "description": Markup(str(enrichment.description)).striptags(),
        "supports_preview": callable(getattr(enrichment, "preview_batch", None)),
    }
    if enrichment.agent_docs:
        doc["instructions"] = enrichment.agent_docs
    return doc


def _field_doc(field):
    attrs = field.render_kw or {}
    doc = {"label": str(field.label.text), "type": field.type}
    if field.description:
        doc["help"] = Markup(str(field.description)).striptags()
    if attrs.get("placeholder"):
        doc["placeholder"] = attrs["placeholder"]
    if field.flags.required:
        doc["required"] = True
    if field.data is not None:
        doc["default"] = field.data
    if getattr(field, "choices", None) is not None:
        doc["choices"] = [
            {"value": str(value), "label": str(label)}
            for value, label, *_ in field.iter_choices()
        ]
    if (
        getattr(field.widget, "multiple", False)
        or getattr(getattr(field, "option_widget", None), "input_type", "")
        == "checkbox"
    ):
        doc["multiple"] = True
    return doc


async def _describe(datasette, actor, db, table, enrichment):
    # Fetch the same table-dependent form as the picker. Do not run form
    # validators or the job hooks. Validators may run code or stash a secret.
    path = datasette.urls.path(
        f"/-/enrich/{db.name}/{tilde_encode(table)}/{enrichment.slug}"
    )
    request = Request.fake(
        path,
        url_vars={
            "database": db.name,
            "table": tilde_encode(table),
            "enrichment": enrichment.slug,
        },
    )
    request.scope["actor"] = actor
    form_class = await async_call_with_supported_arguments(
        enrichment.get_config_form,
        datasette=datasette,
        db=db,
        table=table,
        request=request,
        post_vars=None,
    )
    form = form_class() if form_class else ()
    doc = _overview(enrichment)
    doc["fields"] = {
        field.name: _field_doc(field) for field in form if shareable_field(field)
    }
    if getattr(form, "lookup_targets", None) is not None:
        doc["lookup_targets"] = form.lookup_targets
    if enrichment.secret or any(not shareable_field(field) for field in form):
        doc["manual_fields"] = (
            "Private or non-editable fields are omitted. Complete any credentials in Datasette."
        )
    return doc


async def _describe_enrichments(datasette, actor, db, table, enrichments):
    docs = []
    for enrichment in enrichments:
        try:
            docs.append(await _describe(datasette, actor, db, table, enrichment))
        except Forbidden:
            continue
        except Exception:  # noqa: BLE001
            # One unavailable third-party form should not hide the others or
            # expose configuration details through an exception.
            docs.append(
                {"slug": enrichment.slug, "name": enrichment.name, "unavailable": True}
            )
    return docs


async def _unknown_enrichment(datasette, actor, db, table, installed):
    # Use the same form permissions as discovery when suggesting alternatives.
    docs = await _describe_enrichments(datasette, actor, db, table, installed.values())
    return json.dumps(
        {
            "ok": False,
            "error": "Unknown enrichment. Call enrichment_options with the database and table to see all available forms, or pass one of the listed IDs as slug.",
            "slugs": [doc["slug"] for doc in docs if not doc.get("unavailable")],
        }
    )


async def enrichment_docs(datasette, actor):
    if not await _can_discover(datasette, actor):
        return _error("You need access to a writable table you can enrich.")
    installed = await get_enrichments(datasette)
    guide = files(__package__).joinpath("agent_guide.md").read_text(encoding="utf-8")
    return json.dumps(
        {
            "ok": True,
            "guide": guide,
            "slugs": list(installed),
            "enrichments": [_overview(enrichment) for enrichment in installed.values()],
        },
        separators=(",", ":"),
        default=str,
    )


async def enrichment_options(datasette, actor, database, table, slug=None):
    try:
        db = await _target(datasette, actor, database, table)
    except EnrichmentToolError as ex:
        return _error(str(ex))
    installed = await get_enrichments(datasette)
    # Some models supply an empty string for an omitted optional argument.
    if isinstance(slug, str):
        slug = slug.strip() or None
    if slug is None:
        enrichments = installed.values()
    elif isinstance(slug, str) and slug in installed:
        enrichments = [installed[slug]]
    else:
        return await _unknown_enrichment(datasette, actor, db, table, installed)
    docs = await _describe_enrichments(datasette, actor, db, table, enrichments)
    return json.dumps(
        {
            "ok": True,
            # Agent may shorten long lists. Keep the full set of slugs discoverable.
            "slugs": [doc["slug"] for doc in docs],
            "columns": await db.table_columns(table),
            "enrichments": docs,
            "usage": "Use preview_enrichment when supports_preview is true, then show_enrichment_form for review. Both accept the same slug, options keyed by field name and optional Datasette column filters. Use choice values, arrays for multi-selects and booleans for checkboxes.",
        },
        separators=(",", ":"),
        default=str,
    )


def _pairs(values, *, fields=None, columns=None):
    if values is None:
        return []
    if not isinstance(values, dict):
        raise EnrichmentToolError("Use objects for options and filters.")
    pairs = []
    for key, value in values.items():
        if not isinstance(key, str):
            raise EnrichmentToolError("Use string keys.")
        if fields is not None:
            if key not in fields:
                raise EnrichmentToolError(
                    "Unknown or private field. Check enrichment_options for editable options."
                )
            field = fields[key]
            if field["type"] == "BooleanField":
                if not isinstance(value, bool):
                    raise EnrichmentToolError(f"Use true or false for {key}.")
                value = "y" if value else ""
            if isinstance(value, list) and not field.get("multiple"):
                raise EnrichmentToolError(f"Supply a single value for {key}.")
            if isinstance(value, dict) and field["type"] == "TextAreaField":
                value = json.dumps(value, separators=(",", ":"))
        elif key.startswith("_") or (
            key not in columns and key.rsplit("__", 1)[0] not in columns
        ):
            raise EnrichmentToolError(
                "Use table column filters such as country or qty__gte."
            )
        items = value if isinstance(value, list) else [value]
        if not items:
            if fields is None:
                raise EnrichmentToolError("A filter needs at least one value.")
            pairs.append((key, ""))
        for item in items:
            if not isinstance(item, (str, int, float)) or isinstance(item, bool):
                raise EnrichmentToolError(
                    "Use text or numbers for field and filter values."
                )
            if (
                fields is not None
                and "choices" in field
                and str(item) not in {choice["value"] for choice in field["choices"]}
            ):
                raise EnrichmentToolError(
                    f"Invalid choice for {key}. Check enrichment_options."
                )
            pairs.append((key, str(item)))
    return pairs


async def preview_enrichment(
    datasette, actor, database, table, slug, options=None, filters=None
):
    return await _form_tool(
        datasette, actor, database, table, slug, options, filters, preview=True
    )


async def show_enrichment_form(
    datasette, actor, database, table, slug, options=None, filters=None, *, context=None
):
    return await _form_tool(
        datasette,
        actor,
        database,
        table,
        slug,
        options,
        filters,
        preview=False,
        context=context,
    )


async def _form_tool(
    datasette, actor, database, table, slug, options, filters, *, preview, context=None
):
    # Validate the same public options and row selection for both tools.
    try:
        db = await _target(datasette, actor, database, table)
        if not isinstance(slug, str) or not re.fullmatch(
            r"[\w.-]+", slug, flags=re.ASCII
        ):
            return _error("Invalid enrichment slug.")
        installed = await get_enrichments(datasette)
        enrichment = installed.get(slug)
        if enrichment is None:
            return await _unknown_enrichment(datasette, actor, db, table, installed)
        try:
            doc = await _describe(datasette, actor, db, table, enrichment)
        except Exception:  # noqa: BLE001 - isolate third-party form errors
            return _error("This enrichment is unavailable for this table.")
        params = _pairs(options, fields=doc["fields"])
        if "lookup_targets" in doc and options and "lookup_column" in options:
            target = options.get(
                "lookup_table", doc["fields"]["lookup_table"].get("default")
            )
            columns = doc["lookup_targets"].get(target, {}).get("columns", [])
            if options["lookup_column"] not in columns:
                return _error(
                    "Choose a matching column from the selected lookup table."
                )
        query = _pairs(filters, columns=await db.table_columns(table))
    except EnrichmentToolError as ex:
        return _error(str(ex))

    if preview:
        if not doc["supports_preview"]:
            return _error(
                "This enrichment does not support previews. Use show_enrichment_form for review."
            )
        return await _preview(
            datasette, actor, database, table, slug, doc["fields"], params, query
        )

    # Count through Datasette itself so the scope matches the linked table.
    response = await datasette.client.get(
        datasette.urls.table(database, table, format="json"),
        params=query
        + [("_size", "1"), ("_extra", "count"), ("_nofacet", "1"), ("_nosuggest", "1")],
        actor=actor,
    )
    if response.status_code != 200:
        return _error("Cannot load this selection. Check the filters.")
    count = response.json().get("count")
    path = str(datasette.urls.table(database, table))
    if query:
        path += "?" + urlencode(query)
    path += "#enrich/" + slug
    if params:
        path += "?" + urlencode(params)
    scope = f"{database} / {table}"
    if count is not None:
        scope += f" · {count:,} row{'s' if count != 1 else ''}"
    html = Markup(
        '<p><a data-agent-panel-link href="{}"><strong>Review {}</strong></a>'
        " · {}<br><small>Review the settings before starting the job.</small></p>"
    ).format(path, enrichment.name, scope)
    result = {
        "ok": True,
        "path": path,
        "row_count": count,
        "_html": str(html),
        "message": "Share the review link with the user. No job started.",
    }
    # Datasette Agent opens _panel_url in interactive chat. Other clients
    # can still use the link, including all filters and form settings.
    if getattr(context, "supports_browser_tasks", False):
        result["_panel_url"] = path
        result["message"] = (
            "Form opened in the panel for the user to review. No job started."
        )
    return json.dumps(result)


async def _preview(datasette, actor, database, table, slug, fields, params, query):
    # The link only encodes overrides. A form submission includes checked
    # defaults and omits cleared multi-selects, even when the URL uses name=.
    supplied = {key for key, _ in params}
    body = [
        (key, value)
        for key, value in params
        if value or not fields[key].get("multiple")
    ]
    for key, field in fields.items():
        if key in supplied or not field.get("default"):
            continue
        if field["type"] == "BooleanField":
            body.append((key, "y"))
        elif field.get("multiple"):
            body.extend((key, value) for value in field["default"])

    # Use the dialog endpoint for actor checks, WTForms binding, sampling,
    # plugin errors and output limits. Never submit to the job endpoint.
    response = await datasette.client.post(
        datasette.urls.path(
            f"/-/enrich/{database}/{tilde_encode(table)}/{slug}/-/preview"
        ),
        params=query,
        content=urlencode(body),
        headers={"content-type": "application/x-www-form-urlencoded"},
        actor=actor,
    )
    if response.status_code in (401, 403):
        return _error("You cannot preview this selection.")
    content_type = response.headers.get("content-type", "")
    if response.status_code not in (200, 400) or "application/json" not in content_type:
        return _error("Could not preview this enrichment.")
    data = response.json()
    if response.status_code == 400:
        return _error(data["error"])
    if data is None:
        return _error(
            "No preview for these settings. Check enrichment_options and complete the form fields."
        )
    return json.dumps({"ok": True, **data}, separators=(",", ":"))
