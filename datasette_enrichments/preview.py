"""Read-only previews for enrichments that opt in to live sampling."""

import dataclasses
import math

from datasette import Forbidden, NotFound, Response
from datasette.resources import DatabaseResource, TableResource
from datasette.utils import async_call_with_supported_arguments, tilde_decode
from wtforms import SelectField

from .utils import shareable_field
from .views import check_permissions, enrichment_filters, form_values


@dataclasses.dataclass
class Preview:
    """A sample of the output of an enrichment, returned by preview_batch().

    Each input may yield zero, one or many output rows.

    Attributes:
        columns: Headings in display order.
        rows: Output rows with one cell per column. Use None for SQL NULL.
        summary: Optional plain text describing the sample.
        errors: Optional mapping of 1-based input row numbers to plain-text
            error messages. These positions are independent of output order.
    """

    columns: list[str]
    rows: list[list[str | int | float | bool | bytes | None]]
    summary: str = ""
    errors: dict[int, str] = dataclasses.field(default_factory=dict)


MAX_ROWS = 10
MAX_COLUMNS = 12


def _cell(value):
    if isinstance(value, bytes):
        return "(binary)"
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if isinstance(value, int) and abs(value) >= 2**53:
        return str(value)  # Avoid rounding large identifiers in JavaScript.
    if value is None or isinstance(value, (int, float)):
        return value
    text = str(value)
    return text[:500] + "…" if len(text) > 500 else text


def _payload(preview, sampled):
    if preview is None:
        return None
    if not isinstance(preview, Preview):
        raise TypeError("preview_batch() must return a Preview or None")
    rows = preview.rows[:MAX_ROWS]
    if any(len(row) != len(preview.columns) for row in rows):
        raise TypeError("Each preview row must have one value per column")
    return {
        "sampled": sampled,
        "columns": [_cell(name) for name in preview.columns[:MAX_COLUMNS]],
        "rows": [[_cell(value) for value in row[:MAX_COLUMNS]] for row in rows],
        "summary": _cell(preview.summary),
        "errors": {
            i: _cell(preview.errors[i])
            for i in range(1, sampled + 1)
            if i in preview.errors
        },
        "more_rows": len(preview.rows) > MAX_ROWS,
        "more_columns": len(preview.columns) > MAX_COLUMNS,
    }


async def sample_rows(datasette, request, database, table, limit):
    # Fetch the same shape and filters as enrich_batch, as the current actor.
    params = enrichment_filters(request)
    params.extend(
        [
            ("_size", str(limit)),
            ("_shape", "objects"),
            ("_nocount", "1"),
            ("_nofacet", "1"),
            ("_nosuggest", "1"),
        ]
    )
    response = await datasette.client.get(
        datasette.urls.table(database, table, format="json"),
        params=params,
        actor=request.actor,
    )
    if response.status_code in (401, 403):
        raise Forbidden("You cannot preview this table.")
    if response.status_code != 200:
        raise ValueError("Could not load the selected rows.")
    return response.json()["rows"][:limit]


async def _config(enrichment, datasette, request, db, table):
    # Bind ordinary field values without the job secret or submission validators.
    form_class = await async_call_with_supported_arguments(
        enrichment.get_config_form,
        datasette=datasette,
        db=db,
        table=table,
        request=request,
        post_vars=None,
    )
    if not form_class:
        return {}
    form = form_class(await form_values(request))
    config = {}
    for field in form:
        if not shareable_field(field):
            continue
        if field.process_errors:
            raise ValueError(str(field.process_errors[0]))
        if isinstance(field, SelectField) and field.raw_data and field.validate_choice:
            try:
                field.pre_validate(form)
            except ValueError as ex:
                raise ValueError(
                    f"Choose a valid value for {field.label.text}."
                ) from ex
        config[field.name] = field.data
    return config


async def preview_view(datasette, request):
    from . import get_enrichments

    database = request.url_vars["database"]
    table = tilde_decode(request.url_vars["table"])
    await check_permissions(datasette, request, database)
    if request.method != "POST":
        return Response.json({"error": "POST required"}, status=405)
    await datasette.ensure_permission(
        action="view-database", actor=request.actor, resource=DatabaseResource(database)
    )
    await datasette.ensure_permission(
        action="view-table",
        actor=request.actor,
        resource=TableResource(database, table),
    )
    enrichment = (await get_enrichments(datasette)).get(request.url_vars["enrichment"])
    if not callable(getattr(enrichment, "preview_batch", None)):
        raise NotFound("This enrichment does not offer a preview.")
    db = datasette.get_database(database)
    headers = {"Cache-Control": "no-store"}
    try:
        config = await _config(enrichment, datasette, request, db, table)
        size = max(1, min(enrichment.preview_sample_size, 100))
        rows = await sample_rows(datasette, request, database, table, size)
        preview = await async_call_with_supported_arguments(
            enrichment.preview_batch,
            datasette=datasette,
            db=db,
            table=table,
            rows=rows,
            pks=await db.primary_keys(table) or ["rowid"],
            config=config,
            request=request,
            actor_id=(request.actor or {}).get("id"),
        )
    except ValueError as ex:
        return Response.json({"error": _cell(str(ex))}, status=400, headers=headers)
    return Response.json(_payload(preview, len(rows)), headers=headers)
