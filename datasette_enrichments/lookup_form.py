"""The built-in foreign key resolver's form and read-only match preview."""

from collections import Counter

from datasette import Forbidden, Response
from datasette.resources import DatabaseResource, TableResource
from datasette.utils import escape_sqlite, tilde_decode
from wtforms import Form, SelectField, StringField
from wtforms.validators import ValidationError

from .lookup import lookup_matches, validate_lookup
from .preview import sample_rows
from .views import check_permissions


async def _check_source(datasette, db, table, actor):
    if not await datasette.allowed(
        action="view-database", actor=actor, resource=DatabaseResource(db.name)
    ) or not await datasette.allowed(
        action="view-table", actor=actor, resource=TableResource(db.name, table)
    ):
        raise Forbidden("Permission denied for this table")


async def _targets(datasette, db, table, actor):
    """Only show permitted tables with one declared primary key."""
    permitted = set()
    token = None
    while True:
        page = await datasette.allowed_resources(
            "view-table", actor, parent=db.name, limit=1000, next=token
        )
        permitted.update(resource.child for resource in page.resources)
        token = page.next
        if not token:
            break
    names = permitted.intersection(await db.table_names())
    names.difference_update(await db.hidden_table_names())
    names.discard(table)

    def inspect(conn):
        result = {}
        for name in sorted(names, key=str.lower):
            if name.startswith(("_enrichment_", "sqlite_")):
                continue
            info = conn.execute(f"pragma table_info({escape_sqlite(name)})").fetchall()
            pks = [col[1] for col in info if col[5]]
            if len(pks) == 1:
                result[name] = {
                    "pk": pks[0],
                    "columns": [col[1] for col in info],
                    "existing": [],
                }
        return result

    targets = await db.execute_fn(inspect)
    for fk in await db.foreign_keys_for_table(table):
        target = targets.get(fk["other_table"])
        if target and fk["other_column"] in (None, target["pk"]):
            target["existing"].append(fk["column"])
    return targets


async def lookup_form(datasette, db, table, request, post_vars):
    actor = request.actor if request else None
    await _check_source(datasette, db, table, actor)
    targets = await _targets(datasette, db, table, actor)
    columns = await db.table_columns(table)
    pks = await db.primary_keys(table)
    default_source = next((col for col in columns if col not in pks), None)
    default_target = next(
        (name for name, target in targets.items() if target["existing"]),
        next(iter(targets), None),
    )
    # Prefer a natural pair such as country / countries or author / authors.
    if default_target:
        for col in columns:
            stem = col.lower().removesuffix("_name").removesuffix("_code")
            if col not in pks and default_target.lower() in (
                stem,
                stem + "s",
                stem.removesuffix("y") + "ies",
            ):
                default_source = col
                break
    # Include all options in the original HTML so URL fragments can prefill
    # the dependent menu before the template script runs.
    choices = list(dict.fromkeys(col for t in targets.values() for col in t["columns"]))
    error = None
    if post_vars is not None:
        if post_vars.get("lookup_table") not in targets:
            error = "Choose an available lookup table."
        else:
            try:
                await validate_lookup(db, table, post_vars)
            except ValueError as ex:
                error = str(ex)

    class LookupForm(Form):
        lookup_targets = targets
        source_column = SelectField(
            "Match values from", choices=columns, default=default_source
        )
        lookup_table = SelectField(
            "Against table", choices=list(targets), default=default_target
        )
        lookup_column = SelectField("Matching column", choices=choices)
        output_column = StringField(
            "Foreign key column",
            description="Use an existing reference or enter a new column name. Only empty references are filled.",
        )

        def validate_output_column(form, field):
            if error:
                raise ValidationError(error)

    return LookupForm


async def preview(datasette, request):
    """Serve the original lookup-specific response for older clients."""
    database = request.url_vars["database"]
    table = tilde_decode(request.url_vars["table"])
    await check_permissions(datasette, request, database)
    if request.method != "POST":
        return Response.json({"error": "POST required"}, status=405)
    db = datasette.get_database(database)
    await _check_source(datasette, db, table, request.actor)
    config = await request.post_vars()
    try:
        rows = await sample_rows(datasette, request, database, table, 100)
        result = await lookup_preview(datasette, request, db, table, config, rows)
    except ValueError as ex:
        return Response.json({"error": str(ex)}, status=400)
    return Response.json(result, headers={"Cache-Control": "no-store"})


async def lookup_preview(datasette, request, db, table, config, rows):
    other = config.get("lookup_table")
    if not other or not await datasette.allowed(
        action="view-table",
        actor=request.actor,
        resource=TableResource(db.name, other),
    ):
        raise Forbidden("Permission denied for this table")
    pk, exists = await validate_lookup(db, table, config)
    source, output = config["source_column"], config["output_column"]
    keys = [
        row[source]
        for row in rows
        if row[source] is not None and row.get(output) is None
    ]
    matches = await lookup_matches(db, config, keys)
    counts = Counter()
    examples = []
    for key, found in zip(keys, matches):
        status = ("missing", "matched", "ambiguous")[len(found)]
        counts[status] += 1
        if len(examples) < 5:
            examples.append(
                {
                    "value": str(key)[:100],
                    "status": status,
                    "id": str(found[0])[:100] if len(found) == 1 else None,
                }
            )
    return {
        "pk": pk,
        "exists": exists,
        "sampled": len(rows),
        "skipped": len(rows) - len(keys),
        "counts": counts,
        "examples": examples,
    }
