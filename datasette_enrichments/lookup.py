from datasette.utils import decode_write_json_cell, escape_sqlite

from . import Enrichment, Preview
from .utils import pks_for_rows


async def validate_lookup(db, table, config):
    """Check the mapping without writes. Return (lookup PK name, output exists)."""
    for field in ("source_column", "lookup_table", "lookup_column", "output_column"):
        value = config.get(field)
        if not isinstance(value, str) or not value.strip() or "\0" in value:
            raise ValueError(f"Choose a valid {field.replace('_', ' ')}.")
    other = config["lookup_table"]
    if not await db.table_exists(other):
        raise ValueError("Choose an existing lookup table.")
    pks = await db.primary_keys(other)
    if len(pks) != 1:
        raise ValueError("The lookup table must have a single-column primary key.")
    pk = pks[0]
    if config["lookup_column"] not in await db.table_columns(other):
        raise ValueError("Choose a column in the lookup table.")
    columns = {col.name: col for col in await db.table_column_details(table)}
    if config["source_column"] not in columns:
        raise ValueError("Choose a column in the source table.")
    source_pks = await db.primary_keys(table)
    if not source_pks and any(name.lower() == "rowid" for name in columns):
        raise ValueError("The source table hides its rowid and has no primary key.")

    output = config["output_column"]
    protected = [*source_pks, config["source_column"], "rowid", "_rowid_", "oid"]
    if table == other:
        protected.append(config["lookup_column"])
    if output.lower() in {name.lower() for name in protected}:
        raise ValueError("Choose a separate output column.")
    if output.lower() not in {name.lower() for name in columns}:
        return pk, False
    if output not in columns or getattr(columns[output], "generated", None):
        raise ValueError("Choose a writable output column using its exact name.")
    references = [
        fk
        for fk in await db.foreign_keys_for_table(table)
        if fk["column"].lower() == output.lower()
    ]
    if not references or any(
        fk["other_table"].lower() != other.lower()
        or (fk["other_column"] or pk).lower() != pk.lower()
        for fk in references
    ):
        raise ValueError(f"Existing column {output!r} must reference {other}.{pk}.")
    return pk, True


def _activity_value(value):
    if isinstance(value, bytes):
        return f"({len(value):,} B)"
    text = str(value)
    return text if len(text) <= 60 else text[:59] + "…"


async def lookup_matches(db, config, keys):
    """Return up to two matching primary keys per input value. Two means ambiguous."""
    if not keys:
        return []
    table = config["lookup_table"]
    (pk,) = await db.primary_keys(table)
    # Let SQLite apply the column affinity, collation and indexes. Run the
    # entire batch on one reader, stopping each search at the second hit.
    pk = escape_sqlite(pk)
    column = escape_sqlite(config["lookup_column"])
    sql = (
        f"select m.{pk} from main.{escape_sqlite(table)} as m "
        f"where m.{column} = ? and m.{pk} is not null limit 2"
    )

    def find_matches(conn):
        return [
            (
                [row[0] for row in conn.execute(sql, (decode_write_json_cell(key),))]
                if key is not None
                else []
            )
            for key in keys
        ]

    return await db.execute_fn(find_matches)


class Lookup(Enrichment):
    name = "Resolve foreign keys"
    slug = "lookup"
    description = "Match values against another table and fill in missing foreign keys."

    agent_docs = (
        "Set source_column, lookup_table, lookup_column and output_column. "
        "Choose a lookup_column from that table's columns in lookup_targets. "
        "A unique match fills an empty reference with the target primary key. "
        "Pick an existing reference or a new column name. The job preserves "
        "source values and logs missing and ambiguous matches as errors."
    )

    async def get_config_form(self, datasette, db, table, request=None, post_vars=None):
        from .lookup_form import lookup_form

        return await lookup_form(datasette, db, table, request, post_vars)

    preview_sample_size = 100

    async def preview_batch(self, datasette, request, db, table, config, rows):
        from .lookup_form import lookup_preview

        if not all(
            config.get(field)
            for field in (
                "source_column",
                "lookup_table",
                "lookup_column",
                "output_column",
            )
        ):
            return None
        result = await lookup_preview(datasette, request, db, table, config, rows)
        action = "Fill empty values in" if result["exists"] else "Add"
        output = config["output_column"]
        target = f"{config['lookup_table']}.{result['pk']}"
        counts = result["counts"]
        parts = [f"{counts['matched']} matched"]
        for label in ("missing", "ambiguous"):
            if counts[label]:
                parts.append(f"{counts[label]} {label}")
        if result["skipped"]:
            parts.append(f"{result['skipped']} skipped")
        problems = {"missing": "No match", "ambiguous": "Multiple matches"}
        return Preview(
            columns=[config["source_column"], output],
            rows=[
                [example["value"], problems.get(example["status"], example["id"])]
                for example in result["examples"]
            ],
            summary=f"{action} {output} referencing {target}\n" + " · ".join(parts),
        )

    async def initialize(self, db, table, config):
        pk, exists = await validate_lookup(db, table, config)
        if exists:
            return
        other = config["lookup_table"]
        columns = await db.table_column_details(other)
        declared = next(col.type for col in columns if col.name == pk)
        await db.execute_write(
            f"alter table main.{escape_sqlite(table)} "
            f"add column {escape_sqlite(config['output_column'])} "
            f"{escape_sqlite(declared or 'BLOB')} "
            f"references {escape_sqlite(other)}({escape_sqlite(pk)})"
        )

    async def enrich_batch(self, db, table, rows, pks, config, job_id, activity=None):
        source = config["source_column"]
        output = config["output_column"]
        pending, messages = {}, {}
        for i, row in enumerate(rows):
            if row.get(output) is not None:
                messages[i] = f"Skipped · {output} already set"
            elif row[source] is None:
                messages[i] = f"Skipped · {source} is NULL"
            else:
                pending[i] = row[source]
        matches = await lookup_matches(db, config, pending.values())
        updates, missing, ambiguous, unkeyed = {}, [], [], []
        for i, found in zip(pending, matches):
            row = rows[i]
            if any(row[pk] is None for pk in pks):
                unkeyed.append(row)
            elif not found:
                missing.append(row)
            elif len(found) > 1:
                ambiguous.append(row)
            else:
                updates[i] = [found[0], decode_write_json_cell(row[source])] + [
                    decode_write_json_cell(row[pk]) for pk in pks
                ]
        if updates:
            # Guard against source edits and filled destinations since the read.
            where = " and ".join(f"{escape_sqlite(pk)} = ?" for pk in pks)
            target = escape_sqlite(output)
            sql = (
                f"update main.{escape_sqlite(table)} set {target} = ? "
                f"where {target} is null and {escape_sqlite(source)} = ? and {where}"
            )
            if activity is None:
                await db.execute_write_many(sql, updates.values())
            else:
                # Get each guarded UPDATE's outcome in one write transaction.
                def apply(conn):
                    return [
                        conn.execute(sql, params).rowcount
                        for params in updates.values()
                    ]

                other = config["lookup_table"]
                (pk,) = await db.primary_keys(other)
                changed = await db.execute_write_fn(apply)
                for i, count in zip(updates, changed):
                    key, value = updates[i][:2]
                    messages[i] = (
                        f"{_activity_value(value)} → {other}.{pk} {_activity_value(key)}"
                        if count
                        else "Skipped · row changed"
                    )
        lookup = f"{config['lookup_table']}.{config['lookup_column']}"
        successes = len(rows)
        for errors, reason in (
            (missing, f"No matching row in {lookup}"),
            (ambiguous, f"Multiple matching rows in {lookup}"),
            (unkeyed, "Source row has a NULL primary key"),
        ):
            if errors:
                await self.log_error(db, job_id, pks_for_rows(errors, pks), reason)
                successes -= len(errors)
        if activity is not None:
            for i, row in enumerate(rows):
                if i in messages:
                    activity(row, messages[i])
        return successes
