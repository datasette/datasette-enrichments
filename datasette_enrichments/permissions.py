"""Permissions shared by the enrichment UI and Datasette Agent."""

import json

from datasette.resources import DatabaseResource, TableResource


async def can_enrich(datasette, actor, database, table=None):
    # The database-level enrichments action also requires view-database.
    if not await datasette.allowed(
        action="enrichments", actor=actor, resource=DatabaseResource(database)
    ):
        return False
    return table is None or await datasette.allowed(
        action="view-table", actor=actor, resource=TableResource(database, table)
    )


async def _permitted_tables(datasette, actor, database):
    """Get all viewable table and view names in one permission query."""
    sql, params = await datasette.allowed_resources_sql(
        action="view-table", actor=actor, parent=database
    )
    rows = await datasette.get_internal_database().execute(sql, params)
    return {row["child"] for row in rows}


async def visible_tables(datasette, actor, db):
    """Tables to offer in the UI, excluding views and hidden or internal tables."""
    names = await _permitted_tables(datasette, actor, db.name)
    names.intersection_update(await db.table_names())
    names.difference_update(await db.hidden_table_names())
    return {name for name in names if not name.startswith(("_enrichment_", "sqlite_"))}


async def jobs_filter(datasette, actor, database, table=None):
    """Scope job lists and counts after checking access to the requested resource."""
    if table is not None:
        return "database_name = ? and table_name = ? collate nocase", (database, table)
    # The permissions catalog and jobs live in different databases. Use a
    # single parameter even if the actor can see thousands of tables.
    names = await _permitted_tables(datasette, actor, database)
    return (
        "database_name = ? and table_name collate nocase in (select value from json_each(?))",
        (database, json.dumps(sorted(names))),
    )
