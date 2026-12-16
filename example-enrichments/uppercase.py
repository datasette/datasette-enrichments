from datasette_enrichments import Enrichment
from datasette.database import Database
from typing import List
from wtforms import Form, SelectMultipleField
from wtforms.widgets import ListWidget, CheckboxInput
import asyncio


class MultiCheckboxField(SelectMultipleField):
    widget = ListWidget(prefix_label=False)
    option_widget = CheckboxInput()


class Uppercase(Enrichment):
    name = "Convert to uppercase"
    slug = "uppercase"
    description = "Convert selected columns to uppercase"
    runs_in_process = True

    async def get_config_form(self, db, table):
        choices = [(col, col) for col in await db.table_columns(table)]

        class ConfigForm(Form):
            columns = MultiCheckboxField("Columns", choices=choices)

        return ConfigForm

    async def preview_batch(self, db, rows, pks, config):
        from datasette_enrichments import Preview

        columns = config.get("columns") or []
        if not columns:
            return None
        # Use SQLite upper(), which handles non-ASCII text differently from Python.
        sql = "select " + ", ".join("upper(?)" for _ in columns)
        output = []
        for row in rows:
            result = (await db.execute(sql, [row[col] for col in columns])).first()
            output.append([row[pk] for pk in pks] + list(result))
        return Preview(columns=[*pks, *columns], rows=output)

    async def enrich_batch(
        self,
        datasette,
        db: Database,
        table: str,
        rows: List[dict],
        pks: List[str],
        config: dict,
        job_id: int,
        actor_id: str = None,
    ):
        columns = config.get("columns") or []
        if not columns:
            return
        wheres = " and ".join('"{}" = ?'.format(pk) for pk in pks)
        sets = ", ".join('"{}" = upper("{}")'.format(col, col) for col in columns)
        params = [[row[pk] for pk in pks] for row in rows]
        await db.execute_write_many(
            "update [{}] set {} where {}".format(table, sets, wheres), params
        )
        await asyncio.sleep(0.3)
