# Installation and setup

To install the Datasette Enrichments plugin, run this:
```bash
datasette install datasette-enrichments
```
This plugin includes **Resolve foreign keys**. You can install additional enrichments such as [datasette-enrichments-jinja](https://github.com/datasette/datasette-enrichments-jinja) with the following command.

```bash
datasette install datasette-enrichments-jinja
```
Choose **Enrich selected data** from the table’s actions menu. Running an enrichment or viewing and managing its jobs requires `enrichments` and `view-database` on the database and `view-table` on the source table. The database’s job list and count include only jobs for tables you can view.

Grant `enrichments` to users you trust to run the installed plugins. An enrichment can write data and change the schema without separate `update-row` or `alter-table` permissions.

You can {ref}`run it against some data<usage>`.
