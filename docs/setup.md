# Installation and setup

Install Datasette Enrichments in the same environment as Datasette.

```bash
datasette install datasette-enrichments
```

Enrichments are provided by Datasette plugins. The `datasette-enrichments` plugin includes **Resolve foreign keys**.

Here are two examples of plugins you can install to add more enrichments.

- [datasette-enrichments-re2](https://github.com/datasette/datasette-enrichments-re2) uses regular expressions to extract or replace text.
- [datasette-enrichments-opencage](https://github.com/datasette/datasette-enrichments-opencage) converts addresses to latitude and longitude. You’ll need an OpenCage API key.

Run either or both of these commands.

```bash
datasette install datasette-enrichments-re2
datasette install datasette-enrichments-opencage
```

Choose **Enrich selected data** from the table’s actions menu. If you installed the RE2 plugin, try **Regular expressions** and **Store first match in a single column**. The pattern `^([A-Za-z]+)-` extracts `TID` from `TID-001`.

Running an enrichment or viewing and managing its jobs requires `enrichments` and `view-database` on the database and `view-table` on the source table. The database’s job list and count include only jobs for tables you can view.

Grant `enrichments` to users you trust to run the installed plugins. An enrichment can write data and change the schema without separate `update-row` or `alter-table` permissions.

You can {ref}`run it against some data<usage>`.
