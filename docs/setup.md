# Installation and setup

Install Datasette Enrichments in the same environment as Datasette.

```bash
datasette install datasette-enrichments
```

**Resolve foreign keys** is included. To extract text or run search and replace with regular expressions, install [datasette-enrichments-re2](https://github.com/datasette/datasette-enrichments-re2).

```bash
datasette install datasette-enrichments-re2
```

Choose **Enrich selected data** from the table’s actions menu. For example, choose **Regular expressions** and **Store first match in a single column**. The pattern `^([A-Za-z]+)-` extracts `TID` from `TID-001`.

Running an enrichment or viewing and managing its jobs requires `enrichments` and `view-database` on the database and `view-table` on the source table. The database’s job list and count include only jobs for tables you can view.

Grant `enrichments` to users you trust to run the installed plugins. An enrichment can write data and change the schema without separate `update-row` or `alter-table` permissions.

You can {ref}`run it against some data<usage>`.
