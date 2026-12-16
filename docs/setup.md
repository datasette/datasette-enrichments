# Installation and setup

To install the Datasette Enrichments plugin, run this:
```bash
datasette install datasette-enrichments
```
This plugin includes **Resolve foreign keys**. You can install additional enrichments such as [datasette-enrichments-jinja](https://github.com/datasette/datasette-enrichments-jinja) with the following command.

```bash
datasette install datasette-enrichments-jinja
```
Users with the `enrichments` permission (or the `--root` user) will then be able to select rows for enrichment using the cog actions menu on the table page.

You can {ref}`run it against some data<usage>`.
