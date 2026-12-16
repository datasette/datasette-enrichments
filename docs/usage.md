(usage)=
# Running an enrichment

Enrichments are run against data in a Datasette table.

They can be executed against every row in a table, or you can filter that table first and then run the enrichment against the filtered results.

Start on the table page and filter it to just the set of rows that you want to enrich. Then click the cog icon near the table heading and select "Enrich selected data".

To enrich a single row, open its row page and select "Enrich this row" from the cog menu.

The dialog shows how many rows you have selected and lists the enrichments provided by installed plugins.

Select an enrichment, enter your settings and click "Enrich data" to start the enrichment running.

Enrichments can take between several seconds and several minutes to run, depending on the number of rows and the complexity of the enrichment.

## Linking to an enrichment

Copy the URL from your browser’s address bar to share the picker or the form with your current settings. Opening the link won't run the enrichment. Passwords, hidden fields and enrichment secrets are excluded from the link.

Add `#enrich` to a table or row URL to open the picker, or `#enrich/SLUG` to open a specific enrichment. With the example `uppercase` plugin installed, this link opens "Convert to uppercase" with two columns selected.

```text
/data/places?country=US#enrich/uppercase?columns=city&columns=state
```

The `?country=US` filter selects rows in the table. The options after `#enrich/uppercase?` fill in the form. Repeat a field name to select multiple values.

(usage-jobs)=
## Managing enrichment jobs

Each enrichment run triggers a **job** that is managed by Datasette.

Jobs are tracked in the `_enrichment_jobs` table in the same database as the table that is being enriched.

Select "Enrichment jobs" from the cog menu on a table page to see jobs for that table, or on a database page to see all jobs in that database.

Active jobs appear below the table tools, before any facets. Select "View job" to see progress, errors and the latest pagination cursor. You can pause, resume or cancel the job from this dialog.

Add `#enrichment-jobs` to a table or database URL to open the job list, or `#enrichment-jobs/1` to open job 1. Existing links to the standalone enrichment and job pages still work.

When the Datasette server restarts any running jobs will be automatically continued from where they left off.

