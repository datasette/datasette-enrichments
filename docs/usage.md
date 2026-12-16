(usage)=
# Running an enrichment

Enrichments are run against data in a Datasette table.

They can be executed against every row in a table, or you can filter that table first and then run the enrichment against the filtered results.

Start on the table page and filter it to just the set of rows that you want to enrich. Then click the cog icon near the table heading and select "Enrich selected data".

To enrich a single row, open its row page and select "Enrich this row" from the cog menu.

The dialog shows how many rows you have selected and lists the built-in **Resolve foreign keys** enrichment and any additional enrichments provided by installed plugins.

Select an enrichment and enter your settings. Enrichments with a **Preview** show sample results as you edit the form. The preview normally uses the first five matching rows. For example, an enrichment that expands a JSON array can show several output rows per input. The preview shows up to ten output rows and flags any errors by position in the input sample.

Click **Enrich data** to start the job for the full selection.

Enrichments can take between several seconds and several minutes to run, depending on the number of rows and the complexity of the enrichment.

## Resolve foreign keys

Suppose your `orders` table has a `country` text column and your `countries` table has an `id` primary key and a `name` column. Choose **Resolve foreign keys** on `orders`, match `country` against `countries.name` and enter `country_id` for the foreign key column. The preview shows up to five examples and counts matches, misses and ambiguous values in a sample of up to 100 selected rows.

The enrichment adds `country_id` with a `REFERENCES countries(id)` constraint, or fills it if it already references that key. The referenced table must be in the same database and have a single-column primary key. The actor must be able to view both tables as well as run enrichments.

Only a unique match fills a missing reference. The lookup uses SQLite equality and respects the matching column's collation. Add an index on the matching column for large tables. Null source values and existing references are left alone. Missing and multiple matches are logged as row errors so you can correct the data and rerun the job. The original text is preserved.

A link to this configuration looks like this.

```text
/shop/orders#enrich/lookup?source_column=country&lookup_table=countries&lookup_column=name&output_column=country_id
```

## Linking to an enrichment

Copy the URL from your browser’s address bar to share the picker or the form with your current settings. Opening the link won't run the enrichment. Passwords, hidden fields and enrichment secrets are excluded from the link.

Add `#enrich` to a table or row URL to open the picker, or `#enrich/SLUG` to open a specific enrichment. With the example `uppercase` plugin installed, this link opens "Convert to uppercase" with two columns selected.

```text
/data/places?country=US#enrich/uppercase?columns=city&columns=state
```

The `?country=US` filter selects rows in the table. The options after `#enrich/uppercase?` fill in the form. Repeat a field name to select multiple values.

## Opening a form with Datasette Agent

If you also have [datasette-agent](https://github.com/datasette/datasette-agent) installed, you can ask it to prepare an enrichment. For example, try “On shop.orders, match country to countries.name and fill country_id for orders where qty is at least 2. Show me the form.”

Agent can call `enrichment_docs()` to learn how enrichments work and see a catalog of installed enrichments. This guide is available if you can enrich at least one visible table. It loads only when requested.

Agent can call `enrichment_options(database="shop", table="orders")` to see all available forms for that table. Adding `slug="lookup"` returns just the **Resolve foreign keys** form, including the source columns and lookup tables you can choose.

Agent can use `preview_enrichment` to check a sample before showing you the form. With [datasette-enrichments-re2](https://github.com/datasette/datasette-enrichments-re2) installed, try “Extract the letters before the hyphen in `sku` into a new `sku_prefix` column. Check that `TID-001` gives `TID`, then show me the form.”

`show_enrichment_form` opens the prefilled dialog in Agent’s panel and includes a **Review** link in chat. Check the selected rows and settings in the dialog, enter any required secrets there, then click **Enrich data** to start the job. All four tools respect your Datasette permissions.

(usage-jobs)=
## Managing enrichment jobs

Each enrichment run triggers a **job** that is managed by Datasette.

Jobs are tracked in the `_enrichment_jobs` table in the same database as the table that is being enriched.

Select "Enrichment jobs" from the cog menu on a table page to see jobs for that table, or on a database page to see all jobs in that database.

Active jobs appear below the table tools, before any facets. Select "View job" to see progress, errors and the latest pagination cursor. You can pause, resume or cancel the job from this dialog.

Select **Cancelled · See why** on the table page or in the jobs list to open the job and read the reason for cancellation.

The four lines under the progress bar show recent rows and what happened to them. Select **Hide log** to collapse the log while the job continues. The log closes automatically when the job finishes. Select **Show log** to see the latest rows at any time.

Open **View job** and expand **Activity** to see the saved rows in order. Jobs of up to 100 rows keep every row, even if they finish before the first refresh. Larger jobs keep examples spread across the job, the last 10 rows and up to 10 extra examples of errors. The error count links to the full list of errors for that job.

Add `#enrichment-jobs` to a table or database URL to open the job list, or `#enrichment-jobs/1` to open job 1. Existing links to the standalone enrichment and job pages still work.

When the Datasette server restarts any running jobs will be automatically continued from where they left off.

