# Using enrichments in Datasette

An enrichment is a background job that processes selected rows in batches. Use one when the user wants to save a transformation, fill in missing values or build a related table. If the user only wants to see an answer, a query may be enough.

1. Pick an installed enrichment from the catalog below. If the user only wants ideas, describe relevant enrichments and what each would change. Wait for them to choose before opening a form. Check the table schema or a small sample when you need to understand the data.
2. Call `enrichment_options` with `database`, `table` and the enrichment’s `slug` (its ID in the catalog) to get the actual form fields, defaults, allowed values and plugin instructions. Pass just `database` and `table` to compare all available forms. If the result is truncated, request one slug at a time.
3. If `supports_preview` is true, call `preview_enrichment` to check your settings on a sample. Inspect the rows, summary and any errors. Refine the options and retry as needed. For example, check that a regex extracts the intended text without a trailing delimiter. A sample cannot guarantee a match on every row.
4. When the user wants to review the form, call `show_enrichment_form` with the same arguments. Explain how many rows are selected and what will be written. Flag external requests or possible charges.

Use `filters` to select rows across all pages and `options` to configure the enrichment. Preserve the user’s filters. Omitting them selects the whole table. Leave credentials and sensitive values for the user to enter in Datasette.

## Example

Suppose the user wants to link orders to countries for quantities of two or more. Call `enrichment_options(database="shop", table="orders", slug="lookup")` to check the source column and the available columns for `countries` in `lookup_targets`. Try these arguments with `preview_enrichment`, then reuse them with `show_enrichment_form`.

```json
{
  "database": "shop",
  "table": "orders",
  "slug": "lookup",
  "filters": {"qty__gte": 2},
  "options": {
    "source_column": "country",
    "lookup_table": "countries",
    "lookup_column": "name",
    "output_column": "country_id"
  }
}
```

Use field names as option keys and the returned choice values, which can differ from their labels. Use arrays for multi-selects and booleans for checkboxes. Omit options to accept their defaults.

## Hand off for review

`show_enrichment_form` opens the prefilled dialog in interactive chat and includes a review link. If there is no panel, give the user the returned `path` unchanged, including its query string and `#enrich/` fragment. A preview, when available, shows a sample. The user can edit the settings and click **Enrich data** to start the job, then follow progress and inspect errors from the table.
