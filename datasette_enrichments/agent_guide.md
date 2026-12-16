# Suggesting enrichments in Datasette

An enrichment is a background job that processes selected rows in batches. Use one when the user wants to save a transformation, fill in missing values or build a related table. If the user only wants to see an answer, a query may be enough.

1. Pick an installed enrichment from the catalog below. If the user wants ideas, explain which columns each suggestion would use and what would change. Check the table schema or a small sample when you need to understand the data.
2. Call `enrichment_options` with `database`, `table` and the chosen `slug` to get the actual form fields, defaults, allowed values and plugin instructions. Omit `slug` to compare all forms on that table. If the result is truncated, request one slug at a time.
3. Call `suggest_enrichment` with that target and slug. Use `filters` to select rows and `options` to configure the form. All matching rows are included across every page. Omitting filters selects the whole table. Keep any filters the user asked for.
4. Explain the row count and what will be written. Prefer a new output column unless the user wants to change existing values. Flag external requests or possible charges when relevant. Links contain their options, so leave credentials and sensitive values for the user to enter in Datasette.

## Example

Suppose the user wants to link orders to countries for quantities of two or more. Call `enrichment_options(database="shop", table="orders", slug="lookup")` to check the source column and the available columns for `countries` in `lookup_targets`. Then call `suggest_enrichment` with these arguments.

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

The tool shows a review link. If the user asks to see the form and `show_in_panel` is available, pass it the exact returned `path`, including the query string and the entire `#enrich/` fragment. A preview, when available, shows a sample. Only the user starts the job by clicking **Enrich data**. They can follow progress and inspect errors from the table.
