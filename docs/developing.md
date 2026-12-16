# Developing a new enrichment

Enrichments are implemented as Datasette plugins.

An enrichment plugin should implement the `register_enrichments()` plugin hook, which should return a list of instances of subclasses of the `Enrichment` base class.

The function can also return an awaitable function which returns that list of instances. This is useful if your plugin needs to do some asynchronous work before it can return the list of enrichments.

## The plugin hook

Your enrichment plugin should register new enrichments using the `register_enrichments()` plugin hook:

```python
from datasette import hookimpl

@hookimpl
def register_enrichments():
    return [MyEnrichment()]
```
`register_enrichment()` can optionally accept a `datasette` argument. This can then be used to read plugin configuration or run database queries.

The plugin hook can return an awaitable function if it needs to do some asynchronous work before it can return the list of enrichments, for example:

```python
@hookimpl
def register_enrichments(datasette):
    async def inner():
        db = datasette.get_database("mydb")
        settings = [
            row["setting"]
            for row in await db.execute(
                "select setting from special_settings"
            )
        ]
        return [
            MyEnrichment(setting)
            for setting in settings
        ]
    return inner
```

## Enrichment subclasses

Most of the code you write will be in a subclass of `Enrichment`:

```python
from datasette_enrichments import Enrichment

class MyEnrichment(Enrichment):
    name = "Name of My Enrichment"
    slug = "my-enrichment"
    description = "One line description of what it does"
```
The `name`, `slug` and `description` attributes are required. They are used to display information about the enrichment to users.

Try to ensure your `slug` is unique among all of the other enrichments your users might have installed.

You can also set a `batch_size` attribute. This defaults to 100 but you can set it to another value to control how many rows are passed to your `enrich_batch()` method at a time. You may want to set it to 1 to process rows one at a time.

### initialize()

Your class can optionally implement an `initialize()` method. This will be called once at the start of each enrichment run.

This method is often used to prepare the database - for example, adding a new table column that the enrichment will then populate.

```python
async def initialize(
    self,
    datasette: Datasette,
    db: Database,
    table: str,
    config: dict
):
```
The named parameters passed to `initialize()` are all optional. If you declare them they will be passed as follows:

- `datasette` is the [Datasette instance](https://docs.datasette.io/en/stable/internals.html#datasette-class).
- `db` is the [Database instance](https://docs.datasette.io/en/stable/internals.html#database-class) for the database that the enrichment is being run against.
- `table` is the name of the table.
- `config` is a dictionary of configuration options that the user set for the enrichment, using the configuration form (if one was provided).

### enrich_batch()

You must implement the following method:

```python
async def enrich_batch(
    self,
    datasette: Datasette,
    db: Database,
    table: str,
    rows: List[dict],
    pks: List[str],
    config: dict,
    job_id: int,
    actor_id: str = None,
    activity=None,
) -> Optional[int]:
    # Enrichment logic goes here
```
Again, you can use just the subset of the named parameters that you need.

This method will be called multiple times, each time with a different list of rows.

It should perform whatever enrichment logic is required, using the `db` object ([documented here](https://docs.datasette.io/en/stable/internals.html#database-class)) to write any results back to the database.

`enrich_batch()` is an `async def` method, so you can use `await` within the method to perform asynchronous operations such as HTTP calls ([using HTTPX](https://www.python-httpx.org/async/)) or database queries.

The parameters available to `enrich_batch()` are as follows:

- `datasette` is the [Datasette instance](https://docs.datasette.io/en/stable/internals.html#datasette-class). You can use this to read plugin configuration, check permissions, render templates and more.
- `db` is the [Database instance](https://docs.datasette.io/en/stable/internals.html#database-class) for the database that the enrichment is being run against. You can use this to execute SQL queries against the database.
- `table` is the name of the table that the enrichment is being run against.
- `rows` is a list of dictionaries for the current batch, each representing a row from the table. These are the same shape as JSON dictionaries returned by the [Datasette JSON API](https://docs.datasette.io/en/stable/json_api.html). The batch size defaults to 100 but can be customized by your class.
- `pks` is a list of primary key column names for the table.
- `config` is a dictionary of configuration options that the user set for the enrichment, using the configuration form (if one was provided).
- `job_id` is a unique integer ID for the current job. This can be used to log additional information about the enrichment execution.
- `actor_id` is the ID of the actor (user) who initiated the enrichment, or `None` if no actor was authenticated. This can be used to implement per-actor budget checks.
- `activity` is a synchronous callback that accepts an input row and a short description of what happened to it.

Your method can optionally return an integer count of the number of rows that were successfully processed. You should do this if you are using the `.log_error()` method described below to track errors - that way the progress bar will be updated with the correct number of rows processed.

If you do not return a count, the system will assume that a call to `enrich_batch()` which did not raise an exception processed all of the rows that were passed to it.

#### Reporting row activity

For updates to the source table, Datasette Enrichments compares selected input rows with a single read by primary key after each batch. This reports changed column names without copying the values into the log. The comparison sees the final state of the source row, including changes from triggers or concurrent edits. It cannot detect writes to other tables or a value rewritten with the same value.

For a more useful description, call `activity(row, message)` with the original row dictionary after the write succeeds. For example, an enrichment that creates related rows could report how many it created.

```python
async def enrich_batch(self, db, rows, activity):
    for row in rows:
        count = await self.save_tags(db, row)
        activity(row, f"Wrote {count} tags")
```

The same callback is available as `self.activity` during the batch. The last message for a row wins. Errors recorded with `self.log_error()` take precedence. Rows without a message use the automatic comparison.

The log includes the primary key automatically. Use plain text and omit secrets and sensitive values. Messages are shortened to 160 characters and stored in the source database in `_enrichment_activity`. The runner keeps a bounded sample and saves it in the same transaction as the job cursor. Calling `activity()` does not issue a database query or send a browser update.

#### Pausing or cancelling the run

Code inside a `enrich_batch()` method can request that the run be paused or cancelled by raising special exceptions.

```python
async def enrich_batch(...):
    ...
    if no_tokens_left:
        raise self.Pause("Ran out of tokens")
```
Or to cancel the run entirely:
```python
raise self.Cancel("Code snippet did not compile")
```
Messages logged here will be visible on the job detail page.

### get_config_form()

The `get_config_form()` method can optionally be implemented to return a [WTForms](https://wtforms.readthedocs.io/) form class that the user can use to configure the enrichment.

This example defines a form with two fields: a `template` text area field and an `output_column` single line input:
```python
from wtforms import Form, StringField, TextAreaField
from wtforms.validators import DataRequired

# ...
    async def get_config_form(self):
        class ConfigForm(Form):
            template = TextAreaField(
                "Template",
                description='Template to use',
                default=default,
            )
            output_column = StringField(
                "Output column name",
                description="The column to store the output in - will be created if it does not exist.",
                validators=[DataRequired(message="Column is required.")],
                default="template_output",
            )
        return ConfigForm
```
The valid dictionary that is produced by filling in this form will be passed as `config` to both the `initialize()` and `enrich_batch()` methods.

The `get_config_form()` method can take the following optional named parameters:

- `datasette`: a [Datasette instance](https://docs.datasette.io/en/stable/internals.html#datasette-class)
- `db`: a [Database instance](https://docs.datasette.io/en/stable/internals.html#database-class)
- `table`: the string name of the table that the enrichment is being run against
- `request` provides the current request, including its actor, for forms that need to check permissions.
- `post_vars` provides the submitted form values as a `MultiParams` object on POST and is `None` on GET. Use it for asynchronous checks before constructing the form. The request body has already been read.

(preview-batch)=
### preview_batch()

Implement the optional `preview_batch()` method to show a live sample below your enrichment’s form. Datasette Enrichments fetches the sample and displays the result in the dialog and on the standalone page.

For example, an enrichment that splits a comma-separated list of tags into related rows can preview the output using the same `split_tags()` function as its job.

```python
    async def preview_batch(self, rows, config):
        from datasette_enrichments import Preview

        column = config.get("source_column")
        if not column:
            return None

        output = []
        errors = {}
        for index, row in enumerate(rows, start=1):
            try:
                tags = split_tags(row[column])
            except ValueError as ex:
                errors[index] = str(ex)
                continue
            output.extend([row["id"], tag] for tag in tags)

        return Preview(
            columns=["parent_id", "tag"],
            rows=output,
            summary=f"{len(output)} tags from {len(rows)} articles",
            errors=errors,
        )
```

#### The Preview dataclass

`datasette_enrichments.Preview` is a Python dataclass. The first two fields are required. The last two are optional.

| Field | Type | Meaning |
| --- | --- | --- |
| `columns` | `list[str]` | Column headings in display order. |
| `rows` | `list[list[str \| int \| float \| bool \| bytes \| None]]` | Output rows in display order. Each row has one cell per column. Use `None` for SQL NULL. Bytes are displayed as `(binary)`. |
| `summary` | `str` | Plain text describing what would happen to the sample. Defaults to an empty string. |
| `errors` | `dict[int, str]` | Plain-text error messages keyed by the **1-based input position** in `rows` passed to the method. Defaults to a new empty dictionary. |

One input can produce zero, one or many output rows. For example, if the first article has three tags and the second has malformed data, return three rows and use `errors={2: "Invalid tags"}`. Include key columns in your output when they help identify the source. For a summary alone, return `Preview(columns=[], rows=[], summary=...)`.

Return `None` to hide the panel while a required setting is empty. Raise `ValueError` with a short, user-facing message for a configuration problem. Use `errors` for individual inputs so people can still see the successful results. All content is rendered as text.

#### Inputs and limits

The method can request any subset of `rows`, `pks`, `config`, `db`, `table`, `datasette`, `request` and `actor_id` by name. There is no job ID. The first five matching rows are supplied as dictionaries, using the same filters and column names as `enrich_batch()`. Interactive sorting, pagination and column selection are ignored. `pks` is a list of key column names or `["rowid"]`. Set `preview_sample_size` on the class to sample more or fewer rows, up to 100.

`config` contains the current public WTForms field values, including repeated choices. Core binds the form and checks select choices without calling `form.validate()`. A field such as an output name can still be blank. Passwords, hidden controls, file inputs and enrichment secrets are excluded. Check the inputs you need and share read-only conversion functions between the preview and the job.

The preview runs automatically on opening a form, including a prefilled link, and after edits. Keep it fast and read-only. Never write data, make paid requests or run an unbounded user program here. A plugin that calls an external service could preview the prompt it would send. The method runs inside the Datasette process and the plugin is responsible for avoiding side effects. Check the requesting actor’s permissions before reading additional tables. Core checks the source table and the `enrichments` permission and never calls `initialize()`, `enrich_batch()` or `finalize()` for a preview.

The browser displays up to 10 output rows, 12 columns and 500 characters per cell. For potentially large expansions, compute a summary and return at most 11 rows so the UI can indicate that more results exist. Keep the summary specific to the sample.

### Documenting an enrichment for Datasette Agent

The optional `register_agent_tools` hook provides `enrichment_docs`, `enrichment_options` and `suggest_enrichment` when [datasette-agent](https://github.com/datasette/datasette-agent) is installed.

`enrichment_docs()` takes no arguments and returns a guide and the installed enrichments’ names, slugs, descriptions and optional `agent_docs`. It skips form construction.

`enrichment_options(database, table, slug=None)` returns the fields for one enrichment or all available enrichments on that table. It and `suggest_enrichment` use the form returned by `get_config_form()` with the current actor and `post_vars=None`. Keep that code read-only. Supply labels, descriptions, defaults and choices on your WTForms fields so Agent can discover them for the selected table.

Add an `agent_docs` string to your `Enrichment` subclass for details the form alone cannot convey, such as the syntax of a mapping or a relationship between fields.

```python
    agent_docs = (
        "Use {column_name} in template to interpolate a value from the row. "
        "For example, use {first_name} {last_name} with output_column set to full_name."
    )
```

Agent receives this text through `enrichment_docs` and `enrichment_options`. The suggestion tool takes `options` keyed by field name and optional `filters` keyed by Datasette column filter. Multi-selects use arrays and checkboxes use booleans. Password, hidden and secret fields are omitted. Keep credentials out of descriptions, defaults and examples.

Suggestions check field names and choices. Form validation and job initialization happen when the user submits the form.

### finalize()

Your class can optionally implement a `finalize()` method. This will be called once at the end of each enrichment run.

```python
async def finalize(self, datasette, db, table, config):
    # ...
```
Again, these named parameters are all optional:

- `datasette` is the [Datasette instance]
- `db` is the [Database instance](https://docs.datasette.io/en/stable/internals.html#database-class)
- `table` is the name of the table (a string)
- `config` is an optional dictionary of configuration options that the user set for the run

## Tracking errors

Errors that occur while running an enrichment are recorded in the `_enrichment_errors` table, with the following schema:

<!-- [[[cog
import cog, datasette_enrichments
cog.out(
    "```sql\n{}\n```".format(datasette_enrichments.CREATE_ERROR_TABLE_SQL.replace(
        ' if not exists', ''
    ))
)
]]] -->
```sql
create table _enrichment_errors (
    id integer primary key,
    job_id integer references _enrichment_jobs(id),
    created_at text,
    row_pks text, -- JSON list of row primary keys
    error text
)
```
<!-- [[[end]]] -->
If your `.enrich_batch()` raises any exception, all of the IDs in that batch will be marked as errored in this table.

Alternatively you can catch errors for individual rows within your `enrich_batch()` method and record them yourself using the `await self.log_error()` method, which has the following signature:

```
async def log_error(
    self, db: Database, job_id: int, ids: List[IdType], error: str
)
```
Call this with a reference to the current database, the job ID, a list of row IDs (which can be strings, integers or tuples for compound primary key tables) and the error message string.

If you set `log_traceback = True` on your `Enrichment` class a full stacktrace for the most recent exception will be recorded in the database table in addition to the string error message. This is useful during plugin development:

```python
class MyEnrichment(Enrichment):
    ...
    log_traceback = True
```

## Enrichments that use secrets such as API keys

Enrichments often need to access external APIs, for things like geocoding addresses or accessing Large Language Models. These APIs frequently need some kind of API key.

The enrichments system can work in combination with the [datasette-secrets](https://datasette.io/plugins/datasette-secrets) plugin to manage secret API keys needed for different services.

Examples of enrichments that use this mechanism include [datasette-enrichments-opencage](https://datasette.io/plugins/datasette-enrichments-opencage) and [datasette-enrichments-gpt](https://datasette.io/plugins/datasette-enrichments-gpt).

To define a secret that your plugin needs, add the following code:

```python
from datasette_enrichments import Enrichment
from datasette_secrets import Secret

# Then later in your enrichments class
class TrainEnthusiastsEnrichment(Enrichment):
    name = "Train Enthusiasts"
    slug = "train-enthusiasts"
    description = "Enrich with extra data from the Train Enthusiasts API"
    secret = Secret(
        name="TRAIN_ENTHUSIASTS_API_KEY",
        description="An API key from train-enthusiasts.doesnt.exist",
        obtain_url="https://train-enthusiasts.doesnt.exist/api-keys",
        obtain_label="Get an API key"
    )
```
Configuring your enrichment like this will result in the following behavior:

- If a user sets a `DATASETTE_SECRETS_TRAIN_ENTHUSIASTS_API_KEY` environment variable, that value will be used as the API key. You should mention this in your enrichment's documentation.
- Otherwise, if the user has configured [datasette-secrets](https://datasette.io/plugins/datasette-secrets) to store secrets in the database, admin users with the `manage-secrets` permission will get the option to set that secret as part of the Datasette web UI.
- If neither of the above are true, any time any user tries to run this enrichment they will be prompted to specify a secret which will be used for that run but will not be stored outside of memory used by the code that runs the enrichment.

With a secret configured in this way, your various class methods such as `initialize()`, `enrich_batch()` and `finalize()` can access the secret value using `await self.get_secret(datasette)` like this:

```python
api_key = await self.get_secret(datasette, config)
```
You must pass both the `datasette` and the `config` arguments that were passed to those methods.

## Writing tests for enrichments

Take a look at the [test suite for datasette-enrichments-opencage](https://github.com/datasette/datasette-enrichments-opencage/blob/main/tests/test_enrichments_opencage.py) for an example of how to test an enrichment.

You can use the `datasette_enrichments.wait_for_job()` utility function to avoid having to run a polling loop in your tests to wait for the enrichment to complete.

Here's an example test for an enrichment, using `datasette.client.post()` to start the enrichment running:

```python
from datasette.app import Datasette
from datasette_enrichments.utils import wait_for_job
import pytest
import sqlite3

@pytest.mark.asyncio
async def test_enrichment(tmpdir):
    db_path = str(tmpdir / "demo.db")
    datasette = Datasette([db_path])
    db = sqlite3.connect(db_path)
    with db:
        db.execute("create table if not exists news (body text)")
        for text in ("example a", "example b", "example c"):
            db.execute("insert into news (body) values (?)", [text])

    # Sign in as root
    cookies = {"ds_actor": datasette.sign({"a": {"id": "root"}}, "actor")}

    # Execute the enrichment
    response = await datasette.client.post(
        "/-/enrich/demo/news/name-of-enrichment",
        data={
            "source_column": "body",
        },
        cookies=cookies,
    )
    assert response.status_code == 302

    # Get the job_id so we can wait for it to complete
    job_id = response.headers["Location"].split("=")[-1]
    await wait_for_job(datasette, job_id, database="demo", timeout=1)
    db = datasette.get_database("demo")
    jobs = await db.execute("select * from _enrichment_jobs")
    job = dict(jobs.first())
    assert job["status"] == "finished"
    assert job["enrichment"] == "name-of-enrichment"
    assert job["done_count"] == 3
    results = await db.execute("select * from news order by body")
    rows = [dict(r) for r in results.rows]
    assert rows == [
        {"body": "example a transformed"},
        {"body": "example b transformed"},
        {"body": "example c transformed"}
    ]
```

The full signature for `wait_for_job()` is:

```python
async def wait_for_job(
    datasette: Datasette,
    job_id: int,
    database: Optional[str] = None,
    timeout: Optional[int] = None,
):
```
The `timeout` argument to `wait_for_job()` is optional - this will cause the test to fail if the job does not complete within the specified number of seconds.

If you omit the `database` name the single first database will be used, which is often the right thing to do for tests.
