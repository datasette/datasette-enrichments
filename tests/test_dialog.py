"""Run with uv run --with playwright pytest tests/test_dialog.py (requires Chromium)."""

import pytest
import pytest_asyncio

from datasette_enrichments.utils import wait_for_job

playwright = pytest.importorskip("playwright.async_api")
expect = playwright.expect
pytest_plugins = ("test_enrichments",)
pytestmark = pytest.mark.asyncio
DATABASE = "http://localhost/data"
TABLE = DATABASE + "/t"


@pytest_asyncio.fixture
async def page(datasette):
    # Serve the real HTML, scripts and form submissions without opening a port.
    async def serve(route):
        request = route.request
        response = await datasette.client.request(
            request.method,
            request.url.removeprefix("http://localhost"),
            actor={"id": "root"},
            headers=request.headers,
            content=request.post_data_buffer,
        )
        await route.fulfill(
            status=response.status_code,
            headers=dict(response.headers),
            body=response.content,
        )

    async with playwright.async_playwright() as pw:
        browser = await pw.chromium.launch()
        page = await browser.new_page()
        page.set_default_timeout(5000)
        await page.route("**/*", serve)
        yield page
        await browser.close()


async def test_enrichment_link(page, datasette):
    await page.goto(TABLE + "#enrich/uppercasedemo?columns=s")
    dialog = page.locator("dialog.enrichment-dialog")
    await expect(dialog).to_be_visible()
    await expect(dialog.get_by_role("checkbox", name="s")).to_be_checked()
    await expect(dialog.get_by_role("checkbox", name="id")).not_to_be_checked()
    await dialog.get_by_role("checkbox", name="id").check()
    await expect(page).to_have_url(TABLE + "#enrich/uppercasedemo?columns=id&columns=s")
    await page.reload()
    await expect(dialog.get_by_role("checkbox", checked=True)).to_have_count(2)
    assert not hasattr(datasette, "_initialize_called_with")
    await page.keyboard.press("Escape")
    await expect(page).to_have_url(TABLE)


@pytest.mark.parametrize(
    "url",
    [TABLE + "#enrich/secretreplace", "http://localhost/-/enrich/data/t/secretreplace"],
)
async def test_mobile_field_sizes(page, monkeypatch, url):
    monkeypatch.delenv("DATASETTE_SECRETS_STRING_SECRET", raising=False)
    await page.set_viewport_size({"width": 390, "height": 844})
    await page.goto(url)
    form = page.locator("form.enrichment-form")
    await expect(form.locator('input[type="password"]')).to_be_visible()
    for selector in ('input[type="text"]', 'input[type="password"]', "select"):
        await expect(form.locator(selector)).to_have_css("font-size", "16px")


async def test_enrichment_history(page):
    table = TABLE + "?id=1"
    await page.goto(table)
    await page.locator(".page-action-menu summary").click()
    await page.get_by_role("menuitem", name="Enrich selected data").click()
    dialog = page.locator("dialog.enrichment-dialog")
    link = dialog.get_by_role("link", name="Convert to uppercase")
    await expect(page).to_have_url(table + "#enrich")
    await expect(dialog).to_contain_text("1 row selected")
    await link.click()
    checkbox = dialog.get_by_role("checkbox", name="s")
    await checkbox.check()
    await expect(page).to_have_url(table + "#enrich/uppercasedemo?columns=s")
    await page.go_back()
    await expect(link).to_be_visible()
    await page.go_forward()
    await expect(checkbox).to_be_checked()
    await dialog.get_by_role("button", name="Cancel").click()
    await expect(dialog).not_to_be_visible()
    await expect(page).to_have_url(table)


async def test_typing_batches_fragment_updates(page):
    await page.clock.install(time="2026-01-01T00:00:00Z")
    url = TABLE + "?id=1#enrich/secretreplace?column=s"
    await page.goto(url)
    field = page.locator('#enrichment-form [name="string"]')
    await field.focus()
    await page.clock.pause_at("2026-01-01T00:01:00Z")

    # Firefox logs even replaceState URLs, so history.length alone misses this.
    await field.press_sequentially("first_match")
    assert page.url == url
    await page.clock.fast_forward(1000)
    await expect(page).to_have_url(url + "&string=first_match")

    await field.fill("second")
    await field.blur()
    assert page.url == url + "&string=second"

    # Navigating while an edit is pending must leave the new link intact.
    await field.fill("pending")
    await page.goto(url + "&string=other")
    await expect(field).to_have_value("other")
    await page.clock.fast_forward(1000)
    await expect(page).to_have_url(url + "&string=other")


async def test_secret_not_loaded_from_link_or_shared(page, datasette, monkeypatch):
    monkeypatch.delenv("DATASETTE_SECRETS_STRING_SECRET", raising=False)
    url = TABLE + "#enrich/secretreplace?column=s&string=hello"
    await page.goto(url + "&enrichment_secret=from-link")
    dialog = page.locator("dialog.enrichment-dialog")
    password = dialog.locator('input[type="password"]')
    await expect(password).to_have_value("")
    await expect(page).to_have_url(url)
    await page.keyboard.press("Escape")
    await expect(page).to_have_url(TABLE)
    await page.goto(url)
    await expect(dialog.locator('[name="column"]')).to_have_value("s")
    await expect(dialog.locator('[name="string"]')).to_have_value("hello")
    # Spaces pass native required validation but fail WTForms DataRequired.
    submit = dialog.get_by_role("button", name="Enrich data")
    await password.fill("   ")
    await submit.click()
    await expect(dialog.get_by_role("alert")).to_contain_text("Secret is required.")
    await expect(password).to_be_focused()
    await expect(dialog.locator('[name="string"]')).to_have_value("hello")
    await password.fill("replacement")
    await expect(page).to_have_url(url)
    assert not await datasette.get_database("data").table_exists("_enrichment_jobs")

    await submit.click()
    await expect(dialog).not_to_be_visible()
    await wait_for_job(datasette, 1, "data", timeout=3)
    db = datasette._test_db
    assert db.execute("select count(*) from _enrichment_jobs").fetchone() == (1,)
    assert db.execute("select s from t order by id").fetchall() == [
        ("replacement",),
        ("goodbye",),
    ]


async def test_enrichment_jobs(page, datasette):
    response = await datasette.client.post(
        "/-/enrich/data/t/uppercasedemo?id=1",
        actor={"id": "root"},
        data={"columns": "s"},
    )
    assert response.status_code == 302
    await wait_for_job(datasette, 1, "data", timeout=3)

    for url in (TABLE, DATABASE):
        await page.goto(url)
        menu = page.locator(".page-action-menu summary")
        await menu.click()
        await page.get_by_role("menuitem", name="Enrichment jobs").click()
        dialog = page.locator("dialog.enrichment-dialog")
        job = dialog.get_by_role("link", name="Convert to uppercase")
        await expect(page).to_have_url(url + "#enrichment-jobs")
        await job.click()
        await expect(page).to_have_url(url + "#enrichment-jobs/1")
        await expect(dialog).to_contain_text("id=1")
        await expect(dialog.get_by_role("progressbar")).to_have_attribute(
            "aria-valuenow", "100"
        )
        await dialog.get_by_role("button", name="Back").click()
        await expect(page).to_have_url(url + "#enrichment-jobs")
        await expect(job).to_be_visible()
        await dialog.get_by_role("button", name="Close").click()
        await expect(dialog).not_to_be_visible()
        await expect(page).to_have_url(url)
        await expect(menu).to_be_focused()


async def test_job_error_count_links(page, datasette):
    await datasette.client.post(
        "/-/enrich/data/has_50_rows/haserrors", actor={"id": "root"}
    )
    await wait_for_job(datasette, 1, "data", timeout=3)
    await page.goto(DATABASE + "/has_50_rows?_enrichment_job=1")
    errors = "/data/_enrichment_errors?_sort_desc=id&job_id=1"

    async def check_count(container):
        link = container.get_by_role("link", name="10 errors", exact=True)
        await expect(link).to_have_attribute("href", errors)
        await expect(link).to_have_css("color", "rgb(170, 41, 33)")
        await expect(link).to_have_css("text-decoration-line", "underline")
        return link

    panel = page.locator(".enrichment-progress")
    await check_count(panel)
    await panel.get_by_role("link", name="View job").click()
    await check_count(page.locator(".enrichment-job-detail"))
    await page.get_by_role("button", name="Back", exact=True).click()
    link = await check_count(page.locator(".enrichment-job-list"))
    await link.click()
    await expect(page).to_have_url("http://localhost" + errors)
    # Each logged error record covers two failed rows.
    await expect(page.locator("table.rows-and-columns tbody tr")).to_have_count(5)


async def test_live_job_cursor(page, datasette):
    await datasette.client.post(
        "/-/enrich/data/has_50_rows/queue", actor={"id": "root"}
    )
    queue = datasette.enrichment_queue
    await page.goto(DATABASE + "/has_50_rows")
    panel = page.locator(".table-tools + .enrichment-progress")
    await expect(panel).to_be_visible()
    await panel.get_by_role("link", name="View job").click()
    dialog = page.locator("dialog.enrichment-dialog")
    cursor = dialog.locator("dt", has_text="Next cursor").locator("+ dd")
    await expect(dialog).to_contain_text("0 of 50 rows processed")
    await expect(cursor).to_have_count(0)
    for n in (1, 2):
        await queue.put(str(n))
        await expect(cursor).to_have_text(str(n))
        await expect(dialog).to_contain_text(f"{n} of 50 rows processed")
        await expect(dialog.locator(".enrichment-history li")).to_have_count(n)
    for n in range(3, 51):
        await queue.put(str(n))
    await expect(dialog).to_contain_text("50 of 50 rows processed")
    await expect(dialog.locator(".enrichment-history li")).to_have_count(50)
    await expect(cursor).to_have_count(0)
    await expect(panel).to_contain_text("Finished")


async def test_row_action(page):
    await page.goto(DATABASE + "/foo~2Fbar/1")
    await page.locator(".page-action-menu summary").click()
    await page.get_by_role("menuitem", name="Enrich this row").click()
    dialog = page.locator("dialog.enrichment-dialog")
    await expect(dialog).to_contain_text("1 row selected")
    await dialog.get_by_role("link", name="Calculate a hash for each row").click()
    await expect(dialog.get_by_role("button", name="Enrich data")).to_be_enabled()
    await expect(dialog).to_contain_text("1 row selected")


async def test_cancelled_status_links_to_reason(page, datasette):
    await datasette.client.post(
        "/-/enrich/data/has_50_rows/queue", actor={"id": "root"}
    )
    url = DATABASE + "/has_50_rows?_enrichment_job=1"
    await page.goto(url)
    panel = page.locator(".enrichment-panel")
    await expect(panel).to_contain_text("Running")
    await datasette.enrichment_queue.put("cancel")
    dialog = page.locator("dialog.enrichment-dialog")

    async def check_link(container, href):
        link = container.get_by_role("link", name="Cancelled · See why")
        await expect(link).to_have_attribute("href", href)
        await expect(link).to_have_css("text-decoration-line", "underline")
        await expect(container).not_to_contain_text("cancel message")
        return link

    # A job can be cancelled during polling or before the redirect completes.
    for source in ("poll", "reload", "list"):
        if source == "reload":
            await page.goto(url)
            await page.reload()
        if source == "list":
            await dialog.get_by_role("button", name="Back").click()
        link = await check_link(
            dialog if source == "list" else panel, "#enrichment-jobs/1"
        )
        await link.click()
        await expect(dialog.locator(".enrichment-job-facts")).to_contain_text(
            "cancel message"
        )
        await expect(dialog.locator("a.enrichment-status")).to_have_count(0)

    await page.goto("http://localhost/-/enrich/data/-/jobs")
    await check_link(page.locator(".enrichment-job-list"), "/-/enrich/data/-/jobs/1")


async def test_job_controls_stay_in_dialog(page, datasette):
    await datasette.client.post(
        "/-/enrich/data/has_50_rows/queue", actor={"id": "root"}
    )
    url = DATABASE + "/has_50_rows#enrichment-jobs/1"
    await page.goto(url)
    dialog = page.locator("dialog.enrichment-dialog")
    await dialog.get_by_role("button", name="Pause job").click()
    await expect(dialog).to_contain_text("Paused")
    # Let the in-flight batch return before resuming.
    await datasette.enrichment_queue.put("one")
    await expect(dialog).to_contain_text("1 of 50 rows processed")
    await dialog.get_by_role("button", name="Resume job").click()
    await expect(dialog).to_contain_text("Running")
    await dialog.get_by_role("button", name="Cancel job").click()
    await page.get_by_role("alertdialog").get_by_role(
        "button", name="Cancel job"
    ).click()
    await expect(dialog).to_contain_text("Cancelled")
    await expect(page).to_have_url(url)
    await datasette.enrichment_queue.put("two")


async def test_lookup_link_preview_and_run(page, datasette):
    db = datasette.get_database("data")
    await db.execute_write("update has_50_rows set name='hello' where id = 1")
    await page.goto(
        TABLE + "?id=1#enrich/lookup?source_column=s&lookup_table=has_50_rows"
        "&lookup_column=name&output_column=label_id"
    )
    dialog = page.locator("dialog.enrichment-dialog")
    preview = dialog.locator(".enrichment-preview")
    await expect(preview).to_contain_text("1 matched")
    await expect(preview).to_contain_text("hello")
    await dialog.get_by_label("Matching column").select_option("id")
    await expect(preview).to_contain_text("1 missing")
    await dialog.get_by_label("Matching column").select_option("name")
    await dialog.get_by_label("Foreign key column").fill("greeting_id")
    await expect(preview).to_contain_text("Add greeting_id referencing has_50_rows.id")
    await page.wait_for_url("**&output_column=greeting_id")
    await page.reload()
    await expect(preview).to_contain_text("1 matched")
    assert "greeting_id" not in await db.table_columns("t")
    await dialog.get_by_role("button", name="Enrich data").click()
    await expect(dialog).not_to_be_visible()
    await wait_for_job(datasette, 1, "data", timeout=3)
    assert [
        row[0] for row in await db.execute("select greeting_id from t order by id")
    ] == [1, None]
    assert (await db.foreign_keys_for_table("t"))[0]["other_table"] == "has_50_rows"
