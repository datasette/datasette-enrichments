"""Run with uv run --with playwright pytest tests/test_dialog.py (requires Chromium)."""

import pytest
import pytest_asyncio

from datasette_enrichments.utils import wait_for_job

playwright = pytest.importorskip("playwright.async_api")
expect = playwright.expect
pytest_plugins = ("test_enrichments",)
pytestmark = pytest.mark.asyncio
TABLE = "http://localhost/data/t"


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
    assert not hasattr(datasette, "_initialize_called_with")
    await page.keyboard.press("Escape")
    await expect(page).to_have_url(TABLE)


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
    await password.fill("replacement")
    await expect(page).to_have_url(url)
    assert not await datasette.get_database("data").table_exists("_enrichment_jobs")

    await dialog.get_by_role("button", name="Enrich data").click()
    await expect(dialog).not_to_be_visible()
    await wait_for_job(datasette, 1, "data", timeout=3)
    db = datasette._test_db
    assert db.execute("select count(*) from _enrichment_jobs").fetchone() == (1,)
    assert db.execute("select s from t order by id").fetchall() == [
        ("replacement",),
        ("goodbye",),
    ]
