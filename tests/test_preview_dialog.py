"""Run with uv run --with playwright python -m pytest tests/test_preview_dialog.py."""

import pytest

playwright = pytest.importorskip("playwright.async_api")
expect = playwright.expect
pytest_plugins = ("test_dialog", "test_preview")
pytestmark = pytest.mark.asyncio
TABLE = "http://localhost/data/t"


async def test_live_preview_follows_prefilled_and_edited_form(page, preview_plugin):
    await page.goto(TABLE + "?id=1#enrich/previewdemo?prefix=Say+")
    dialog = page.locator("dialog.enrichment-dialog")
    preview = dialog.locator(".enrichment-preview")
    await expect(preview).to_contain_text("Say hello")
    await expect(preview).not_to_contain_text("goodbye")

    prefix = dialog.get_by_label("Prefix")
    await prefix.fill("<mark>Hello</mark> & ")
    await expect(preview).to_contain_text("<mark>Hello</mark> & hello")
    await expect(preview.locator("mark")).to_have_count(0)
    await prefix.fill("invalid")
    await expect(preview).to_contain_text("Choose another prefix")
    await prefix.fill("")
    await expect(preview).to_be_hidden()


async def test_legacy_form_has_no_preview(page):
    await page.goto(TABLE + "#enrich/uppercasedemo")
    dialog = page.locator("dialog.enrichment-dialog")
    await expect(dialog.get_by_role("checkbox", name="s")).to_be_visible()
    await expect(dialog.locator(".enrichment-preview")).to_have_count(0)
