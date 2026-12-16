"""Exercise the real poll, animation and job history in Chromium."""

import pytest

from datasette_enrichments.utils import wait_for_job

playwright = pytest.importorskip("playwright.async_api")
expect = playwright.expect
pytest_plugins = ("test_dialog",)
pytestmark = pytest.mark.asyncio
TABLE = "http://localhost/data/has_50_rows"
ROOT = {"id": "root"}


async def test_show_hide_log_and_finish(page, datasette):
    await datasette.client.post("/-/enrich/data/has_50_rows/queue", actor=ROOT)
    queue = datasette.enrichment_queue
    await page.set_viewport_size({"width": 390, "height": 800})
    await page.goto(TABLE + "?_enrichment_job=1")
    panel = page.locator(".enrichment-panel")
    log = panel.locator(".enrichment-activity")
    toggle = log.locator("summary")
    lines = log.locator("ol")
    keys = log.locator(".activity-key")
    await expect(log).to_be_hidden()

    await queue.put("one")
    await expect(keys).to_have_text(["#1"])
    await expect(log).to_contain_text("Changed queue_result")
    await expect(lines).to_be_visible()
    await expect(toggle.get_by_text("Hide log")).to_be_visible()
    await toggle.click()
    await expect(lines).to_be_hidden()
    for i in range(2, 21):
        await queue.put(str(i))
    await expect(panel).to_contain_text("20 of 50 rows processed")
    await expect(lines).to_be_hidden()
    await expect(toggle.get_by_text("Show log")).to_be_visible()

    await page.emulate_media(reduced_motion="reduce")
    await toggle.click()
    await expect(lines).to_be_visible()
    await expect(keys).to_have_count(4)
    await expect(keys.last).to_have_text("#20")
    assert await log.evaluate("el => el.scrollWidth <= el.clientWidth")

    for i in range(21, 51):
        await queue.put(str(i))
    await expect(panel).to_contain_text("Finished")
    await expect(lines).to_be_hidden()
    await expect(toggle.get_by_text("Show log")).to_be_visible()
    await toggle.click()
    await expect(lines).to_be_visible()
    await expect(keys).to_have_text(["#47", "#48", "#49", "#50"])
    await page.reload()
    await expect(lines).to_be_hidden()
    await expect(toggle.get_by_text("Show log")).to_be_visible()
    await toggle.focus()
    await page.keyboard.press("Enter")
    await expect(lines).to_be_visible()
    await expect(toggle.get_by_text("Hide log")).to_be_visible()
    await expect(keys).to_have_text(["#47", "#48", "#49", "#50"])
    await panel.get_by_role("link", name="View job").click()
    history = page.locator(".enrichment-history")
    await history.locator("summary").click()
    await expect(history.locator("li")).to_have_count(50)
    await expect(history.locator("li").first).to_contain_text("#1")


async def test_finished_job_without_activity(page, datasette):
    await datasette.client.post("/-/enrich/data/has_50_rows/haserrors", actor=ROOT)
    await wait_for_job(datasette, 1, "data", timeout=3)
    await datasette.get_database("data").execute_write(
        "drop table _enrichment_activity"
    )
    await page.goto(TABLE + "?_enrichment_job=1")
    await expect(page.locator(".enrichment-panel")).to_contain_text("Finished")
    await expect(page.locator(".enrichment-activity")).to_have_count(0)
