from datasette import Response, NotFound, Forbidden
from datasette.resources import DatabaseResource, TableResource
from datasette.utils import (
    async_call_with_supported_arguments,
    MultiParams,
    tilde_decode,
)
import json
import urllib.parse

from .activity import Activity
from .utils import shareable_field


async def check_permissions(datasette, request, database):
    if not await datasette.allowed(
        action="enrichments",
        actor=request.actor,
        resource=DatabaseResource(database),
    ):
        raise Forbidden("Permission denied for enrichments")


async def render_page(datasette, request, templates, **context):
    """Serve the same content in a dialog or a standalone page."""
    context["dialog"] = request.headers.get("x-enrichment-dialog") == "1"
    return Response.html(
        await datasette.render_template(templates, context, request=request),
        headers={"Vary": "X-Enrichment-Dialog"},
    )


async def job_view(datasette, request):
    from . import get_enrichments, ms_since_2025_to_datetime

    job_id = request.url_vars["job_id"]
    database = request.url_vars["database"]
    await check_permissions(datasette, request, database)

    db = datasette.get_database(database)
    if not await db.table_exists("_enrichment_jobs"):
        raise NotFound("Job not found")

    has_activity = await db.table_exists("_enrichment_activity")
    job = (
        await db.execute(
            f"""select j.*, {"a.data" if has_activity else "null"} as activity
                from _enrichment_jobs j
                {"left join _enrichment_activity a on a.job_id = j.id" if has_activity else ""}
                where j.id = ? and j.database_name = ?""",
            (job_id, database),
        )
    ).first()
    if not job:
        raise NotFound("Job not found")

    enrichments = await get_enrichments(datasette)
    enrichment = enrichments.get(
        job["enrichment"]
    )  # May be None if plugin not installed

    refreshing = request.args.get("_status") == job["status"]
    messages = []
    if not refreshing:
        events = await db.execute(
            """select timestamp_ms_2025, message from _enrichment_progress
               where job_id = ? and message is not null order by id""",
            (job_id,),
        )
        for event in events:
            messages.append(
                {
                    "timestamp": ms_since_2025_to_datetime(event["timestamp_ms_2025"]),
                    "message": event["message"],
                }
            )

    job = dict(job)
    config = json.loads(job["config"] or "{}")
    for key in ("enrichment_secret", "api_key", "api_token"):
        config.pop(key, None)
    # Restore the archive on opening a job and when it finishes. In between,
    # only send new lines, with the same cap as the table progress bar.
    activity = []
    saved = job.pop("activity")
    if saved and await datasette.allowed(
        action="view-table",
        actor=request.actor,
        resource=TableResource(database, job["table_name"]),
    ):
        archive = Activity(saved)
        if refreshing:
            try:
                after = int(request.args.get("_after", "0"))
            except ValueError:
                return Response("Invalid activity cursor", status=400)
            activity = archive.since(after)
        else:
            activity = archive.entries()
    return await render_page(
        datasette,
        request,
        "enrichment_job.html",
        database=database,
        table=job["table_name"],
        job=job,
        config=config,
        enrichment=enrichment,
        messages=messages,
        activity=activity,
    )


async def table_progress(datasette, request, database, table, cursors=None):
    """Render just the active panels, also used for the table's polling request."""
    from . import get_enrichments

    db = datasette.get_database(database)
    # Join the bounded snapshots to read counts, status and activity together.
    has_activity = await db.table_exists("_enrichment_activity")
    params = [database, table]
    if cursors is None:
        where = "(status in ('pending', 'running', 'paused') or id = ?)"
        params.append(request.args.get("_enrichment_job"))
    else:
        where = "id in ({})".format(", ".join("?" for _ in cursors))
        params.extend(cursors)
    rows = await db.execute(
        f"""
        select id, enrichment, status, done_count, row_count, error_count,
               {"a.data" if has_activity else "null"} as activity
        from _enrichment_jobs
        {"left join _enrichment_activity a on a.job_id = id" if has_activity else ""}
        where database_name = ? and table_name = ? and {where}
        order by id desc
        """,
        params,
    )
    jobs = []
    for row in rows:
        job = dict(row)
        activity = Activity(job.pop("activity"))
        if cursors is None or job["status"] in ("finished", "cancelled"):
            job["recent"] = activity.recent[-4:]
        else:
            job["recent"] = activity.since(cursors[job["id"]])
        jobs.append(job)
    if not jobs:
        return ""
    return await datasette.render_template(
        "_enrichment_progress.html",
        {
            "database": database,
            "jobs": jobs,
            "enrichments": await get_enrichments(datasette),
        },
        request=request,
    )


async def list_jobs_view(datasette, request):
    from . import get_enrichments

    database = request.url_vars["database"]
    await check_permissions(datasette, request, database)
    db = datasette.get_database(database)
    where = ["database_name = :database_name"]
    params = {"database_name": database}
    table = request.args.get("table")
    if table:
        where.append("table_name = :table_name")
        params["table_name"] = table
        if "_progress" in request.args:
            await datasette.ensure_permission(
                action="view-table",
                actor=request.actor,
                resource=TableResource(database, table),
            )
            try:
                cursors = {}
                for item in request.args["_progress"].split(","):
                    job_id, seq = map(int, item.split(":"))
                    if not (0 < job_id < 2**63 and seq >= 0):
                        raise ValueError
                    cursors[job_id] = seq
                if len(cursors) > 100:
                    raise ValueError
            except ValueError:
                return Response("Invalid progress cursor", status=400)
            if not await db.table_exists("_enrichment_jobs"):
                raise NotFound("Job not found")
            return Response.html(
                await table_progress(datasette, request, database, table, cursors),
                headers={"Cache-Control": "no-store"},
            )
    sql = """
        select id, enrichment, table_name, status, started_at, row_count, done_count, error_count
        from _enrichment_jobs where {} order by id desc
    """.format(" and ".join(where))
    if await db.table_exists("_enrichment_jobs"):
        jobs = [dict(row) for row in (await db.execute(sql, params)).rows]
    else:
        jobs = []
    return await render_page(
        datasette,
        request,
        "enrichment_jobs.html",
        database=database,
        table=table,
        jobs=jobs,
        enrichments=await get_enrichments(datasette),
    )


# A job covers all filtered rows, independently of the current table page.
PAGE_OPTIONS = (
    "_sort",
    "_sort_desc",
    "_next",
    "_size",
    "_col",
    "_nocol",
    "_label",
    "_labels",
    "_shape",
    "_enrichment",
    "_enrichment_job",
)


def enrichment_filters(request):
    return [
        (key, value)
        for key, value in urllib.parse.parse_qsl(
            request.query_string, keep_blank_values=True
        )
        if key not in PAGE_OPTIONS
    ]


async def filtered_rows(datasette, database, table, request):
    params = enrichment_filters(request)
    params.extend(
        [
            ("_extra", "human_description_en"),
            ("_extra", "count"),
            ("_extra", "columns"),
            ("_shape", "objects"),
        ]
    )
    url = (
        datasette.urls.table(database, table, format="json")
        + "?"
        + urllib.parse.urlencode(params)
    )
    response = await datasette.client.get(url, skip_permission_checks=True)
    response.raise_for_status()
    return response.json()


async def form_values(request):
    # Preserve repeated names from multi-selects and checkbox lists.
    body = await request.post_body()
    return MultiParams(
        urllib.parse.parse_qs(body.decode("utf-8"), keep_blank_values=True)
    )


async def enrichment_view(datasette, request):
    from . import get_enrichments

    database = request.url_vars["database"]
    table = tilde_decode(request.url_vars["table"])
    slug = request.url_vars["enrichment"]

    await check_permissions(datasette, request, database)

    enrichments = await get_enrichments(datasette)
    enrichment = enrichments.get(slug)
    if enrichment is None:
        raise NotFound("Enrichment not found")

    filtered_data = await filtered_rows(datasette, database, table, request)
    post_vars = await form_values(request) if request.method == "POST" else None

    form_class = await async_call_with_supported_arguments(
        enrichment._get_config_form,
        datasette=datasette,
        db=datasette.get_database(database),
        table=table,
        request=request,
        post_vars=post_vars,
    )
    form = form_class(post_vars) if form_class else None
    if request.method == "POST" and (form is None or form.validate()):
        return await enrich_data_post(
            datasette, request, enrichment, filtered_data, form
        )

    return await render_page(
        datasette,
        request,
        [f"enrichment-{enrichment.slug}.html", "enrichment.html"],
        database=database,
        table=table,
        filtered_data=filtered_data,
        enrichment=enrichment,
        enrichment_form=form,
        preview_fields=(
            [field.name for field in form or () if shareable_field(field)]
            if callable(getattr(enrichment, "preview_batch", None))
            else None
        ),
    )


async def enrichment_picker(datasette, request):
    from . import get_enrichments

    database = request.url_vars["database"]
    table = tilde_decode(request.url_vars["table"])

    await check_permissions(datasette, request, database)

    enrichments = await get_enrichments(datasette)
    filtered_data = await filtered_rows(datasette, database, table, request)

    enrichments_and_paths = []
    for enrichment in enrichments.values():
        enrichments_and_paths.append(
            {
                "enrichment": enrichment,
                "path": datasette.urls.modify(
                    "/-/enrich/{}/{}/{}?{}".format(
                        request.url_vars["database"],
                        request.url_vars["table"],
                        enrichment.slug,
                        request.query_string,
                    ),
                    remove=PAGE_OPTIONS,
                ),
            }
        )

    return await render_page(
        datasette,
        request,
        "enrichment_picker.html",
        database=database,
        table=table,
        filtered_data=filtered_data,
        enrichments_and_paths=enrichments_and_paths,
    )


async def enrich_data_post(datasette, request, enrichment, filtered_data, form):
    db = datasette.get_database(request.url_vars["database"])
    table = tilde_decode(request.url_vars["table"])
    filter_querystring = urllib.parse.urlencode(enrichment_filters(request))

    config = {}
    if form:
        config = {field.name: field.data for field in form}

    # Call initialize method, which can create tables etc
    await async_call_with_supported_arguments(
        enrichment.initialize, datasette=datasette, db=db, table=table, config=config
    )

    job_id = await enrichment.enqueue(
        datasette,
        db,
        table,
        filter_querystring,
        config,
        request.actor.get("id") if request.actor else None,
    )

    # Set message and redirect to table
    datasette.add_message(
        request,
        "Enrichment started: {} for {} row{}".format(
            enrichment.name,
            filtered_data["count"],
            "s" if filtered_data["count"] != 1 else "",
        ),
        datasette.INFO,
    )
    table_url = datasette.urls.table(db.name, table)
    if request.headers.get("x-enrichment-dialog") == "1":
        # Let the browser follow the redirect so fetch doesn't consume the message.
        return Response.json(
            {
                "redirect": datasette.urls.modify(
                    table_url,
                    add=enrichment_filters(request) + [("_enrichment_job", job_id)],
                )
            }
        )
    return Response.redirect(table_url + "?_enrichment_job={}".format(job_id))


async def job_progress_view(datasette, request):
    from . import get_enrichments, ensure_tables

    job_id = request.url_vars["job_id"]
    database = request.url_vars["database"]
    db = datasette.get_database(database)
    await ensure_tables(db)
    job = dict(
        (
            await db.execute("select * from _enrichment_jobs where id = ?", (job_id,))
        ).first()
    )
    if not job:
        raise NotFound("Job not found")
    enrichments = await get_enrichments(datasette)
    enrichment = enrichments.get(job["enrichment"])
    title = "Job {}: {}".format(
        job_id, enrichment.name if enrichment else job["enrichment"]
    )
    # Build sections
    progress_chunks = (
        await db.execute(
            """
        select success_count, error_count
        from _enrichment_progress
        where job_id = ? order by id
    """,
            (job_id,),
        )
    ).rows
    sections = []
    current = None
    current_total = 0
    for row in progress_chunks:
        section_type = "success" if row["success_count"] else "error"
        if section_type != current and current_total:
            sections.append({"type": current, "count": current_total})
            current_total = 0
        current = section_type
        current_total += row["success_count"] + row["error_count"]
    if current_total:
        sections.append({"type": current, "count": current_total})

    is_complete = (job["status"] in ("cancelled", "finished")) or (
        job["done_count"] >= job["row_count"]
    )

    return Response.json(
        {
            "total": job["row_count"],
            "title": title,
            "url": datasette.urls.path(
                "/-/enrich/{}/-/jobs/{}".format(database, job_id)
            ),
            "is_complete": is_complete,
            "sections": sections,
        }
    )


async def pause_job(db, job_id, message):
    from . import set_job_status

    await set_job_status(
        db, job_id, "paused", allowed_statuses=("running",), message=message
    )


async def resume_job(datasette, db, job_id, message):
    from . import set_job_status, get_enrichments

    await set_job_status(
        db, job_id, "running", allowed_statuses=("paused",), message=message
    )
    all_enrichments = await get_enrichments(datasette)
    job = dict(
        (
            await db.execute("select * from _enrichment_jobs where id = ?", (job_id,))
        ).first()
    )
    enrichment = all_enrichments[job["enrichment"]]
    await enrichment.start_enrichment_in_process(datasette, db, job_id)


async def cancel_job(db, job_id, message):
    from . import set_job_status

    await set_job_status(
        db,
        job_id,
        "cancelled",
        allowed_statuses=("running", "paused", "pending"),
        message=message,
    )


async def update_job_status_view(datasette, request, action):
    await check_permissions(datasette, request, request.url_vars["database"])
    db = datasette.get_database(request.url_vars["database"])
    message = ""
    if request.actor and request.actor.get("id"):
        message = "by {}".format(request.actor.get("id"))
    job_id = int(request.url_vars["job_id"])
    if request.method != "POST":
        return Response("POST required", status=400)
    try:
        if action == "pause":
            await pause_job(db, job_id, message)
        elif action == "resume":
            await resume_job(datasette, db, job_id, message)
        elif action == "cancel":
            await cancel_job(db, job_id, message)
    except ValueError as ve:
        return Response(str(ve), status=400)
    if request.headers.get("x-enrichment-dialog") == "1":
        return await job_view(datasette, request)
    return Response.redirect(
        datasette.urls.path(
            "/-/enrich/{}/-/jobs/{}".format(request.url_vars["database"], job_id)
        )
    )


async def pause_job_view(datasette, request):
    return await update_job_status_view(datasette, request, "pause")


async def resume_job_view(datasette, request):
    return await update_job_status_view(datasette, request, "resume")


async def cancel_job_view(datasette, request):
    return await update_job_status_view(datasette, request, "cancel")
