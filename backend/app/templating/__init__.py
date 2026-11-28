"""Jinja templating of the SQL and values a batch pipeline renders per run.

Watermark starts (``{{ to_yyyymmdd(run_date_offset(days=-1)) }}``), readiness
checks (``{{ T-1 }}``, ``{{ last_day(M-1) }}``) and backfill slices are all
rendered by :func:`app.templating.sql_render.render_sql` in a sandbox.
"""
