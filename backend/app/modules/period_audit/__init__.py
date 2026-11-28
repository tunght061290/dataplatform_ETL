"""Batch period audit (OpenSpec 012): is every loaded period still what its source holds?

Two checks share one record per target table and period (`batch_period_audits`):

* After a load that brings something new — a first load, a repair, a
  person's reload, a full load, or a routine reload after the source finished
  the period again — its rows and the non-empty cells of every column are
  compared with the source, on one sub-partition of the period. A completion flag that fired before the source
  had finished (DWB_ACCS_MTHD_HIST, 25/10/2026: 33 columns empty, rows equal)
  shows here, whatever the flag said.
* For a table whose readiness check reads the source's ETL log, the latest end
  time of the steps the check names is the period's source version. A version
  newer than the platform's load means the source ran that period again.

Either finding can queue the same per-period reload an operator would
("Nạp bù (=)"), once per period and never while the source is writing it. Only
periods within PERIOD_AUDIT_LOOKBACK_DAYS of today by their own date are
compared or repaired; reloaded history is marked skipped. The work runs in the
worker, opens at most one source session and only while the source has a free
reader, and stays out of a pipeline that is running.
"""
