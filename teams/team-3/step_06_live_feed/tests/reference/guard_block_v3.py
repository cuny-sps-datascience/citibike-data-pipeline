# Daily guard block of interval task version 3, kept so the live task can be checked against it.
def project_day_dbu(day_runs, billed, unattributed, current_run_id, observed_ms, cap, reserve, expected):
    """Project one New York day's DBU and decide whether the current run may work.

    `day_runs` maps each run ID started that day (including the current run) to (start_ms, end_ms or 0).
    `billed` maps run IDs to signed net DBU. `unattributed` is that day's job billing with no run ID.
    """
    # Confirm the limits are usable before projecting.
    if not all(value.is_finite() and value > 0 for value in (cap, reserve, expected)):
        raise ValueError('Cap, reserve and expected charge must be positive, finite DBU amounts.')
    if reserve < expected:
        raise ValueError('The current run reserve must cover the expected charge.')
    if current_run_id not in day_runs:
        raise ValueError('The current run must belong to its own day.')
    zero = Decimal(0)
    # Same-day ratchet: raise the floor to the largest charge already billed to a finished run started today.
    floor = max([expected] + [billed.get(run_id, zero) for run_id, (_, end_ms) in day_runs.items()
                              if run_id != current_run_id and end_ms])
    reserve = max(reserve, floor)
    billed_total, pending, held = max(zero, unattributed), zero, zero
    for run_id, (start_ms, end_ms) in day_runs.items():
        amount = max(zero, billed.get(run_id, zero))  # Net of retractions, floored at zero
        billed_total += amount
        if run_id == current_run_id:
            held = max(zero, reserve - amount)
        elif not end_ms or observed_ms - end_ms < BILLING_SETTLE_MS or amount == zero:
            pending += max(zero, floor - amount)  # Top up an unsettled or unbilled run to the day's floor
    projected = billed_total + pending + held
    return {'runs_today': len(day_runs), 'floor_dbu': floor, 'billed_dbu': billed_total, 'pending_dbu': pending,
            'reserved_dbu': held, 'projected_dbu': projected, 'cap_dbu': cap, 'admit': projected <= cap}


def check_daily_usage_budget(workspace, spark_session, job_id, current_run_id, observed_at, cap, reserve, expected):
    """Read this job's runs and billing for the current run's New York start day, and project that day's DBU."""
    current = workspace.jobs.get_run(current_run_id)
    # Confirm the scheduler reported when this run started.
    if not current.start_time:
        raise ValueError('The current run has no start time.')
    day, lower, upper = new_york_day_bounds_ms(current.start_time)
    runs = {str(r.run_id): (r.start_time, r.end_time or 0)
            for r in workspace.jobs.list_runs(job_id=job_id, start_time_from=lower, start_time_to=upper - 1)
            if r.start_time and lower <= r.start_time < upper}  # All pages: failed, cancelled and manual starts too
    runs[str(current_run_id)] = (current.start_time, 0)
    rows = spark_session.sql("""
        SELECT usage_metadata.job_run_id AS run_id, SUM(usage_quantity) AS dbu
        FROM system.billing.usage
        WHERE workspace_id = :workspace_id AND usage_metadata.job_id = :job_id AND usage_unit = 'DBU'
          AND (usage_metadata.job_run_id IS NOT NULL
               OR (usage_start_time >= CAST(:lower AS TIMESTAMP) AND usage_start_time < CAST(:upper AS TIMESTAMP)))
        GROUP BY usage_metadata.job_run_id
        """, args={'workspace_id': str(workspace.get_workspace_id()), 'job_id': str(job_id),
                   'lower': datetime.fromtimestamp(lower / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
                   'upper': datetime.fromtimestamp(upper / 1000, timezone.utc).strftime('%Y-%m-%d %H:%M:%S')}).collect()
    billed = {str(row.run_id): Decimal(row.dbu) for row in rows if row.run_id}  # Billing selected by run ID, whatever its date
    unattributed = sum((Decimal(row.dbu) for row in rows if not row.run_id), Decimal(0))
    observed_ms = int(observed_at.timestamp() * 1000)
    return {'new_york_day': day, **project_day_dbu(runs, billed, unattributed, str(current_run_id),
                                                   observed_ms, cap, reserve, expected)}


