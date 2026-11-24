-- Grain: one replay run. replay_run_key -1 collects warehouse changes no replay event explains.
-- recon_replay_summary is rebuilt every dbt run; snapshots/snap_replay_run_quality keeps how each
-- run's figures changed over time (PENDING -> DELIVERED, losses acknowledged, and so on).
select
    coalesce(s.replay_run_id, -1)::number(38,0) as replay_run_key,
    s.replay_run_id::number(38,0) as replay_run_id,
    coalesce(r.scenario, 'unexplained changes')::varchar as scenario,
    coalesce(s.run_status, 'n/a')::varchar as run_status,
    convert_timezone('UTC', r.started_at)::timestamp_ntz as started_at_utc,
    convert_timezone('UTC', r.ended_at)::timestamp_ntz as ended_at_utc,
    (datediff('millisecond', r.started_at, r.ended_at) / 1000.0)::number(18,3) as run_duration_seconds,
    s.planned_changes::number(38,0) as planned_changes,
    s.committed_changes::number(38,0) as committed_changes,
    s.delivered::number(38,0) as delivered,
    s.duplicate_delivered::number(38,0) as duplicate_delivered,
    s.missing::number(38,0) as missing,
    s.missing_acknowledged::number(38,0) as missing_acknowledged,
    s.recovered_by_snapshot::number(38,0) as recovered_by_snapshot,
    s.pending::number(38,0) as pending,
    s.not_committed::number(38,0) as not_committed,
    s.unexpected_changes::number(38,0) as unexpected_changes,
    s.late_injected::number(38,0) as late_injected,
    s.late_delivered::number(38,0) as late_delivered,
    s.delivered_pct::number(9,2) as delivered_pct,
    s.state_converged_pct::number(9,2) as state_converged_pct,
    s.p50_end_to_end_seconds::number(18,3) as p50_end_to_end_seconds,
    s.p95_end_to_end_seconds::number(18,3) as p95_end_to_end_seconds,
    s.p95_capture_seconds::number(18,3) as p95_capture_seconds,
    s.p95_landing_seconds::number(18,3) as p95_landing_seconds,
    s.p95_load_seconds::number(18,3) as p95_load_seconds,
    round(s.committed_changes / nullif(datediff('millisecond', r.started_at, r.ended_at) / 1000.0, 0), 2)
        ::number(18,2) as committed_changes_per_second
from {{ ref('recon_replay_summary') }} s
left join {{ source('audit', 'replay_run') }} r on r.replay_run_id = s.replay_run_id
