"""Calculate event-level metrics from actual Storm output; missing = SLA violation."""
import argparse
import json
from pathlib import Path
import numpy as np
import pandas as pd

def summarize(d,sla_ms=1000.):
    d=Path(d)
    cfg=dict(line.split("=",1) for line in (d/"config.txt").read_text().splitlines())
    finished=dict(line.split("=",1) for line in (d/"finished.txt").read_text().splitlines())
    offered=pd.read_csv(d/"offered.csv")
    decisions=pd.read_csv(d/"decisions.csv")
    events=pd.concat([pd.read_csv(p) for p in sorted(d.glob("events-*.csv"))],ignore_index=True)
    duplicate=int(events.id.duplicated().sum())
    events=events.drop_duplicates("id")
    n=int(offered.events.sum())
    if len(events)>n or not events.id.between(0,n-1).all():
        raise ValueError("Event IDs outside offered domain")
    lat=(events.completed_ns-events.scheduled_ns)/1e6
    storm=(events.completed_ns-events.emitted_ns)/1e6
    source=(events.emitted_ns-events.scheduled_ns)/1e6
    if (lat<0).any() or (storm<0).any() or (source<0).any():
        raise ValueError("Invalid time measurements")
    missing=n-len(events)
    late=int((lat>sla_ms).sum())
    elapsed=int(cfg["seconds"])
    # Exact configured durations, including short final block.
    decision_weights=np.minimum(5,elapsed-decisions.second)
    replicas=float(np.average(decisions.active_replicas,weights=decision_weights))
    expected_counts=offered.events.to_numpy()
    expected_seconds=np.repeat(offered.second.to_numpy(),expected_counts)
    if len(events) and not np.array_equal(expected_seconds[events.id.astype(int)],events.second.to_numpy()):
        raise ValueError("Event ID/time mismatch")
    # Recover the monotonic time origin from the deterministic schedule.
    # For each event, its event index within that second determines due offset.
    prior=np.r_[0,np.cumsum(expected_counts[:-1])]
    sec=events.second.to_numpy(dtype=np.int64)
    idx=events.id.to_numpy(dtype=np.int64)-prior[sec]
    offsets=idx*1_000_000_000//expected_counts[sec]
    origins=events.scheduled_ns.to_numpy(dtype=np.int64)-sec*1_000_000_000-offsets
    if len(origins) and not np.all(origins==origins[0]):
        raise ValueError("Inconsistent arrival schedule")
    if len(origins):
        origin=int(origins[0])
        seconds_completed=((events.completed_ns.to_numpy(dtype=np.int64)-origin)//1_000_000_000)
        observed=seconds_completed[(seconds_completed>=0)&(seconds_completed<elapsed)]
        completed_by_sec=np.bincount(observed,minlength=elapsed)
    else:
        completed_by_sec=np.zeros(elapsed,dtype=int)
    backlog=np.cumsum(expected_counts-completed_by_sec)
    throughput_degradation=100*float(np.abs(expected_counts-completed_by_sec).sum())/max(n,1)
    acks=pd.read_csv(d/"acks.csv")
    ack_count=int((acks.status=="ack").sum())
    if ack_count!=int(finished["acked"]):
        raise ValueError("Incomplete ack log")
    # The pilot is valid for policy comparisons only with no fallbacks/missing records.
    count_match=len(events)==int(finished["acked"]) and int(finished["emitted"])==n
    result=dict(run=d.name,policy=cfg["policy"],seconds=elapsed,offered=n,
        completed=len(events),emitted=int(finished["emitted"]),acked=int(finished["acked"]),
        failed=int(finished["failed"]),pending=int(finished["pending"]),missing=missing,duplicate_rows=duplicate,
        sla_ms=sla_ms,sla_missed_events=late+missing,sla_missed_pct=100*(late+missing)/max(n,1),
        mean_scheduled_to_completion_ms=float(lat.mean()),p95_scheduled_to_completion_ms=float(lat.quantile(.95)),
        p99_scheduled_to_completion_ms=float(lat.quantile(.99)),p95_storm_latency_ms=float(storm.quantile(.95)),
        p95_source_delay_ms=float(source.quantile(.95)),mean_logical_replicas=replicas,
        logical_replica_seconds=float((decisions.active_replicas*decision_weights).sum()),
        mean_api_ms=float(decisions.loc[decisions.second%10==0,"api_ms"].mean()),
        completed_during_observation=int(completed_by_sec.sum()),
        throughput_events_per_s=float(completed_by_sec.sum()/elapsed),
        throughput_degradation_pct=throughput_degradation,
        end_observation_backlog=int(backlog[-1]),mean_backlog=float(backlog.mean()),
        peak_backlog=int(backlog.max()),
        distinct_used_tasks=int(events.task.nunique()),
        fallback_forecasts=int(((decisions.status!="ok")&(decisions.second%10==0)).sum()),logs_complete=count_match)
    (d/"metrics.json").write_text(json.dumps(result,indent=2))
    return result
if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("runs",nargs="+");p.add_argument("--sla-ms",type=float,default=1000)
    p.add_argument("--output",default="storm_summary.csv");a=p.parse_args()
    res=pd.DataFrame([summarize(x,a.sla_ms) for x in a.runs])
    res.to_csv(a.output,index=False)
    print(res.to_string(index=False))
