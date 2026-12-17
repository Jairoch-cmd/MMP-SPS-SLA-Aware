"""Revalidate both studies from event records. Run without -O."""
import os
os.environ.update(OPENBLAS_NUM_THREADS='1', OMP_NUM_THREADS='1')
from pathlib import Path
import numpy as np
import pandas as pd
from run_storm import POLICIES
from serve_selector import select
from summarize_storm import summarize

seeds=[303,404,505,606,707]
policies=['RMSE','Asym2','Asym4','Asym8','RMSE_reserve10','SLA_cost','Adaptive']
scenes=['estable','periódico','ráfaga','escalón']
out=Path('analysis')
out.mkdir(exist_ok=True)

def check(root,seed,policy):
    trace=pd.read_csv(root/f'{seed}.csv').events.to_numpy()
    d=root/str(seed)/policy
    method,alpha,reserve=POLICIES[policy]
    cfg=dict(x.split('=',1) for x in (d/'config.txt').read_text().splitlines())
    assert cfg['policy']==policy and float(cfg['alpha'])==alpha and float(cfg['reserve'])==reserve
    assert [int(cfg[k]) for k in ('history','seconds','service_ms','max_replicas','capacity')]==[60,40,10,12,100]
    m=summarize(d)
    saved=pd.read_csv(d.parent/'comparison.csv').set_index('policy').loc[policy]
    for k,v in m.items():
        if not isinstance(v,str):
            np.testing.assert_allclose(saved[k],v)
    y=trace[60:]
    np.testing.assert_array_equal(pd.read_csv(d/'offered.csv').events,y)
    n=int(y.sum())
    assert m['logs_complete'] and m['acked']==n
    assert not any(m[k] for k in ('failed','pending','missing','duplicate_rows','fallback_forecasts'))
    a=pd.read_csv(d/'acks.csv').sort_values('event_id')
    np.testing.assert_array_equal(a.event_id,np.arange(n))
    assert (a.status=='ack').all()
    ev=pd.concat([pd.read_csv(f,dtype="int64") for f in d.glob('events-*.csv')]).sort_values('id')
    assert (a.ack_ns.to_numpy()>=ev.completed_ns.to_numpy()).all()
    dec=pd.read_csv(d/'decisions.csv')
    np.testing.assert_array_equal(dec.second,np.arange(0,40,5))
    assert (dec.status=='ok').all()
    p=[]
    for t in range(0,40,10):
        r=select(trace[t:t+60],10,method,alpha,limit=12,seed=101)
        pair=dec[dec.second.isin([t,t+5])]
        assert (pair.model==r['selected_model']).all()
        p.extend(r['predictions'])
    p=np.array(p)
    block=p.reshape(8,5).sum(1)
    np.testing.assert_allclose(dec.forecast_events,block,atol=.00051,rtol=0)
    np.testing.assert_array_equal(np.clip(np.ceil((block*(1+reserve)+dec.backlog)/500),1,12),dec.active_replicas)
    origin=ev.scheduled_ns.iloc[0]
    finish=(ev.completed_ns.to_numpy()-origin)//10**9
    done=np.bincount(finish,minlength=40)[:40]
    q=np.cumsum(y-done)
    lat=(ev.completed_ns-ev.scheduled_ns)/1e6
    replicas=dec.active_replicas.to_numpy().repeat(5)
    base=dict(seed=seed,policy=policy)
    ts=pd.DataFrame(dict(**base,t=np.arange(40),scene=np.repeat(scenes,10),traffic=y,
                         prediction=p,error=y-p,capacity=100*replicas,backlog=q,completed=done))
    rows=[]
    for i,label in enumerate(scenes+['total']):
        l,h=(10*i,10*i+10) if i<4 else (0,40)
        s=slice(l,h)
        z=lat[ev.second.between(l,h-1)]
        e=(y-p)[s]
        assert len(z)==sum(y[s])
        rows.append(dict(**base,scene=label,events=len(z),sla=100*(z>1000).mean(),
            rmse=np.sqrt(np.mean(e**2)),mae=np.abs(e).mean(),under_pct=100*(e>0).mean(),
            over_pct=100*(e<0).mean(),under=np.maximum(e,0).mean(),over=np.maximum(-e,0).mean(),
            mean_ms=z.mean(),p95=z.quantile(.95),p99=z.quantile(.99),throughput=done[s].mean(),
            backlog=q[s].mean(),peak=q[s].max(),replicas=replicas[s].mean(),rep_s=replicas[s].sum()))
    for k,col in zip(['sla','p95','throughput','backlog','rep_s'],['sla_missed_pct','p95_scheduled_to_completion_ms','throughput_events_per_s','mean_backlog','logical_replica_seconds']):
        np.testing.assert_allclose(rows[-1][k],m[col])
    return rows,ts

def audit(folder,ids):
    rows=[]; series=[]
    for seed in ids:
        for policy in policies:
            r,t=check(Path(folder),seed,policy)
            rows.extend(r); series.append(t)
    df=pd.DataFrame(rows)
    df.to_csv(out/f'{folder}.csv',index=False)
    pd.concat(series).to_csv(out/f'{folder}_seconds.csv',index=False)
    if folder=='confirmation':
        idx=['seed','scene']
        dif=df.copy()
        base=df[df.policy=='RMSE'].set_index(idx)
        cols=list(df.columns[3:])
        dif[cols]=df[cols]-base.loc[pd.MultiIndex.from_frame(df[idx]),cols].reset_index(drop=True)
        dif.to_csv(out/'differences.csv',index=False)
        for data,name in [(df,'stats'),(dif,'delta_stats')]:
            data.melt(id_vars=['seed','scene','policy']).groupby(['scene','policy','variable']).value.agg(['mean','std','median','count']).to_csv(out/f'{name}.csv')

if __name__=='__main__':
    assert __debug__
    audit('paired',[101,202])
    audit('confirmation',seeds)
    import figures


