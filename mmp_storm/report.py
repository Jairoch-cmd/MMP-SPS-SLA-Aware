"""Validate paired Storm runs, including independent causal forecast reconstruction."""
import os
os.environ.update(OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1')
import sys
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from serve_selector import select
from run_storm import POLICIES
from summarize_storm import summarize

root=Path(sys.argv[1])
rows=[]
windows=[]
for seed in (101,202):
    trace=pd.read_csv(root/f'{seed}.csv').events.to_numpy()
    for policy,(method,alpha,reserve) in POLICIES.items():
        d=root/str(seed)/policy
        m=summarize(d)
        a=pd.read_csv(d/'acks.csv')
        n=m['offered']
        assert m['logs_complete'] and m['acked']==n and len(a)==n
        assert not any(m[k] for k in ('failed','pending','missing','duplicate_rows','fallback_forecasts'))
        np.testing.assert_array_equal(np.sort(a.event_id),np.arange(n))
        np.testing.assert_array_equal(pd.read_csv(d/'offered.csv').events,trace[60:])
        dec=pd.read_csv(d/'decisions.csv')
        np.testing.assert_array_equal(dec.second,np.arange(0,40,5))
        cfg=dict(x.split('=',1) for x in (d/'config.txt').read_text().splitlines())
        assert [int(cfg[k]) for k in ('seconds','service_ms','max_replicas','capacity')]==[40,10,12,100]
        assert float(cfg['reserve'])==reserve and float(cfg['alpha'])==alpha
        errors=[]
        for j,scene in enumerate(['estable','periódico','ráfaga','escalón']):
            t=10*j
            result=select(trace[t:t+60],10,method,alpha,limit=12,seed=101)
            p=np.array(result['predictions'])
            pair=dec.iloc[j*2:j*2+2]
            assert (pair.model==result['selected_model']).all()
            np.testing.assert_allclose(pair.forecast_events,p.reshape(2,5).sum(1),atol=.00051,rtol=0)
            e=trace[t+60:t+70]-p
            errors.extend(e)
            windows.append(dict(seed=seed,policy=policy,scene=scene,model=result['selected_model'],
                margin=result.get('margin',0),actual=trace[t+60:t+70].sum(),forecast=p.sum(),
                backlog_start=pair.backlog.iloc[0],replica_seconds=5*pair.active_replicas.sum()))
        e=np.array(errors)
        rows.append(dict(seed=seed,rmse=np.sqrt(np.mean(e**2)),mae=np.abs(e).mean(),
                         under_pct=100*np.mean(e>0),**m))
df=pd.DataFrame(rows)
df.to_csv(root/'runs.csv',index=False)
pd.DataFrame(windows).to_csv(root/'windows.csv',index=False)
metrics=['sla_missed_pct','logical_replica_seconds','rmse','mae','under_pct','mean_api_ms',
         'mean_scheduled_to_completion_ms','p95_scheduled_to_completion_ms',
         'p99_scheduled_to_completion_ms','throughput_events_per_s','mean_backlog']
df.groupby('policy')[metrics].agg(['mean','std']).to_csv(root/'summary.csv')
diff=df.set_index(['seed','policy'])[metrics].sub(df[df.policy=='RMSE'].set_index('seed')[metrics],level='seed')
diff.to_csv(root/'paired_delta.csv')
fig,axes=plt.subplots(1,3,figsize=(10,3.5),sharey=True,layout='constrained')
for ax,k,title in zip(axes,metrics,['Fuera de SLA (%)','Réplica-segundos lógicos','RMSE (eventos/s)']):
    for seed,marker,color in [(101,'o','#136580'),(202,'x','#bc5217')]:
        v=df[df.seed==seed].set_index('policy').loc[list(POLICIES),k]
        ax.scatter(v,v.index,marker=marker,color=color,label=str(seed))
    ax.set_xlabel(title)
    ax.grid(axis='x',alpha=.25)
    ax.margins(y=.15)
axes[0].legend(title='Semilla',loc='upper center',bbox_to_anchor=(.5,-.22),ncol=2)
fig.savefig(root/'results.pdf')
fig.savefig(root/'results.png',dpi=400)
s=df.groupby('policy')[metrics].mean()
lines=['# Medias de dos semillas','', 'Política | SLA incumplido (%) | Réplica-s | RMSE | Diferencia SLA vs RMSE (pp)',
       '---|---:|---:|---:|---:']
for name,v in s.iterrows():
    lines.append(f'{name} | {v.iloc[0]:.3f} | {v.iloc[1]:.1f} | {v.rmse:.2f} | {v.iloc[0]-s.loc["RMSE"].iloc[0]:+.3f}')
(root/'results.md').write_text('\n'.join(lines)+'\n',encoding='utf8')
