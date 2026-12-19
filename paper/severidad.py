from pathlib import Path
import numpy as np
import pandas as pd

here=Path(__file__).resolve().parent
root=here.parent/'mmp_storm'
fields=['mean_ms','p50_ms','p95_ms','p99_ms']

def describe(x):
    return dict(zip(fields,[np.mean(x),*np.percentile(x,[50,95,99])]))

for folder,label,n in [('paired','exploracion',14),('confirmation','confirmacion',35)]:
    dest=here/label
    dest.mkdir(exist_ok=True)
    records=pd.read_csv(root/'analysis'/f'{folder}.csv').query("scene=='total'").copy()
    assert len(records)==n and not records.duplicated(['seed','policy']).any()
    late=[]; pools={}
    for r in records.itertuples():
        path=root/folder/str(r.seed)/r.policy
        ev=pd.concat([pd.read_csv(f,dtype='int64') for f in path.glob('events-*.csv')])
        np.testing.assert_array_equal(np.sort(ev.id),np.arange(r.events))
        ns=(ev.completed_ns-ev.scheduled_ns).to_numpy()
        x=ns[ns>1000000000]/1e6
        np.testing.assert_allclose(100*len(x)/len(ns),r.sla)
        assert len(x)>0
        pools.setdefault(r.policy,[]).append(x)
        late.append(dict(late=len(x),**describe(x)))
    records=records.rename(columns={'mean_ms':'all_mean_ms','p95':'all_p95_ms','p99':'all_p99_ms'})
    for key,val in pd.DataFrame(late).items():
        records['late_count' if key=='late' else 'late_'+key]=val.values
        if key!='late':
            records['excess_'+key]=val.values-1000
    records=records.drop(columns='scene')
    records.to_csv(dest/'corridas.csv',index=False)
    v=records.set_index(['seed','policy'])
    delta=v.sub(v.xs('RMSE',level='policy'),level='seed')
    delta.to_csv(dest/'diferencias.csv')
    for data,file in [(v,'estadisticas'),(delta,'estadisticas_diferencias')]:
        data.reset_index().melt(id_vars=['seed','policy']).groupby(['policy','variable']).value.agg(['mean','std','median','count']).to_csv(dest/(file+'.csv'))
    pooled=[]
    for p,parts in pools.items():
        x=np.concatenate(parts)
        pooled.append(dict(policy=p,late_count=len(x),**describe(x)))
    pd.DataFrame(pooled).to_csv(dest/'tardios_agrupados.csv',index=False)
    cols=['late_count','late_mean_ms','late_p95_ms','late_p99_ms']
    print(label,records.events.sum())
    print(v.groupby(level='policy')[cols].mean().round(2))
    print(delta.xs('Asym4',level='policy')[cols].round(2))
    print(pd.DataFrame(pooled).set_index('policy').loc[['RMSE','Asym4']].round(2))
