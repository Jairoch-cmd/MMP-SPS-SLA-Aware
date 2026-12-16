import argparse
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
p=argparse.ArgumentParser();p.add_argument("path",type=Path);a=p.parse_args()
d=pd.read_csv(a.path);out=a.path.parent
labels={"RMSE":"RMSE","Asym4":"Asymmetric (α=4)","RMSE_reserve10":"RMSE + 10% reserve"}
names=[labels.get(x,x) for x in d.policy];x=np.arange(len(d))
fig,ax=plt.subplots(1,3,figsize=(13,4.5),layout="constrained")
colors=["#406986","#18857e","#d69a48"]
for a,key,title,fmt in zip(ax,["sla_missed_pct","p95_scheduled_to_completion_ms","mean_logical_replicas"],["SLA missed (%)","p95 end-to-end latency (ms)","Mean logical replicas"],["%.2f","%.0f","%.2f"]):
    vals=d[key].to_numpy()
    bars=a.bar(x,vals,color=colors[:len(d)],width=.58)
    a.set_xticks(x,names,rotation=18,ha="right");a.set_title(title,fontsize=12);a.grid(axis="y",alpha=.2);a.set_ylim(0,max(vals)*1.2)
    a.bar_label(bars,fmt=fmt,padding=3,fontsize=10)
fig.suptitle("Apache Storm 2.8.0 — 30 s pilot, identical synthetic replay",fontsize=15)
fig.savefig(out/"comparison.png",dpi=170);plt.close(fig)
fig,axes=plt.subplots(2,1,figsize=(10,6.5),sharex=True,layout="constrained")
for name,color,run in zip(names,colors,d.run):
    decisions=pd.read_csv(out/run/"decisions.csv")
    ticks=pd.read_csv(out/run/"ticks.csv")
    duration=int(d.loc[d.run==run,"seconds"].iloc[0])
    x=np.r_[decisions.second,duration];y=np.r_[decisions.active_replicas,decisions.active_replicas.iloc[-1]]
    axes[0].step(x,y,where="post",label=name,color=color)
    axes[1].plot(ticks.second,ticks.pending,label=name,color=color)
axes[0].set_ylabel("Logical replicas");axes[1].set_ylabel("Pending ACKs");axes[1].set_xlabel("Second")
for a in axes:a.legend();a.grid(alpha=.2)
fig.suptitle("Storm control decisions and observed pending tuples",fontsize=15)
fig.savefig(out/"decisions.png",dpi=170)
