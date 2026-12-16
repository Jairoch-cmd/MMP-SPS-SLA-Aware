"""Controlled, causal replay of a single SPS operator, inspired by MMP-SPS."""
from __future__ import annotations
import argparse, json, math, warnings, time
from pathlib import Path
from collections import deque
import numpy as np
import pandas as pd
from sklearn.linear_model import LinearRegression, BayesianRidge, Ridge, SGDRegressor
from sklearn.ensemble import RandomForestRegressor
from sklearn.neural_network import MLPRegressor
from sklearn.svm import SVR
from sklearn.exceptions import ConvergenceWarning
from model_selector import choose

NAMES = ["Basic", "LR", "FFT", "ANN", "RF", "Bayesian", "SGD", "Ridge", "SVM"]
TRAIN, HORIZON, HISTORY = 30, 10, 30
POLICIES = [("RMSE",1.,0.), ("Asym-2",2.,0.), ("Asym-4",4.,0.), ("Asym-8",8.,0.),
            ("RMSE+10% reserve",1.,0.1), ("SLA-cost",1.,0.)]

def workload(kind, seed, n=1200):
    """Entirely synthetic stress tests, not original Twitter/DNS datasets."""
    rng = np.random.default_rng(seed)
    t = np.arange(n)
    if kind == "burst":
        mu = 350 + 90*np.sin(2*np.pi*t/180) + 40*np.sin(2*np.pi*t/38)
        for start in range(70,n,95):
            start += int(rng.integers(-18,19))
            duration = int(rng.integers(9,38))
            height = float(rng.uniform(280,950))
            idx = np.arange(start,min(n,start+duration))
            mu[idx] += height*np.exp(-(idx-start)/(duration*.65))
    elif kind == "periodic_burst":
        mu = 450+150*np.sin(2*np.pi*t/90)+65*np.sin(2*np.pi*t/30)
        for start in range(90,n,140):
            start += int(rng.integers(-20,21))
            duration = int(rng.integers(7,24))
            mu[start:min(n,start+duration)] += rng.uniform(300,650)
    else:
        raise ValueError(kind)
    return rng.poisson(np.maximum(mu,1)).astype(int)

def predict(samples, horizon=HORIZON, seed=0):
    """Nine model families, trained only on prior samples.
    Time as covariate (as in public repo); scale for numerical stability.
    Basic repeats last horizon; FFT extrapolates detrended dominant periods.
    """
    y = np.asarray(samples,float)
    n=len(y)
    scale=max(np.median(y),1.)
    x=np.linspace(-1,1,n).reshape(-1,1)
    xf=(2*np.arange(n,n+horizon)/(n-1)-1).reshape(-1,1)
    yn=y/scale
    estimators={
      "LR": LinearRegression(),
      "ANN": MLPRegressor(hidden_layer_sizes=(16,),solver="lbfgs",max_iter=140,random_state=seed),
      "RF": RandomForestRegressor(n_estimators=24,random_state=seed,n_jobs=1),
      "Bayesian": BayesianRidge(),
      "SGD": SGDRegressor(random_state=seed,max_iter=500,tol=1e-4),
      "Ridge": Ridge(alpha=1.),
      "SVM": SVR(C=1.,epsilon=.05)
    }
    baseline=np.resize(y[-horizon:],horizon)
    trend=np.polyfit(np.arange(n),y,1)
    resid=y-np.polyval(trend,np.arange(n))
    spectrum=np.fft.rfft(resid)
    spectrum[0]=0
    keep=np.argsort(np.abs(spectrum))[-3:]
    filtered=np.zeros_like(spectrum)
    filtered[keep]=spectrum[keep]
    periodic=np.fft.irfft(filtered,n=n)
    fft=np.polyval(trend,np.arange(n,n+horizon))+np.resize(periodic,horizon)
    out={"Basic":baseline,"FFT":fft}
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore",category=ConvergenceWarning)
        for name, model in estimators.items():
            out[name]=model.fit(x,yn).predict(xf)*scale
    predictions=np.column_stack([out[k] for k in NAMES])
    if not np.isfinite(predictions).all():
        raise RuntimeError("Non-finite forecasts")
    return np.maximum(0,predictions)

def forecasts(y, seed):
    """Nonoverlapping ten-second predictions; row t generated before y[t] is seen."""
    p=np.full((len(y),len(NAMES)),np.nan)
    for t in range(TRAIN,len(y),HORIZON):
        p[t:t+HORIZON]=predict(y[t-TRAIN:t],min(HORIZON,len(y)-t),seed)
    return p

def sla_cost_scores(actual, history, capacity, max_replicas, planning, sla, beta=.1):
    """Counterfactual replay over *observed* history, one candidate at a time.
    Cost = fraction of events late + beta * provisioned capacity / arrivals.
    Cost penalizes SLA misses directly; excess capacity adds resource cost.
    History starts with an empty queue for every candidate, a stated approximation.
    """
    actual = np.asarray(actual, int)
    total = max(1, int(actual.sum()))
    scores=[]
    for pred in history.T:
        cohorts=deque(); backlog=0; late=0; provisioned=0; replicas=1
        def serve(now, slots):
            nonlocal backlog,late
            while cohorts and slots:
                born,count=cohorts[0]
                take=min(count,slots)
                late+=take*(now-born+1>sla)
                backlog-=take;slots-=take
                if count==take: cohorts.popleft()
                else: cohorts[0]=(born,count-take)
        for t,a in enumerate(actual):
            if t%planning==0:
                block=pred[t:t+planning]
                replicas=int(np.clip(math.ceil((backlog+block.sum())/(capacity*len(block))),1,max_replicas))
            if a: cohorts.append((t,int(a)));backlog+=int(a)
            provisioned+=replicas*capacity
            serve(t,replicas*capacity)
        t=len(actual)
        while backlog:
            serve(t,replicas*capacity);t+=1
        scores.append(late/total+beta*provisioned/total)
    return np.array(scores)

def run(y,p,policy,alpha,reserve,capacity=100,max_replicas=25,planning=5,sla=1):
    """FIFO, batched arrivals at integer seconds, completion at end of seconds.
    At plan boundaries, backlog plus predicted arrivals determine replicas.
    SLA in integer seconds; final queue is drained at last allocated capacity.
    Resource/time metrics exclude drain; event completion metrics include drain.
    """
    if HORIZON%planning or sla<1 or capacity<1 or max_replicas<1:
        raise ValueError("planning must divide horizon; other params positive")
    start=TRAIN+HISTORY
    queue=deque()
    q=0; rep=1; selected=0
    total=0; done=0; late=0; latencies={}
    rows=[]; previous=0
    def service(t, slots):
        nonlocal q,done,late
        processed=0
        while queue and slots:
            born,count=queue[0]
            take=min(slots,count)
            age=t-born+1
            latencies[age]=latencies.get(age,0)+take
            late+=take*(age>sla)
            q-=take; done+=take; processed+=take; slots-=take
            if take==count: queue.popleft()
            else: queue[0]=(born,count-take)
        return processed
    for t in range(start,len(y)):
        if t%HORIZON==0:
            if policy=="SLA-cost":
                selected=int(np.argmin(sla_cost_scores(y[t-HISTORY:t],p[t-HISTORY:t],
                    capacity,max_replicas,planning,sla)))
            else:
                selected=choose(y[t-HISTORY:t],p[t-HISTORY:t],alpha)
        forecast=float(p[t,selected])
        if t%planning==0:
            block=p[t:min(t+planning,len(y)),selected]
            rep=int(np.clip(math.ceil((q+np.sum(block)*(1+reserve))/(capacity*len(block))),1,max_replicas))
        arrivals=int(y[t]); total+=arrivals
        if arrivals: queue.append((t,arrivals)); q+=arrivals
        processed=service(t,rep*capacity)
        rows.append((t,arrivals,forecast,NAMES[selected],rep,rep*capacity,processed,q,
                     rep-previous if previous else 0))
        previous=rep
    end_backlog=q
    t=len(y)
    while q:
        service(t,rep*capacity); t+=1
    assert done==total and q==0
    d=pd.DataFrame(rows,columns=["second","arrivals","forecast","model","replicas","capacity","processed","queue","replica_change"])
    delay_sum=sum(a*c for a,c in latencies.items())
    cumulative=0; p95=0
    for a,c in sorted(latencies.items()):
        cumulative+=c
        if cumulative>=.95*total: p95=a; break
    error=d.arrivals-d.forecast
    ideal_peak=max(1, math.ceil(max(y[start:])/capacity))
    summary=dict(policy=policy,alpha=alpha,reserve=reserve,events=total,
        rmse=float(np.sqrt(np.mean(error**2))),
        underprediction_pct=float(100*np.mean(error>0)),
        mean_replicas=float(d.replicas.mean()),replica_seconds=int(d.replicas.sum()),
        resource_savings_pct=float(100*(1-d.replicas.mean()/ideal_peak)),
        throughput_degradation_pct=float(100*np.abs(d.arrivals-d.processed).sum()/max(total,1)),
        sla_missed_pct=float(100*late/max(total,1)),sla_missed_events=int(late),
        mean_latency_s=float(delay_sum/max(total,1)),p95_latency_s=p95,
        mean_queue=float(d.queue.mean()),peak_queue=int(d.queue.max()),
        end_backlog=int(end_backlog),drain_seconds=t-len(y),
        replica_changes=int(d.replica_change.abs().sum()))
    return summary,d

def plots(summary, trace, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    colors=["#345b85","#28a39b","#197a75","#124e49","#d18537","#a95b9b"]
    metrics=[("sla_missed_pct","SLA missed (%)"),("mean_replicas","Mean active replicas"),
             ("mean_latency_s","Mean delay (s; simulated)"),("rmse","RMSE (events/s)")]
    fig,axes=plt.subplots(2,2,figsize=(12,8),layout="constrained")
    workloads=list(summary.workload.unique()); policies=[p[0] for p in POLICIES]
    for ax,(key,label) in zip(axes.flat,metrics):
        x=np.arange(len(workloads)); width=.13
        for j,policy in enumerate(policies):
            group=summary[summary.policy==policy].groupby("workload")[key]
            means=group.mean().reindex(workloads); sd=group.std().fillna(0).reindex(workloads)
            ax.bar(x+(j-(len(policies)-1)/2)*width,means,width,yerr=sd,color=colors[j],capsize=3,label=policy)
        ax.set_xticks(x,workloads); ax.set_ylabel(label); ax.grid(axis="y",alpha=.2)
    axes[0,0].legend(fontsize=8)
    fig.suptitle("Controlled replay — mean and sample SD across runs",fontsize=15)
    fig.savefig(output/"comparison.png",dpi=170); plt.close(fig)
    fig,ax=plt.subplots(figsize=(9,6),layout="constrained")
    for j,policy in enumerate(policies):
        s=summary[summary.policy==policy]
        for name,g in s.groupby("workload"):
            ax.scatter(g.mean_replicas.mean(),g.sla_missed_pct.mean(),c=colors[j],
                       marker="o" if name==workloads[0] else "s",s=70,label=f"{name}: {policy}")
    ax.set(xlabel="Mean active replicas (lower is better)",ylabel="SLA missed (%) (lower is better)",
           title="Resource/SLA trade-off (scenario means)")
    ax.grid(alpha=.2); ax.legend(fontsize=7,ncol=2)
    fig.savefig(output/"tradeoff.png",dpi=170); plt.close(fig)
    if len(trace):
        a=trace[(trace.workload==workloads[0]) & (trace.seed==trace.seed.iloc[0])]
        a=a[a.second<260]
        fig,axes=plt.subplots(2,1,figsize=(12,6),sharex=True,layout="constrained")
        base=a[a.policy=="RMSE"]
        axes[0].plot(base.second,base.arrivals,label="Arrivals",color="#202c3a",lw=1.4)
        for policy,color in [("RMSE",colors[0]),("Asym-4",colors[2])]:
            g=a[a.policy==policy]
            axes[0].step(g.second,g.capacity,where="post",label=policy+" capacity",color=color,alpha=.9)
            axes[1].plot(g.second,g.queue,label=policy,color=color)
        axes[0].set_ylabel("Events/s");axes[1].set_ylabel("Queued events");axes[1].set_xlabel("Second")
        for ax in axes: ax.legend();ax.grid(alpha=.2)
        fig.suptitle("Example trace, identical workload")
        fig.savefig(output/"trace.png",dpi=170);plt.close(fig)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",default="results")
    parser.add_argument("--seeds",type=int,nargs="+",default=[11,22,33,44,55])
    parser.add_argument("--seconds",type=int,default=1200)
    parser.add_argument("--planning",type=int,choices=[1,5,10],default=5)
    parser.add_argument("--capacity",type=int,default=100)
    parser.add_argument("--max-replicas",type=int,default=25)
    parser.add_argument("--sla",type=int,default=1)
    parser.add_argument("--csv",type=Path,nargs="+",help="Optional actual traces, one integer nonnegative events column per second")
    args=parser.parse_args()
    if args.seconds<TRAIN+HISTORY+HORIZON: parser.error("too few seconds")
    output=Path(args.output);output.mkdir(parents=True,exist_ok=True)
    summaries=[]; traces=[]; preds=[]
    if args.csv:
        jobs=[]
        for file in args.csv:
            df=pd.read_csv(file)
            raw=pd.to_numeric(df["events"]).to_numpy(dtype=float)
            if not np.isfinite(raw).all() or (raw<0).any() or (raw!=np.floor(raw)).any() or len(raw)<70:
                parser.error(f"Invalid events column in {file}")
            for seed in args.seeds: jobs.append((file.stem,seed,raw.astype(int)[:args.seconds]))
    else:
        jobs=[(kind,seed,workload(kind,seed,args.seconds)) for kind in ["burst","periodic_burst"] for seed in args.seeds]
    for name,seed,y in jobs:
        print(f"Forecasting {name}, seed {seed}",flush=True)
        p=forecasts(y,seed)
        f=pd.DataFrame(p,columns=NAMES).assign(second=np.arange(len(y)),actual=y,workload=name,seed=seed)
        preds.append(f)
        for policy,alpha,reserve in POLICIES:
            s,d=run(y,p,policy,alpha,reserve,args.capacity,args.max_replicas,args.planning,args.sla)
            summaries.append(dict(workload=name,seed=seed,**s))
            traces.append(d.assign(workload=name,seed=seed,policy=policy))
    summary=pd.DataFrame(summaries);trace=pd.concat(traces,ignore_index=True)
    summary.to_csv(output/"runs.csv",index=False)
    trace.to_csv(output/"timeseries.csv",index=False)
    pd.concat(preds,ignore_index=True).to_csv(output/"forecasts.csv",index=False)
    keys=["rmse","sla_missed_pct","mean_replicas","mean_latency_s","p95_latency_s","mean_queue",
          "throughput_degradation_pct","resource_savings_pct","replica_seconds","end_backlog"]
    agg=summary.groupby(["workload","policy"],sort=False)[keys].agg(["mean","std"])
    agg.to_csv(output/"summary.csv")
    paired=summary.merge(summary[summary.policy=="RMSE"],on=["workload","seed"],suffixes=("","_baseline"))
    for k in keys: paired[k+"_delta"]=paired[k]-paired[k+"_baseline"]
    paired[["workload","seed","policy"]+[k+"_delta" for k in keys]].to_csv(output/"paired_deltas.csv",index=False)
    metadata=dict(data="external CSV" if args.csv else "synthetic; NOT original paper datasets",
         sources=[str(p) for p in args.csv] if args.csv else None,
         seeds=args.seeds,seconds=args.seconds,training_s=TRAIN,horizon_s=HORIZON,
         selection_history_s=HISTORY,planning_s=args.planning,capacity_per_replica=args.capacity,
         max_replicas=args.max_replicas,sla_s=args.sla,policies=POLICIES,models=NAMES,sla_cost_beta=.1)
    (output/"metadata.json").write_text(json.dumps(metadata,indent=2))
    plots(summary,trace,output)
    print(summary.groupby(["workload","policy"],sort=False)[keys[:8]].mean().round(3).to_string(),flush=True)

if __name__=="__main__":
    main()
