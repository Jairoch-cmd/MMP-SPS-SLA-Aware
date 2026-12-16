"""Stateless HTTP selector service compatible with upstream PredictorData/Response.
No future actual observations are accepted. Default binds to loopback only.
"""
import argparse,json
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
import numpy as np
from experiment import predict,TRAIN,HISTORY,NAMES,sla_cost_scores
from model_selector import choose,scores

def select(samples,horizon,method,alpha=4.,capacity=100,planning=5,sla=1,limit=25,seed=0):
    y=np.asarray(samples,dtype=float)
    if y.ndim!=1 or len(y)<1 or not np.isfinite(y).all() or (y<0).any():
        raise ValueError("samples must be a nonempty list of nonnegative finite numbers")
    if not isinstance(horizon,int) or horizon<1 or horizon>HISTORY or HISTORY%horizon:
        raise ValueError("prediction_number must divide 30")
    if not isinstance(planning,int) or planning<1 or horizon%planning:
        raise ValueError("planning must divide prediction_number")
    if method not in ("rmse","asymmetric","sla_cost","adaptive"):
        raise ValueError("unsupported method")
    if not np.isfinite(alpha) or alpha<1 or capacity<1 or sla<1 or limit<1:
        raise ValueError("invalid alpha/capacity/sla/limit")
    if len(y)<TRAIN+HISTORY:
        pred=np.resize(y[-horizon:],horizon)
        return {"avg_prediction":float(pred.mean()),"predictions":pred.tolist(),
                "selected_model":"Basic","warmup":True}
    y=y[-(TRAIN+HISTORY):]
    # Reconstruct forecasts for completed historical intervals; each fit excludes its target.
    history=np.vstack([predict(y[t-TRAIN:t],horizon,seed)
        for t in range(TRAIN,TRAIN+HISTORY,horizon)])
    actual=y[TRAIN:]
    margin=np.zeros(len(NAMES))
    if method=="adaptive":
        residual=(actual[:,None]-history).reshape(-1,planning,len(NAMES)).mean(axis=1)
        margin=np.maximum(0,np.quantile(residual,alpha/(1+alpha),axis=0))
        risk=sla_cost_scores(actual,history+margin,capacity,limit,planning,sla)
        sc=risk+0.1*scores(actual,history,alpha)/max(actual.mean(),1)
    elif method=="sla_cost":
        sc=sla_cost_scores(actual,history,capacity,limit,planning,sla)
    else:
        sc=scores(actual,history,1. if method=="rmse" else alpha)
    selected=int(np.argmin(sc))
    pred=predict(y[-TRAIN:],horizon,seed)[:,selected]+margin[selected]
    return {"avg_prediction":float(pred.mean()),"predictions":pred.tolist(),
            "margin":float(margin[selected]),"selected_model":NAMES[selected],"warmup":False,
            "scores":dict(zip(NAMES,map(float,sc)))}

class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            if self.path not in ("/rmse","/asymmetric","/sla_cost","/adaptive"):
                self.send_error(404);return
            length=int(self.headers.get("Content-Length",0))
            if not 0<length<=100000:
                self.send_error(413);return
            d=json.loads(self.rfile.read(length))
            method=self.path[1:]
            result=select(d["samples"],d["prediction_number"],method,
                          alpha=float(d.get("alpha",4.)),capacity=int(d.get("capacity",100)),
                          planning=int(d.get("planning",5)),sla=int(d.get("sla",1)),
                          limit=int(d.get("limit",25)),seed=int(d.get("seed",0)))
            payload=json.dumps(result,allow_nan=False).encode()
            self.send_response(200)
            self.send_header("Content-Type","application/json")
            self.send_header("Content-Length",str(len(payload)))
            self.end_headers();self.wfile.write(payload)
        except (ValueError,KeyError,TypeError) as exc:
            self.send_error(400,str(exc))
if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port",type=int,default=5000)
    parser.add_argument("--host",default="127.0.0.1")
    args=parser.parse_args()
    ThreadingHTTPServer((args.host,args.port),Handler).serve_forever()

