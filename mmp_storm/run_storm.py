"""Build and execute independent Apache Storm LocalCluster runs sequentially."""
import argparse, json, os, shutil, socket, subprocess, sys, time
from pathlib import Path
from summarize_storm import summarize
import pandas as pd

ROOT=Path(__file__).resolve().parent
POLICIES={
    "Adaptive":("adaptive",4.,0.),
    "RMSE":("rmse",1.,0.),"Asym2":("asymmetric",2.,0.),
    "Asym4":("asymmetric",4.,0.),"Asym8":("asymmetric",8.,0.),
    "SLA_cost":("sla_cost",1.,0.),"RMSE_reserve10":("rmse",1.,.1)
}

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--storm-home",required=True,type=Path)
    p.add_argument("--trace",type=Path,default=ROOT/"data/synthetic_burst_101.csv")
    p.add_argument("--output",type=Path,default=ROOT/"new_storm_runs")
    p.add_argument("--seconds",type=int,default=30)
    p.add_argument("--max-replicas",type=int,default=12)
    p.add_argument("--service-ms",type=int,default=10)
    p.add_argument("--sla-ms",type=float,default=1000)
    p.add_argument("--port",type=int,default=15000)
    p.add_argument("--policies",nargs="+",choices=list(POLICIES),default=["RMSE","Asym4","RMSE_reserve10"])
    a=p.parse_args()
    home=a.storm_home.resolve(); trace=a.trace.resolve(); output=a.output.resolve()
    if not (home/"lib/storm-client-2.8.0.jar").is_file() or not (home/"lib/storm-server-2.8.0.jar").is_file():
        p.error("Specify the unpacked Apache Storm 2.8.0 directory")
    if not trace.is_file(): p.error("Trace file not found")
    if a.seconds<10 or a.max_replicas<1 or not 1<=a.service_ms<=1000 or a.sla_ms<=0:
        p.error("Invalid seconds, replicas, service_ms or sla_ms")
    if {"Adaptive","SLA_cost"}.intersection(a.policies) and a.sla_ms!=1000: p.error("SLA_cost selection is calibrated to 1000 ms; use the default SLA")
    if len(pd.read_csv(trace))<a.seconds+60:p.error("Need 60 history bins plus evaluation duration")
    if output.exists(): p.error("Output directory already exists; choose a fresh name")
    output.mkdir(parents=True)
    build=output/"classes";build.mkdir()
    jars=list((home/"lib").glob("*.jar"))
    cp=os.pathsep.join(map(str,jars))
    compiler=["javac"] if shutil.which("javac") else ["java","-m","jdk.compiler/com.sun.tools.javac.Main"]
    subprocess.run(compiler+["-proc:none","-cp",cp,"-d",str(build),
        str(ROOT/"storm/src/main/java/udp/bigdata/AdaptiveStorm.java")],check=True,cwd=ROOT)
    cp=os.pathsep.join([str(build),str(home/"lib"/"*"),str(home/"conf")])
    with socket.socket() as sock:
        try:sock.bind(("127.0.0.1",a.port))
        except OSError:p.error("Selector port in use; choose another --port")
    env=dict(os.environ,OPENBLAS_NUM_THREADS="1",OMP_NUM_THREADS="1")
    with (output/"predictor.log").open("w") as f:
        api=subprocess.Popen([sys.executable,str(ROOT/"serve_selector.py"),"--port",str(a.port)],
                             cwd=ROOT,stdout=f,stderr=subprocess.STDOUT,env=env)
        try:
            for _ in range(400):
                if api.poll() is not None:raise RuntimeError("Predictor exited")
                try:
                    with socket.create_connection(("127.0.0.1",a.port),timeout=.2):break
                except OSError:time.sleep(.1)
            else:raise RuntimeError("Predictor did not become ready")
            results=[]
            for policy in a.policies:
                method,alpha,reserve=POLICIES[policy]
                run=output/policy; run.mkdir()
                print("Running",policy,flush=True)
                command=["java","-Xmx1800m","-cp",cp,"udp.bigdata.AdaptiveStorm",
                         str(trace),str(run),f"http://127.0.0.1:{a.port}/{method}",policy,
                         str(a.seconds),str(a.max_replicas),str(a.service_ms),str(alpha),str(reserve)]
                with (run/"storm.log").open("w") as log:
                    subprocess.run(command,cwd=ROOT,stdout=log,stderr=subprocess.STDOUT,
                                   timeout=a.seconds+130,check=True)
                metrics=summarize(run,a.sla_ms); results.append(metrics)
                if not metrics["logs_complete"] or metrics["fallback_forecasts"]:
                    print("WARNING: invalid/incomplete comparison run:",policy,file=sys.stderr)
                pd.DataFrame(results).to_csv(output/"comparison.csv",index=False)
                print(json.dumps(metrics,indent=2),flush=True)
        finally:
            api.terminate()
            try:api.wait(timeout=5)
            except subprocess.TimeoutExpired:api.kill();api.wait()
    print("Results:",output/"comparison.csv")
if __name__=="__main__":main()

