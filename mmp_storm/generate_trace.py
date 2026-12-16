import argparse
import pandas as pd
from experiment import workload
p=argparse.ArgumentParser();p.add_argument("--kind",choices=["burst","periodic_burst"],default="burst")
p.add_argument("--seed",type=int,default=101);p.add_argument("--seconds",type=int,default=1200)
p.add_argument("--output",required=True);a=p.parse_args()
pd.DataFrame({"events":workload(a.kind,a.seed,a.seconds)}).to_csv(a.output,index=False)
