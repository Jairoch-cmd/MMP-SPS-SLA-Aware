"""Run from mmp_storm with Python 3.10 and the project venv."""
from pathlib import Path
import sys, subprocess, random
import numpy as np
import pandas as pd
from run_storm import POLICIES

root=Path(sys.argv[1])
root.mkdir()
for seed in [101,202]:
    rng=np.random.default_rng(seed)
    t=np.arange(100)
    rate=np.full(100,350.)
    rate[70:80]+=180*np.sin(2*np.pi*t[70:80]/5)
    rate[82:85]=1080
    rate[90:]=800
    trace=root/f'{seed}.csv'
    pd.DataFrame(dict(events=rng.poisson(rate))).to_csv(trace,index=False)
    order=list(POLICIES)
    random.Random(seed).shuffle(order)
    subprocess.run([sys.executable,'run_storm.py','--storm-home','../apache-storm-2.8.0',
        '--trace',str(trace),'--output',str(root/str(seed)),'--seconds','40','--policies',*order],check=True)
subprocess.run([sys.executable,'report.py',str(root)],check=True)
