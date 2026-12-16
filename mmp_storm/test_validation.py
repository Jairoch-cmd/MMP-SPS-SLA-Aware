import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
import shutil
import pandas as pd
import numpy as np
from serve_selector import select
from model_selector import scores
from summarize_storm import summarize

class Checks(unittest.TestCase):
    def test_direction(self):
        np.testing.assert_allclose(scores([10],[[8,12]],4),[4,2])

    def test_causality(self):
        y=np.random.default_rng(1).poisson(300,80)
        def decide():
            return select(y[:60],10,'adaptive',limit=12,seed=101)
        first=decide()
        y[60:]=9999
        self.assertEqual(first,decide())
        self.assertGreaterEqual(first['margin'],0)

    def test_archive(self):
        with TemporaryDirectory() as tmp:
            for _,row in pd.read_csv('storm_runs/comparison.csv').iterrows():
                d=Path(tmp)/row.policy
                shutil.copytree(Path('storm_runs')/row.policy,d)
                for k,v in summarize(d).items():
                    if isinstance(v,str):
                        self.assertEqual(v,row[k])
                    else:
                        np.testing.assert_allclose(v,row[k])

if __name__=='__main__':
    unittest.main()
