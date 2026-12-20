import tempfile
import unittest
from pathlib import Path
from benchmark.pandas_engine import run
from benchmark.export import export

class AggregationTest(unittest.TestCase):
    def test_known_orders(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp); source=root/'input'; source.mkdir()
            (source/'part-000.csv').write_text('1,7,9,2,100,86400,3\n2,7,9,1,300,86401,3\n3,8,10,3,200,172800,4\n')
            run(source,root/'out',chunk=2)
            rows=set((root/'out'/'part-00000').read_text().splitlines())
            self.assertIn('P|7\t2\t500',rows)
            self.assertIn('C|9\t2\t500',rows)
            self.assertIn('D|1\t2\t500',rows)
            self.assertIn('G|8|4\t1\t600',rows)
            export(root/'out',root/'reports')
            self.assertIn('3,2,500,250.0',(root/'reports'/'region_aov.csv').read_text())

if __name__=='__main__': unittest.main()
