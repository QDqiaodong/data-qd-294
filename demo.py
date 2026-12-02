from pathlib import Path
from tempfile import TemporaryDirectory

from enrichment import Correction, Enricher, Match


def exercise(path):
    materialized = Enricher(path)
    materialized.revise('sku-1', 10, 100)
    materialized.revise('sku-1', 30, 300)
    assert materialized.observe('a', 'sku-1', 5) is None
    assert materialized.observe('b', 'sku-1', 20) == Match(10, 100)
    assert materialized.observe('c', 'sku-1', 30) == Match(30, 300)
    materialized.revise('sku-1', 0, 50)
    materialized.revise('sku-1', 20, 200)
    materialized = Enricher(path)
    try:
        materialized.observe('b', 'sku-1', 31)
    except ValueError:
        return materialized.corrections(), materialized.observe('c', 'sku-1', 30)
    raise AssertionError('conflicting identity was accepted')


EXPECTED = (Correction(1, 'a', None, Match(0, 50)),
            Correction(2, 'b', Match(10, 100), Match(20, 200)))

if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        receipts, later = exercise(Path(tmp) / 'matches.db')
        assert (receipts, later) == (EXPECTED, Match(30, 300))
        print('a=unmatched->50 b=100->200 c=300 receipts=1,2 conflicting_id=rejected')
