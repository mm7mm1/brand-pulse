"""Write a synthetic 120-day lake through the real ingestion code, so CI can run the
whole dbt build - models, unit tests, data tests - with no network and no credentials.

    python tests/make_sample_lake.py data/lake
"""

import sys
from datetime import date, timedelta

from pulse.config import load_brands
from pulse.ingest import run
from pulse.lake import Lake
from pulse.synthetic import SyntheticClient

if __name__ == "__main__":
    end = date.today() - timedelta(days=1)
    run(load_brands(), SyntheticClient(), Lake(sys.argv[1]), end - timedelta(days=119), end)
