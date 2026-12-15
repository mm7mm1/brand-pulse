"""Replace a remote lake with a local one, byte for byte:

    python tests/mirror_lake.py data/lake gs://<bucket>

The integration run builds DuckDB from the local files and BigQuery from this copy, so
both read identical input - including _loaded_at, which a second ingestion would change.
"""

import os
import sys

import pyarrow.fs as pafs


def uri(path: str) -> str:
    return path.rstrip("/") if "://" in path else os.path.abspath(path)


if __name__ == "__main__":
    source, target = uri(sys.argv[1]), uri(sys.argv[2])
    fs, root = pafs.FileSystem.from_uri(target)
    fs.delete_dir_contents(f"{root}/pageviews", missing_dir_ok=True)
    pafs.copy_files(f"{source}/pageviews", f"{target}/pageviews")
