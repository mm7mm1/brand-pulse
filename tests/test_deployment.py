"""What the Terraform root passes to the jobs, against what the code reads."""

import re

from pulse.config import REPO_ROOT


def test_the_transform_job_runs_queries_where_the_datasets_are():
    # Only the datasets' location is a variable; without this dbt submits its jobs in US
    main = (REPO_ROOT / "infra/main.tf").read_text()
    [job] = re.findall(
        r'^resource "google_cloud_run_v2_job" "transform" \{.*?^\}', main, re.MULTILINE | re.DOTALL
    )
    env = dict(re.findall(r'name\s+= "(\w+)"\s+value\s+= (\S+)', job))
    assert env["PULSE_BQ_LOCATION"] == "var.bq_location"
    assert "env_var('PULSE_BQ_LOCATION'" in (REPO_ROOT / "transform/profiles.yml").read_text()
