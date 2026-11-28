# Databricks exports to add here

Export the Silver notebook `01_silver_transformations` as source (`.py` or `.ipynb`) into `notebooks/`. Keep the `run_date` parameter and the Bronze root/path pattern in the source.

Add the Databricks Workflow/job JSON or a screenshot of the job tasks and dependencies. The orchestration must run Silver before Gold; Gold uses `JOB_Atliq_Gold_Build` in the current project setup.

Remove workspace IDs, tokens, secrets and account-specific credentials before committing. Workspace object IDs and non-secret resource names are acceptable if useful for reproducibility.
