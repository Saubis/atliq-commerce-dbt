# ADF exports to add here

Add sanitized exports for the actual factory objects:

- Parent pipeline: `PL_Atliq_Bronze_Ingestion`
- Child pipelines: `PL_Full_Table_Load`, `PL_Incremental_Table_Load`
- Datasets: `DS_AzureSQL_GenericTable`, `DS_ADLS_Bronze_Parquet`, and any binary/CSV datasets actually used
- Linked services: `LS_AzureSQL`, `LS_ADLS`, `LS_Databricks` — remove passwords, tokens, storage keys and embedded secrets; use Key Vault references or placeholders
- Trigger: nightly schedule (for example 01:00 Asia/Kolkata)

Export JSON from ADF Studio / its Git or ARM-template publishing workflow, then inspect every JSON file before committing. Do not commit live credentials. Include the trigger JSON or a screenshot if the trigger is not exportable independently.
