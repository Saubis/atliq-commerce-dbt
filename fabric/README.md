# Fabric M6 implementation notes

A regular Lakehouse requires a workspace backed by Fabric trial or paid capacity and Contributor (or higher) permissions. The current account screenshots showed Power BI-only trial eligibility, so M6 remains blocked until eligible Fabric capacity is assigned. Do not treat Mirrored Lakehouse as a substitute for the guide's OneLake shortcut design.

Once eligible capacity is available:

1. Create workspace `Atliq-Commerce-Analytics` and Lakehouse `LH_Atliq_Commerce`.
2. Verify the actual Delta paths for all five Gold tables with `DESCRIBE DETAIL` and ensure each table folder contains `_delta_log`.
3. Create a workspace identity and grant `Storage Blob Data Reader` on `atliqcapstonedlgen2` (or use an approved delegated identity/ACL model).
4. In the Lakehouse Tables section, create one ADLS Gen2 shortcut for each exact Delta table folder using the DFS endpoint `https://atliqcapstonedlgen2.dfs.core.windows.net` and the path within the `lakehouse` filesystem. Use the exact verified path, not an assumed `/gold` path.
5. Create a semantic model over `fact_sales`, `dim_customer`, `dim_product`, `dim_date`, `fact_web_sessions`.
6. Create the relationships, measures, five visuals and date/category slicers specified in the implementation guide.
7. Document the revenue definition: exclude Cancelled from gross revenue, show Returned separately, and define Net Revenue = Gross Revenue - Returned Revenue.

The Fabric trial does not support Copilot. Copilot is not a required M1–M7 deliverable; do not purchase capacity solely for Copilot without deciding that cost separately.
