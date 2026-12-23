ETL QA practice dataset
========================
Folders:
- sqlserver_source/: four source-side CSV tables (represent SQL Server extracts)
- snowflake_target/: four target-side CSV tables (represent Snowflake extracts)
- metadata/: source_metadata.csv and target_metadata.csv for metadata validation
- config.json: table keys, load date, file paths and mandatory columns

Tables: CLAIMS, POLICY, CUSTOMER, ADDRESS.
Load date for the practice run: 2026-12-23.

Intentional test conditions:
- CLAIMS target has a duplicate key and a target-only record; source has a source-only record.
- CUSTOMER has a NULL CustomerName in both source and target.
- ADDRESS source contains padded/lowercase text while target has uppercase/trimmed text.
- LoadDate values from 2026-12-22 are older records and should be excluded by the configured date.
- Source and target metadata show SQL Server-to-Snowflake datatype differences for mapping validation.

Note: This is synthetic practice data, not a real database export. CSV metadata types are simplified for exercises.
