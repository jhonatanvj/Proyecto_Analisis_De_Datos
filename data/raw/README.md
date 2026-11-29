# Raw downloads of Workshop 1

Files exactly as received from each source, named `<source_id>_YYYYMMDD_HHMMSS.<ext>` (UTC), each with a
`.meta.json` sidecar (URL, HTTP headers, SHA-256). They are written by `python scripts/fetch_samples.py`
(source validation and profiling, Workshop 1) and are git-ignored.

Since Workshop 2 the pipeline's landing zone is `datalake_bronze/`: one `<source_id>_YYYYMMDD_HHMMSS.json`
file per source and run that keeps the response payload as received, the URL and query parameters, the HTTP
status, the retrieval time and the SHA-256 of the original bytes (see `src/volcano_pipeline/bronze/envelope.py`).
Silver and the database can be rebuilt from those files.
