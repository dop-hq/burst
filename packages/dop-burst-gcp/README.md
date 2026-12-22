# dop-burst-gcp

Google Cloud Run Jobs `BurstBackend` plugin (`gcp`) for `dop-burst`.

Uses Cloud Run Jobs (Gen2 MicroVMs, 3–8 s cold start), Cloud Storage (`gs://<project>-dop-burst` with 3-day run lifecycle), Artifact Registry (`dop-burst` with cleanup policy), and a least-privilege service account.
