"""Google Cloud identifiers shared by the Google tests.

Every value is an obvious placeholder: no real project, project number, service account or
workload identity pool. The in-memory stand-ins for the Google client libraries join this
module when the adapters that need them are extracted.
"""

from __future__ import annotations

PROJECT = "example-project-1"
NUMBER = "123456789012"
SERVICE_ACCOUNT = f"example-ci@{PROJECT}.iam.gserviceaccount.com"
PROVIDER = (
    f"projects/{NUMBER}/locations/global/workloadIdentityPools/example-pool"
    "/providers/example-provider"
)

ENVIRON = {
    "GOOGLE_CLOUD_PROJECT": PROJECT,
    "GOOGLE_CLOUD_PROJECT_NUMBER": NUMBER,
    "GCP_AUTH_MODE": "adc",
    "GCP_WORKLOAD_IDENTITY_PROVIDER": PROVIDER,
    "GCP_SERVICE_ACCOUNT": SERVICE_ACCOUNT,
    "BIGQUERY_DATASET": "example_dataset",
    "BIGQUERY_LOCATION": "US",
    "BIGQUERY_MODE": "sandbox",
    "BIGQUERY_MAX_BYTES_BILLED": "10485760",
    "FIRESTORE_DATABASE": "(default)",
    "FIRESTORE_LOCATION": "nam5",
    "GCP_ALLOW_BILLING": "false",
}
