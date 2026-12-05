"""The S3 settings every action needs, as YAML paths, for tests that build a configuration."""

S3_SETTINGS = {
    "artifacts.uri": "s3://bucket/runs",
    "artifacts.endpoint_url": "https://s3.example",
    "artifacts.credentials_file": "/tmp/credentials",
    "artifacts.profile": "test",
}
