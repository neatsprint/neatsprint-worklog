from neatsprint_lib.settings import ServiceSettings


class Settings(ServiceSettings):
    service_name: str = "worklog"
    api_prefix: str = "work"
    bootstrap_token: str | None = None
    service_token: str | None = None
    task_internal_url: str = "http://neatsprint-task:8000"
    core_internal_url: str = "http://neatsprint-core:8000"
    iam_internal_url: str = "http://neatsprint-iam:8000"
    team_internal_url: str = "http://neatsprint-team:8000"
    monitoring_internal_url: str = "http://neatsprint-monitoring:8000"
    outbox_enabled: bool = True
    outbox_stream: str = "neatsprint.events"
    s3_endpoint: str | None = None
    s3_public_endpoint: str | None = None
    s3_bucket: str = "neatsprint"
    s3_access_key: str | None = None
    s3_secret_key: str | None = None
    s3_region: str = "us-east-1"

    # AI retrieval index (P3-T08). Best effort: failures never fail the write.
    ai_index_enabled: bool = True
    ai_internal_url: str = "http://neatsprint-ai:8000"
    ai_index_timeout_seconds: float = 3.0


settings = Settings()
