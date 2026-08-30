from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="SECUREFLOW_", extra="ignore")

    iceberg_catalog_uri: str = "http://iceberg-rest:8181"
    iceberg_warehouse: str = "s3://secureflow/warehouse"
    s3_endpoint: str = "http://minio:9000"
    s3_bucket: str = "secureflow"

    airflow_base_url: str = "http://airflow-apiserver:8080"
    airflow_user: str = "admin"
    airflow_password: str = "admin_change_me"

    jwt_secret: str = "change_me_to_a_random_64_char_hex_string"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 60


class AwsSettings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    aws_access_key_id: str = "minioadmin"
    aws_secret_access_key: str = "minioadmin_change_me"


settings = Settings()
aws_settings = AwsSettings()
