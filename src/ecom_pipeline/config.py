"""Settings for every command in the project, read in one place.

Each value comes from the first source that has it:
    1. a keyword argument, e.g. Settings(landing_dir=...) in a test
    2. an environment variable with the field's name, in any case (LANDING_DIR or landing_dir)
    3. the .env file in the repo root
    4. the default below

Settings are built once, in a command's main(), and passed to the code that needs them.
Nothing here runs on import. Relative paths are taken from the repo root, so a command gives
the same result whichever folder it is started from.

Credentials are not settings: Google's libraries find them through Application Default
Credentials (your gcloud login locally, workload identity in CI). Which service account a
command acts as is a setting: the loader impersonates loader_service_account and refuses to
run without it.

    uv run python -m ecom_pipeline.config      # print the values the commands would use
"""
from pathlib import Path
from typing import Literal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

# <repo>/src/ecom_pipeline/config.py -> parents[2] is the repo root
REPO_ROOT = Path(__file__).resolve().parents[2]


class Settings(BaseSettings):
    """Paths and Google Cloud names used by the snapshot, the runner and the loader."""

    model_config = SettingsConfigDict(
        env_file=REPO_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",  # other variables (e.g. ones only the notebook reads) are allowed
    )

    # Which environment this is. Used in logs and labels only; code never branches on it.
    app_env: Literal["dev", "ci", "prod"] = "dev"

    # Google Cloud. gcp_project is optional so that commands without BigQuery (the runner)
    # work without it; code that needs it calls require_gcp_project().
    gcp_project: str | None = None
    gcp_location: str = "US"
    source_dataset: str = "bigquery-public-data.thelook_ecommerce"
    raw_dataset: str = "ecommerce_raw"

    # The service account the loader acts as, impersonated from your own credentials. The
    # loader refuses to run without it, so it never loads as a personal account by mistake.
    loader_service_account: str | None = None

    # Local files
    duckdb_path: Path = Path("data/snapshot.duckdb")
    landing_dir: Path = Path("data/landing")

    @field_validator("duckdb_path", "landing_dir", mode="after")
    @classmethod
    def _from_repo_root(cls, path: Path) -> Path:
        """Resolve a relative path against the repo root instead of the current folder."""
        return path if path.is_absolute() else REPO_ROOT / path

    def require_gcp_project(self) -> str:
        """Return gcp_project, or raise a clear error for commands that need BigQuery."""
        if not self.gcp_project:
            raise ValueError("GCP_PROJECT is not set. Add it to .env or the environment.")
        return self.gcp_project

    def require_loader_service_account(self) -> str:
        """Return loader_service_account, or raise a clear error: the loader never runs without one."""
        if not self.loader_service_account:
            raise ValueError(
                "LOADER_SERVICE_ACCOUNT is not set. Add it to .env or the environment; "
                "the loader never runs as your own account."
            )
        return self.loader_service_account


if __name__ == "__main__":
    for name, value in Settings().model_dump().items():
        print(f"{name:16} {value}")
