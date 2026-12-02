"""Typed settings read from ``GBMI_*`` environment variables (blueprint 9.5).

Application code never branches on the environment name. The lake backend, its
location and the catalog are plain configuration (blueprint 5.1, principle 7), so the
same code runs against the local filesystem and against S3 with Glue.
"""

from __future__ import annotations

from enum import StrEnum
from functools import lru_cache
from typing import Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from gbmi import __version__


class Environment(StrEnum):
    """Deployment environment (blueprint 9.5)."""

    LOCAL = "local"
    CI = "ci"
    PROD = "prod"


class LakeBackend(StrEnum):
    """Where the lake lives and which catalog tracks its tables."""

    LOCAL = "local"  # filesystem with a SQLite catalog
    AWS = "aws"  # S3 with the Glue Data Catalog


class SecSource(StrEnum):
    """Where the SEC client reads from (week 3 plan 3.3)."""

    FIXTURE = "fixture"  # the recorded files: make demo and CI, no network
    LIVE = "live"  # the servers of the SEC, with the declared user agent
    OFF = "off"  # no client can start: the stack sends no request to the SEC


class LakeAccess(StrEnum):
    """How ClickHouse receives the right to read the lake on S3 (week 3 plan 3.3, D42)."""

    ROLE = "role"  # the pin statement names a role, and ClickHouse assumes the role
    KEYS = "keys"  # the pin task assumes the role and passes short-lived keys


_LAKE_SCHEME = {LakeBackend.LOCAL: "file://", LakeBackend.AWS: "s3://"}
_CATALOG_SCHEME = {LakeBackend.LOCAL: "sqlite:///", LakeBackend.AWS: "glue://"}


class Settings(BaseSettings):
    """All runtime configuration of the ``gbmi`` package."""

    # A validation error never shows the value which failed: a setting can be a secret.
    model_config = SettingsConfigDict(
        env_prefix="GBMI_", extra="ignore", frozen=True, hide_input_in_errors=True
    )

    env: Environment = Environment.LOCAL
    lake_backend: LakeBackend = LakeBackend.LOCAL
    #: Root of the lake: ``raw/``, ``quarantine/`` and ``warehouse/`` live below it (blueprint 7.1).
    lake_uri: str = "file:///lake"
    #: ``sqlite:///<path>`` for the local backend, ``glue://<region>`` for AWS.
    catalog_uri: str = "sqlite:////lake/catalog/catalog.db"
    pg_dsn: SecretStr | None = None
    #: The SQL files which ``gbmi db migrate`` applies to the schema ``ops`` (week 2 plan 3.3).
    #: The default fits a checkout; the images set an absolute path.
    migrations_dir: str = "db/postgres/migrations"
    ch_url: SecretStr | None = None
    #: On the AWS backend ClickHouse reads the lake through a role which can only read the
    #: prefix ``warehouse/``. The role is needed for both forms of access; the local backend
    #: needs neither setting.
    ch_lake_access: LakeAccess = LakeAccess.ROLE
    ch_lake_role_arn: str | None = None
    #: Recorded GDELT files for the source ``fixture`` (make demo and CI).
    fixtures_dir: str = "/fixtures/gdelt/v2"
    #: One ingest run downloads at most this many files (blueprint 8.1: bounded batches).
    ingest_batch_limit: int = Field(default=200, ge=1)
    #: Parallel downloads of one ingest run (blueprint 8.3: 4 to 8).
    ingest_concurrency: int = Field(default=4, ge=1, le=8)
    #: One silver run builds at most this many units (blueprint 8.1: bounded batches).
    silver_max_units: int = Field(default=48, ge=1)
    #: The declared identity of every request to the SEC: a name and a contact address
    #: (blueprint 4.3). A secret: no command, log line or table shows the value.
    sec_user_agent: SecretStr | None = None
    #: ``off`` unless a stack says otherwise: a process without settings never calls the SEC.
    sec_source: SecSource = SecSource.OFF
    #: Requests to the SEC in any second. The SEC allows 10; the platform never sends more
    #: than 8, and the setting refuses a higher value (blueprint 4.3).
    sec_max_rps: int = Field(default=8, ge=1, le=8)
    #: Recorded SEC files for the source ``fixture`` (make demo and CI).
    sec_fixtures_dir: str = "/fixtures/sec"
    watchlist_size: int = Field(default=50, ge=1, le=10_000)
    #: One run of the SEC facts pipeline loads the companies in groups of this size. The
    #: documents of one group are in memory at a time, and each group is one commit (week 4
    #: plan 3.3, difference D69).
    sec_facts_group: int = Field(default=10, ge=1)
    #: The seed of the watchlist. dbt reads the same file. The default fits a checkout; the
    #: stacks and the image set an absolute path.
    watchlist_file: str = "dbt/seeds/watchlist.csv"
    #: The folder of the seed files of entity resolution (the curated aliases, the negative
    #: list, the ambiguity list and the overrides). dbt reads the same files. The default fits
    #: a checkout; the stacks and the image set an absolute path.
    er_seeds_dir: str = "dbt/seeds"
    #: A fuzzy candidate with this score or more sends a string to the review queue
    #: (blueprint 8.8). The threshold is an input of the match version.
    er_review_threshold: float = Field(default=92.0, ge=0, le=100)
    #: One incremental run of entity resolution reads at most this many units of
    #: gdelt_gkg_org (blueprint 8.1: bounded batches).
    er_max_units: int = Field(default=48, ge=1)
    #: One incremental run stops taking units when the new strings reach this number, so
    #: the rows of one commit stay inside the memory of a task (blueprint 8.1 and 9.1).
    er_max_strings: int = Field(default=250_000, ge=1)
    #: One run of the mart build takes at most this many stale days of a news fact, the oldest
    #: first (blueprint 8.1: bounded batches; week 4 plan 3.3).
    marts_max_partitions: int = Field(default=10, ge=1)
    #: Where a command writes a result file which is no table of the lake: the queue files of
    #: a review round, the summary of a drill (week 4 plan 3.3). Unset, the folder is
    #: ``artifacts`` below the lake root; the AWS host sets the prefix ``artifacts`` of the ops
    #: bucket.
    artifacts_uri: str | None = None
    alert_webhook: SecretStr | None = None
    #: Written to the ``_pipeline_version`` provenance column (blueprint 7.12). The image sets
    #: it to the Git commit; outside an image it falls back to the package version.
    pipeline_version: str = __version__

    @field_validator("sec_user_agent", "ch_lake_role_arn", "artifacts_uri", mode="before")
    @classmethod
    def _empty_text_is_none(cls, value: object) -> object:
        # Compose passes an unset variable as an empty text.
        return None if isinstance(value, str) and not value.strip() else value

    @model_validator(mode="after")
    def _backend_matches_uris(self) -> Self:
        lake_scheme = _LAKE_SCHEME[self.lake_backend]
        if not self.lake_uri.startswith(lake_scheme):
            msg = (
                f"GBMI_LAKE_URI must start with {lake_scheme!r} when "
                f"GBMI_LAKE_BACKEND={self.lake_backend.value}; got {self.lake_uri!r}"
            )
            raise ValueError(msg)
        catalog_scheme = _CATALOG_SCHEME[self.lake_backend]
        if not self.catalog_uri.startswith(catalog_scheme):
            msg = (
                f"GBMI_CATALOG_URI must start with {catalog_scheme!r} when "
                f"GBMI_LAKE_BACKEND={self.lake_backend.value}; got {self.catalog_uri!r}"
            )
            raise ValueError(msg)
        return self

    @property
    def lake_root(self) -> str:
        """The lake URI without a trailing slash."""
        return self.lake_uri.rstrip("/")

    @property
    def bronze_uri(self) -> str:
        """Immutable raw files, exactly as served (blueprint 7.1)."""
        return f"{self.lake_root}/raw"

    @property
    def quarantine_uri(self) -> str:
        """Files and rows rejected by gates G1 and G2."""
        return f"{self.lake_root}/quarantine"

    @property
    def warehouse_uri(self) -> str:
        """Root of the Iceberg tables."""
        return f"{self.lake_root}/warehouse"

    @property
    def artifacts_root(self) -> str:
        """The folder of the result files, without a trailing slash."""
        return (self.artifacts_uri or f"{self.lake_root}/artifacts").rstrip("/")

    @property
    def silver_namespace(self) -> str:
        """``silver`` on the local catalog, ``gbmi_<env>_silver`` on Glue (blueprint 7.1)."""
        if self.lake_backend is LakeBackend.AWS:
            return f"gbmi_{self.env.value}_silver"
        return "silver"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings, read once from the environment."""
    return Settings()
