"""Load finished batches from the landing zone into BigQuery raw tables.

Every finished batch (see landing_contract) is loaded once, in batch id order. Each table file is
appended to the raw table of the same name, with three columns added:
    _batch_id    the batch the row arrived in
    _batch_date  the day the batch was delivered: the UTC date of its window_end
    _loaded_at   when this loader appended the batch

When every table of a batch is appended, one row is appended to _loaded_batches. That table is
the loader's only state: a batch listed there is not loaded again.

Delivery is at least once. If a run stops partway through a batch, the tables already appended
stay, and the next run appends the whole batch again. The two copies are identical except for
_loaded_at, so dbt staging keeps one row per (key, _batch_id). dbt runs only after the loader
has finished without an error.

Only one run loads into a landing zone at a time: a run holds the lock file .loader.lock in
the landing zone while it reads _loaded_batches and loads, and a second run stops at once.

    uv run python -m ecom_pipeline.loader              # load every batch not loaded yet
    uv run python -m ecom_pipeline.loader --dry-run    # list them, load nothing
"""
import argparse
import io
import logging
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from contextlib import contextmanager

import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core.exceptions import NotFound
from google.cloud import bigquery
import google.auth
from google.auth import impersonated_credentials

from ecom_pipeline.config import Settings
from ecom_pipeline.landing_contract import Manifest, read_manifest

LOADED_BATCHES_TABLE = "_loaded_batches"
CHUNK_ROWS = 100_000                           # rows held in memory at a time while copying a file
LOCK_NAME = ".loader.lock"
CLOUD_PLATFORM_SCOPE = ["https://www.googleapis.com/auth/cloud-platform"]

INGESTION_FIELDS = [
    pa.field("_batch_id", pa.int64()),
    pa.field("_batch_date", pa.date32()),
    pa.field("_loaded_at", pa.timestamp("us", tz="UTC")),
]

log = logging.getLogger(__name__)


def find_finished_batches(landing_dir: Path) -> list[tuple[Path, Manifest]]:
    """Return (folder, manifest) for every finished batch in landing_dir, ordered by batch id."""
    batches = []
    for folder in landing_dir.iterdir():
        manifest = read_manifest(folder)       # None for .tmp folders and anything else
        if manifest is not None:
            batches.append((folder, manifest))
    return sorted(batches, key=lambda batch: batch[1].batch_id)


def get_loaded_batch_ids(client: bigquery.Client, dataset_id: str) -> set[int]:
    """Return the batch ids in _loaded_batches; empty before the first batch is loaded."""
    sql = f"SELECT DISTINCT batch_id FROM `{dataset_id}.{LOADED_BATCHES_TABLE}`"
    try:
        rows = client.query(sql).result()
    except NotFound:                           # the table is created by the first load
        return set()
    return {row.batch_id for row in rows}


def add_ingestion_columns(
    table: pa.Table, *, batch_id: int, batch_date, loaded_at: datetime
) -> pa.Table:
    """Return the table with _batch_id, _batch_date and _loaded_at appended."""
    values = (batch_id, batch_date, loaded_at)
    for field, value in zip(INGESTION_FIELDS, values):
        table = table.append_column(field, pa.repeat(pa.scalar(value, field.type), table.num_rows))
    return table


def write_with_ingestion_columns(
    source: Path,
    destination,
    *,
    batch_id: int,
    batch_date,
    loaded_at: datetime,
    chunk_rows: int = CHUNK_ROWS,
) -> int:
    """Copy a Parquet file into destination with the ingestion columns added, one chunk at a time.

    Only chunk_rows rows are decompressed in memory at once, whatever the size of the file.

    Args:
        source: the landed Parquet file.
        destination: an open binary file to write the new Parquet file into.

    Returns:
        The number of rows written.
    """
    # pre_buffer=False: read one chunk's pages at a time instead of a whole row group's columns
    parquet_file = pq.ParquetFile(source, pre_buffer=False)
    schema = parquet_file.schema_arrow
    for field in INGESTION_FIELDS:
        schema = schema.append(field)
    rows_written = 0
    with pq.ParquetWriter(destination, schema) as writer:
        for chunk in parquet_file.iter_batches(batch_size=chunk_rows):
            writer.write_table(add_ingestion_columns(
                pa.Table.from_batches([chunk]),
                batch_id=batch_id, batch_date=batch_date, loaded_at=loaded_at,
            ))
            rows_written += chunk.num_rows
    return rows_written


def append_parquet_file(
    client: bigquery.Client, table_id: str, file, *, expected_rows: int
) -> None:
    """Append a Parquet file to a BigQuery table with one load job, creating the table if needed.

    A load job is atomic: either all its rows are committed or none are. The client uploads the
    file in pieces of up to 100 MB, so the file is never read into memory whole.

    Args:
        file: an open binary file positioned at its start.
        expected_rows: the rows the file holds; the job must report the same number.

    Raises:
        google.api_core.exceptions.GoogleAPIError: the job failed; nothing was written.
        RuntimeError: the job wrote another number of rows than expected.
    """
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    job = client.load_table_from_file(file, table_id, job_config=job_config)
    job.result()                               # waits for the job; raises if it failed
    if job.output_rows != expected_rows:
        raise RuntimeError(
            f"{table_id}: the load job wrote {job.output_rows} rows, expected {expected_rows}"
        )


def append_small_table(client: bigquery.Client, table_id: str, table: pa.Table) -> None:
    """Append an Arrow table that fits in memory, such as the one-row batch marker."""
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    buffer.seek(0)
    append_parquet_file(client, table_id, buffer, expected_rows=table.num_rows)


def load_batch(client: bigquery.Client, dataset_id: str, folder: Path, manifest: Manifest) -> int:
    """Append every non-empty table of one batch, then record the batch in _loaded_batches.

    Returns:
        The number of tables appended.

    Raises:
        ValueError: a file is not Parquet, the only format this loader reads.
        RuntimeError: a file holds another number of rows than its manifest says.
    """
    loaded_at = datetime.now(timezone.utc)
    batch_date = manifest.window_end.astimezone(timezone.utc).date()
    appended = 0
    for table_name, summary in manifest.tables.items():
        if summary.row_count == 0:             # e.g. the static tables after batch 0 have no data
            continue
        if summary.file_format != "parquet":
            raise ValueError(f"{folder / summary.file_name}: only parquet files can be loaded")
        source = folder / summary.file_name
        # the copy with ingestion columns goes to a temporary file on disk, not to memory;
        # the file is deleted when the with block ends
        with tempfile.TemporaryFile() as staged:
            rows = write_with_ingestion_columns(
                source, staged, batch_id=manifest.batch_id, batch_date=batch_date, loaded_at=loaded_at
            )
            if rows != summary.row_count:
                raise RuntimeError(f"{source} has {rows} rows, its manifest says {summary.row_count}")
            staged.seek(0)
            append_parquet_file(client, f"{dataset_id}.{table_name}", staged, expected_rows=rows)
        appended += 1

    # written last: a batch is listed here only once all its tables are in
    marker = pa.table({
        "batch_id": pa.array([manifest.batch_id], pa.int64()),
        "loaded_at": pa.array([loaded_at], pa.timestamp("us", tz="UTC")),
    })
    append_small_table(client, f"{dataset_id}.{LOADED_BATCHES_TABLE}", marker)
    return appended

class LoaderLockedError(RuntimeError):
    """Another loader run holds the lock on this landing zone."""

@contextmanager
def landing_lock(landing_dir: Path):
    """Hold the landing zone's lock for the duration of the with block.

    The lock is a file created atomically: creation fails if it already exists, so two runs
    can never both hold it. It is removed when the block ends, also after an error. A process
    that is killed cannot remove it; the error message says what to do then.
    """
    lock_file = landing_dir / LOCK_NAME
    try:
        lock_file.touch(exist_ok=False)
    except FileExistsError:
        raise LoaderLockedError(
            f"{lock_file} exists: another loader may be running. "
            "If none is (for example after a crash), delete the file and run again."
        ) from None
    try:
        yield
    finally:
        lock_file.unlink(missing_ok=True)

def find_pending_batches(
    client: bigquery.Client, dataset_id: str, landing_dir: Path
) -> list[tuple[Path, Manifest]]:
    """Return the finished batches that are not in _loaded_batches yet, in batch id order."""
    loaded = get_loaded_batch_ids(client, dataset_id)
    pending = [
        (folder, manifest)
        for folder, manifest in find_finished_batches(landing_dir)
        if manifest.batch_id not in loaded
    ]
    log.info("%d batches already loaded, %d to load: %s",
             len(loaded), len(pending), [m.batch_id for _, m in pending])
    return pending


def run(
    client: bigquery.Client, dataset_id: str, landing_dir: Path, *, dry_run: bool = False
) -> list[int]:
    """Load every finished batch that is not in _loaded_batches yet, in batch id order.

    Only one run may load into a landing zone at a time. The lock is taken before
    _loaded_batches is read, so a run never acts on a list of pending batches that another
    run has since loaded. A dry run writes nothing and takes no lock.

    Returns:
        The ids of the batches loaded (or, with dry_run, the ones that would be).

    Raises:
        google.api_core.exceptions.NotFound: the dataset does not exist.
        LoaderLockedError: another run holds the lock.
    """
    client.get_dataset(dataset_id)             # fail before any work if the dataset is missing
    if dry_run:
        return [manifest.batch_id for _, manifest in find_pending_batches(client, dataset_id, landing_dir)]

    with landing_lock(landing_dir):
        pending = find_pending_batches(client, dataset_id, landing_dir)
        for folder, manifest in pending:
            appended = load_batch(client, dataset_id, folder, manifest)
            log.info("batch %d loaded: %d tables appended", manifest.batch_id, appended)
    return [manifest.batch_id for _, manifest in pending]

def impersonate(service_account: str):
    """Credentials that act as service_account, made from your Application Default Credentials.

    Your own login needs Service Account Token Creator on the service account. Nothing is
    checked here: a missing permission fails at the first BigQuery call.
    """
    source, _ = google.auth.default(scopes=CLOUD_PLATFORM_SCOPE)
    return impersonated_credentials.Credentials(
        source_credentials=source,
        target_principal=service_account,
        target_scopes=CLOUD_PLATFORM_SCOPE,
    )

def main() -> None:
    """Command-line entry point: read Settings, then load."""
    parser = argparse.ArgumentParser(description="Load landed batches into BigQuery raw tables.")
    parser.add_argument("--landing-dir", type=Path, default=None,
                        help="default: LANDING_DIR from Settings")
    parser.add_argument("--dry-run", action="store_true", help="list the batches to load and stop")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings()
    project = settings.require_gcp_project()
    landing_dir = args.landing_dir if args.landing_dir is not None else settings.landing_dir
    
    service_account = settings.require_loader_service_account()
    log.info("loading into %s.%s as %s", project, settings.raw_dataset, service_account)
    client = bigquery.Client(
        project=project,
        location=settings.gcp_location,
        credentials=impersonate(service_account),
    )

    try:
        run(client, f"{project}.{settings.raw_dataset}", landing_dir, dry_run=args.dry_run)
    except LoaderLockedError as error:
        raise SystemExit(str(error)) from None


if __name__ == "__main__":
    main()