"""Prepare immutable lake inputs before opening the warehouse data transaction."""
from collections.abc import Iterator, Mapping
from contextlib import closing, contextmanager
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from types import MappingProxyType

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from pe_platform import manifest, storage
from pe_platform.warehouse.planner import LoadAction, LoadPlan, Revision, TableAction


class InputError(ValueError):
    """A planned input cannot safely supply bronze rows."""


@dataclass(frozen=True)
class PreparedInputs:
    plan: LoadPlan
    files: Mapping[str, Path]
    parquet_bytes: int
    download_seconds: float
    validation_seconds: float

    def for_plan(self, plan: LoadPlan) -> "PreparedInputs | None":
        """Bind only previously validated files to a fresh plan, or request preparation."""
        old = self.plan
        if (plan.source, plan.period) != (old.source, old.period):
            return None
        available = {item.table_name: item for item in _required(old)}
        files = {}
        for item in _required(plan):
            previous = available.get(item.table_name)
            if (plan.incoming_revision != old.incoming_revision or previous is None
                    or _identity(item) != _identity(previous)):
                return None
            files[item.table_name] = self.files[item.table_name]
        return replace(self, plan=plan, files=MappingProxyType(files))

    def check_inventory(self) -> None:
        """Check the entire local file set before any destructive operation."""
        required = {item.table_name for item in _required(self.plan)}
        if self.files.keys() != required:
            raise InputError("Prepared file inventory differs from the load plan")
        for name, path in self.files.items():
            if not path.is_file():
                raise InputError(f"{name}: missing prepared file")


def _identity(item: TableAction) -> tuple:
    return (item.parquet_key, item.column_names, item.expected_rows,
            item.checksum_version, item.content_sha256)


def _required(plan: LoadPlan) -> Iterator[TableAction]:
    if plan.schema.issues:
        raise InputError("Blocked schema plan")
    revision = plan.incoming_revision
    for item in plan.actions:
        if item.action == LoadAction.REMOVE:
            continue
        if item.checksum_version != manifest.CHECKSUM_VERSION:
            raise InputError(f"{item.table_name}: unsupported checksum version")
        if item.action == LoadAction.REUSE:
            continue
        part = manifest.revision_path(
            plan.source, plan.period, item.table_name, revision.file_name, revision.version
        )
        # Header-only files have no values to prove which revision supplied them.
        if item.parquet_key != f"bronze/{part}/data.parquet":
            raise InputError(f"{item.table_name}: wrong revision key")
        yield item


def _validate(path: Path, item: TableAction, revision: Revision) -> None:
    lineage = {"_source_file": revision.file_name, "_source_version": revision.version}
    name = item.table_name
    try:
        with pq.ParquetFile(path) as parquet:
            schema = parquet.schema_arrow
            if (
                schema.names != [*item.column_names, *lineage]
                or manifest.LINEAGE.intersection(item.column_names)
                or any(not pa.types.is_string(t) for t in schema.types)
            ):
                raise InputError(f"{name}: expected ordered text columns and lineage")
            # Parallel column decoding tripled peak RSS on the largest ADV month.
            table = parquet.read(use_threads=False)
            table.validate(full=True)
    except (pa.ArrowException, OSError) as exc:
        raise InputError(f"{name}: unreadable Parquet") from exc
    if table.num_rows != item.expected_rows:
        raise InputError(f"{name}: expected {item.expected_rows} rows, got {table.num_rows}")
    for column, expected in lineage.items():
        values = table[column]
        if values.null_count or pc.any(pc.not_equal(values, expected)).as_py():
            raise InputError(f"{name}: wrong {column}")
    for column in table.column_names:
        if pc.any(pc.match_substring(table[column], "\0")).as_py():
            raise InputError(f"{name}: NUL in {column}")
    if manifest.content_sha256(table) != item.content_sha256:
        raise InputError(f"{name}: content checksum mismatch")


@contextmanager
def prepare_inputs(plan: LoadPlan) -> Iterator[PreparedInputs]:
    """Yield only a complete validated set. Local paths expire on context exit."""
    required = tuple(_required(plan))
    if not required:
        yield PreparedInputs(plan, MappingProxyType({}), 0, 0.0, 0.0)
        return

    files = {}
    size = 0
    download = validation = 0.0
    with TemporaryDirectory(prefix="bronze-") as directory:
        with closing(storage.s3_client()) as client:
            for index, item in enumerate(required):
                path = Path(directory) / f"{index}.parquet"
                start = monotonic()
                try:
                    client.download_file(storage.bucket(), item.parquet_key, str(path))
                except Exception as exc:
                    exc.add_note(f"Downloading {item.parquet_key}")
                    raise
                download += monotonic() - start
                size += path.stat().st_size
                start = monotonic()
                _validate(path, item, plan.incoming_revision)
                validation += monotonic() - start
                files[item.table_name] = path
        yield PreparedInputs(plan, MappingProxyType(files), size, download, validation)
