#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
Implementation of spark-pipelines CLI.

Example usage:
    $ bin/spark-pipelines run --remote sc://localhost:15002 --spec /path/to/pipeline.yaml
"""

import argparse
import glob
import importlib.util
import os
import shlex
import sys
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Generator, List, Mapping, Optional, Sequence

import yaml

from pyspark.errors import PySparkException, PySparkTypeError
from pyspark.pipelines.add_pipeline_analysis_context import add_pipeline_analysis_context
from pyspark.pipelines.block_session_mutations import block_session_mutations
from pyspark.pipelines.graph_element_registry import (
    GraphElementRegistry,
    graph_element_registration_context,
)
from pyspark.pipelines.init_cli import init
from pyspark.pipelines.logging_utils import log_with_curr_timestamp
from pyspark.pipelines.spark_connect_graph_element_registry import (
    SparkConnectGraphElementRegistry,
)
from pyspark.pipelines.spark_connect_pipeline import (
    create_dataflow_graph,
    handle_pipeline_events,
    start_run,
)
from pyspark.sql import SparkSession

PIPELINE_SPEC_FILE_NAMES = ["spark-pipeline.yaml", "spark-pipeline.yml"]


@dataclass(frozen=True)
class LibrariesGlob:
    """A glob pattern for finding pipeline source codes."""

    include: str


def validate_patch_glob_pattern(glob_pattern: str) -> str:
    """Validates that a glob pattern is allowed.

    Only allows:
    - File paths (paths without wildcards except for the filename)
    - Folder paths ending with /** (recursive directory patterns)

    Disallows complex glob patterns like transformations/**/*.py
    """
    # Check if it's a simple file path (no wildcards at all)
    if not glob.has_magic(glob_pattern):
        return glob_pattern

    # Check if it's a folder path ending with /**
    if glob_pattern.endswith("/**"):
        prefix = glob_pattern[:-3]
        if not glob.has_magic(prefix):
            # append "/*" to match everything under the directory recursively
            return glob_pattern + "/*"

    raise PySparkException(
        errorClass="PIPELINE_SPEC_INVALID_GLOB_PATTERN",
        messageParameters={"glob_pattern": glob_pattern},
    )


@dataclass(frozen=True)
class PipelineSpec:
    """Spec for a pipeline.

    :param name: The name of the pipeline.
    :param storage: The root directory for storing metadata, such as streaming checkpoints.
    :param catalog: The default catalog to use for the pipeline.
    :param database: The default database to use for the pipeline.
    :param configuration: A dictionary of Spark configuration properties to set for the pipeline.
    :param libraries: A list of glob patterns for finding pipeline source codes.
    """

    name: str
    storage: str
    catalog: Optional[str]
    database: Optional[str]
    configuration: Mapping[str, str]
    libraries: Sequence[LibrariesGlob]

    def __post_init__(self) -> None:
        """Validate libraries automatically after instantiation."""
        validated = [
            LibrariesGlob(validate_patch_glob_pattern(lib.include)) for lib in self.libraries
        ]

        # If normalization changed anything, patch into frozen dataclass
        if tuple(validated) != tuple(self.libraries):
            object.__setattr__(self, "libraries", tuple(validated))


def find_pipeline_spec(current_dir: Path) -> Path:
    """Looks in the current directory and its ancestors for a pipeline spec file."""
    while True:
        try:
            candidates = [
                current_dir / spec_file_name for spec_file_name in PIPELINE_SPEC_FILE_NAMES
            ]
            found_files = [candidate for candidate in candidates if candidate.is_file()]
            if len(found_files) == 1:
                return found_files[0]
            elif len(found_files) > 1:
                raise PySparkException(
                    errorClass="MULTIPLE_PIPELINE_SPEC_FILES_FOUND",
                    messageParameters={"dir_path": str(current_dir)},
                )
        except PermissionError:
            raise PySparkException(
                errorClass="PIPELINE_SPEC_FILE_NOT_FOUND",
                messageParameters={"dir_path": str(current_dir)},
            )

        if current_dir.parent == current_dir or not current_dir.parent.exists():
            raise PySparkException(
                errorClass="PIPELINE_SPEC_FILE_NOT_FOUND",
                messageParameters={"dir_path": str(current_dir)},
            )

        current_dir = current_dir.parent


def load_pipeline_spec(spec_path: Path) -> PipelineSpec:
    """Load the pipeline spec from a YAML file at the given path."""
    with spec_path.open("r", encoding="utf-8") as f:
        return unpack_pipeline_spec(yaml.safe_load(f))


def unpack_pipeline_spec(spec_data: Mapping[str, Any]) -> PipelineSpec:
    ALLOWED_FIELDS = {
        "name",
        "storage",
        "catalog",
        "database",
        "schema",
        "configuration",
        "libraries",
    }
    REQUIRED_FIELDS = ["name", "storage"]
    for key in spec_data:
        if key not in ALLOWED_FIELDS:
            raise PySparkException(
                errorClass="PIPELINE_SPEC_UNEXPECTED_FIELD", messageParameters={"field_name": key}
            )

    for key in REQUIRED_FIELDS:
        if key not in spec_data:
            raise PySparkException(
                errorClass="PIPELINE_SPEC_MISSING_REQUIRED_FIELD",
                messageParameters={"field_name": key},
            )

    return PipelineSpec(
        name=spec_data["name"],
        storage=spec_data["storage"],
        catalog=spec_data.get("catalog"),
        database=spec_data.get("database", spec_data.get("schema")),
        configuration=validate_str_dict(spec_data.get("configuration", {}), "configuration"),
        libraries=[
            LibrariesGlob(include=entry["glob"]["include"])
            for entry in spec_data.get("libraries", [])
        ],
    )


def validate_str_dict(d: Mapping[str, str], field_name: str) -> Mapping[str, str]:
    """Raises an error if the dictionary is not a mapping of strings to strings."""
    if not isinstance(d, dict):
        raise PySparkTypeError(
            errorClass="PIPELINE_SPEC_FIELD_NOT_DICT",
            messageParameters={"field_name": field_name, "field_type": type(d).__name__},
        )

    for key, value in d.items():
        if not isinstance(key, str):
            raise PySparkTypeError(
                errorClass="PIPELINE_SPEC_DICT_KEY_NOT_STRING",
                messageParameters={"field_name": field_name, "key_type": type(key).__name__},
            )
        if not isinstance(value, str):
            raise PySparkTypeError(
                errorClass="PIPELINE_SPEC_DICT_VALUE_NOT_STRING",
                messageParameters={
                    "field_name": field_name,
                    "key_name": key,
                    "value_type": type(value).__name__,
                },
            )

    return d


def register_definitions(
    spec_path: Path,
    registry: GraphElementRegistry,
    spec: PipelineSpec,
    spark: SparkSession,
    dataflow_graph_id: str,
) -> None:
    """Register the graph element definitions in the pipeline spec with the given registry.
    - Import Python files matching the glob patterns in the spec.
    - Register SQL files matching the glob patterns in the spec.
    """
    path = spec_path.parent.resolve()

    with change_dir(path):
        with graph_element_registration_context(registry):
            log_with_curr_timestamp(f"Loading definitions. Root directory: '{path}'.")
            for libraries_glob in spec.libraries:
                glob_expression = libraries_glob.include
                matching_files = [
                    p
                    for p in path.glob(glob_expression)
                    if p.is_file() and "__pycache__" not in p.parts  # ignore generated python cache
                ]
                log_with_curr_timestamp(
                    f"Found {len(matching_files)} files matching glob '{glob_expression}'"
                )
                for file in matching_files:
                    if file.suffix == ".py":
                        log_with_curr_timestamp(f"Importing {file}...")
                        module_spec = importlib.util.spec_from_file_location(file.stem, str(file))
                        assert module_spec is not None, f"Could not find module spec for {file}"
                        module = importlib.util.module_from_spec(module_spec)
                        assert module_spec.loader is not None, (
                            f"Module spec has no loader for {file}"
                        )
                        module.__dict__["spark"] = spark
                        with add_pipeline_analysis_context(
                            spark=spark, dataflow_graph_id=dataflow_graph_id, flow_name=None
                        ):
                            with block_session_mutations():
                                module_spec.loader.exec_module(module)
                    elif file.suffix == ".sql":
                        log_with_curr_timestamp(f"Registering SQL file {file}...")
                        with file.open("r", encoding="utf-8") as f:
                            sql = f.read()
                        file_path_relative_to_spec = file.relative_to(path)
                        registry.register_sql(sql, file_path_relative_to_spec)
                    else:
                        raise PySparkException(
                            errorClass="PIPELINE_UNSUPPORTED_DEFINITIONS_FILE_EXTENSION",
                            messageParameters={"file_path": str(file)},
                        )


@contextmanager
def change_dir(path: Path) -> Generator[None, None, None]:
    """Change the current working directory to the given path and restore it on close()."""
    prev = os.getcwd()
    os.chdir(path)
    try:
        yield
    finally:
        os.chdir(prev)


def connects_to_remote_server(configuration: Mapping[str, str]) -> bool:
    """Returns whether the command was given a Spark Connect server to run against.

    `spark-pipelines` hands its `--remote` argument to spark-submit, which passes it to this process
    as the SPARK_REMOTE environment variable; without `--remote` the value is `local`, which names
    no server. A spec may also name the server with `spark.remote` in its configuration.
    """
    url = configuration.get("spark.remote", os.environ.get("SPARK_REMOTE"))
    return url is not None and url.startswith("sc://")


def apply_configuration_to_remote_session(
    spark: SparkSession, configuration: Mapping[str, str]
) -> Dict[str, str]:
    """Sets the spec's configuration on the session of the Spark Connect server.

    A static SQL setting or a core Spark setting in the spec cannot change a running server, which
    keeps its own value and refuses the write. Those settings are reported once, with the server's
    start command as the place for them, and the run goes on. Any other refusal is an error.

    Returns the settings that were applied, without `spark.remote` and the refused ones, so that
    the flows, which set the graph's SQL configuration again, run without the refused settings.
    """
    applied = {}
    refused = []
    for key, value in configuration.items():
        if key == "spark.remote":
            continue
        try:
            spark.conf.set(key, value)
        except PySparkException as e:
            if e.getCondition() not in ("CANNOT_MODIFY_STATIC_CONFIG", "CANNOT_MODIFY_CONFIG"):
                raise
            refused.append((key, value))
        else:
            applied[key] = value
    if refused:
        lines = [
            "The following settings of the pipeline spec cannot be applied to a running Spark "
            "Connect server, which keeps its own values:"
        ]
        lines.extend(f"  {key}: {value}" for key, value in refused)
        lines.append("Pass them to the command that starts the server instead, for example:")
        confs = " ".join(f"--conf {shlex.quote(f'{key}={value}')}" for key, value in refused)
        lines.append(f"  sbin/start-connect-server.sh {confs}")
        print("\n".join(lines), file=sys.stderr)
    return applied


def warn_if_tables_are_not_kept(spark: SparkSession, catalog: Optional[str]) -> None:
    """Prints a message when the catalog the pipeline writes to keeps its tables only while the
    Spark Connect server runs.

    That is the session catalog, `spark_catalog`, when the server's
    `spark.sql.catalogImplementation` is `in-memory`. Both values are read from the server through
    the session. Catalog names are compared regardless of case, as Spark resolves them.
    """
    if (catalog or spark.catalog.currentCatalog()).lower() != "spark_catalog":
        return
    if spark.conf.get("spark.sql.catalogImplementation") != "in-memory":
        return
    print(
        "The pipeline writes to the session catalog, spark_catalog, and the server keeps that "
        "catalog's table metadata in memory (spark.sql.catalogImplementation is in-memory). The "
        "tables this run creates are kept only while this Spark Connect server runs. To keep them "
        "across server restarts, start the server with a catalog that keeps metadata, for example "
        "with --conf spark.sql.catalogImplementation=hive, or with a connector catalog under "
        "--conf spark.sql.catalog.<name>=<catalog class> and "
        "--conf spark.sql.defaultCatalog=<name>.",
        file=sys.stderr,
    )


def run(
    spec_path: Path,
    full_refresh: Sequence[str],
    full_refresh_all: bool,
    refresh: Sequence[str],
    dry: bool,
) -> None:
    """Run the pipeline defined with the given spec.

    A run needs a Spark Connect server; without one it fails before a session is created, so
    no local Spark Connect server is started and no pipeline storage is written.

    :param spec_path: Path to the pipeline specification file.
    :param full_refresh: List of datasets to reset and recompute.
    :param full_refresh_all: Perform a full graph reset and recompute.
    :param refresh: List of datasets to update.
    :param dry: Whether to only validate the graph, without reading or writing data.
    """
    # Validate conflicting arguments
    if full_refresh_all:
        if full_refresh:
            raise PySparkException(
                errorClass="CONFLICTING_PIPELINE_REFRESH_OPTIONS",
                messageParameters={
                    "conflicting_option": "--full_refresh",
                },
            )
        if refresh:
            raise PySparkException(
                errorClass="CONFLICTING_PIPELINE_REFRESH_OPTIONS",
                messageParameters={
                    "conflicting_option": "--refresh",
                },
            )

    log_with_curr_timestamp(f"Loading pipeline spec from {spec_path}...")
    spec = load_pipeline_spec(spec_path)

    if not connects_to_remote_server(spec.configuration):
        raise PySparkException(
            errorClass="PIPELINE_SPARK_CONNECT_SERVER_REQUIRED", messageParameters={}
        )

    log_with_curr_timestamp("Creating Spark session...")
    spark_builder = SparkSession.builder.config(
        "spark.sql.connect.serverStacktrace.enabled", "false"
    )
    # The builder takes only the server's address from the spec. The rest of the spec's
    # configuration is set once the session exists, so that the settings the server cannot apply
    # are reported in one place.
    if "spark.remote" in spec.configuration:
        spark_builder = spark_builder.config("spark.remote", spec.configuration["spark.remote"])

    spark = spark_builder.getOrCreate()
    # Stop the session even if graph creation, registration, or the run itself fails, so a failure
    # after the session is created does not leak it.
    try:
        run_in_session(
            spark,
            spec_path,
            spec,
            full_refresh=full_refresh,
            full_refresh_all=full_refresh_all,
            refresh=refresh,
            dry=dry,
        )
    finally:
        spark.stop()


def run_in_session(
    spark: SparkSession,
    spec_path: Path,
    spec: PipelineSpec,
    full_refresh: Sequence[str],
    full_refresh_all: bool,
    refresh: Sequence[str],
    dry: bool,
) -> None:
    """Runs the pipeline on a session of its Spark Connect server: the steps of `run` after the
    session is created. The other parameters are those of `run`, with the loaded spec.
    """
    sql_conf = apply_configuration_to_remote_session(spark, spec.configuration)
    warn_if_tables_are_not_kept(spark, spec.catalog)

    log_with_curr_timestamp("Creating dataflow graph...")
    dataflow_graph_id = create_dataflow_graph(
        spark,
        default_catalog=spec.catalog,
        default_database=spec.database,
        sql_conf=sql_conf,
    )

    log_with_curr_timestamp("Registering graph elements...")
    registry = SparkConnectGraphElementRegistry(spark, dataflow_graph_id)
    register_definitions(spec_path, registry, spec, spark, dataflow_graph_id)

    log_with_curr_timestamp("Starting run...")
    result_iter = start_run(
        spark,
        dataflow_graph_id,
        full_refresh=full_refresh,
        full_refresh_all=full_refresh_all,
        refresh=refresh,
        dry=dry,
        storage=spec.storage,
    )
    handle_pipeline_events(result_iter)


def parse_table_list(value: str) -> List[str]:
    """Parse a comma-separated list of table names, handling whitespace."""
    return [table.strip() for table in value.split(",") if table.strip()]


def main() -> None:
    """The entry point of spark-pipelines CLI."""
    parser = argparse.ArgumentParser(description="Pipelines CLI")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # "run" subcommand
    run_parser = subparsers.add_parser(
        "run",
        help="Run a pipeline. If no refresh options specified, "
        "a default incremental update is performed.",
    )
    run_parser.add_argument("--spec", help="Path to the pipeline spec.")
    run_parser.add_argument(
        "--full-refresh",
        type=parse_table_list,
        action="extend",
        help="List of datasets to reset and recompute (comma-separated).",
        default=[],
    )
    run_parser.add_argument(
        "--full-refresh-all",
        action="store_true",
        help="Perform a full graph reset and recompute.",
    )
    run_parser.add_argument(
        "--refresh",
        type=parse_table_list,
        action="extend",
        help="List of datasets to update (comma-separated).",
        default=[],
    )

    # "dry-run" subcommand
    dry_run_parser = subparsers.add_parser(
        "dry-run",
        help="Launch a run that just validates the graph and checks for errors.",
    )
    dry_run_parser.add_argument("--spec", help="Path to the pipeline spec.")

    # "init" subcommand
    init_parser = subparsers.add_parser(
        "init",
        help="Generate a sample pipeline project, with a spec file and example transformations.",
    )
    init_parser.add_argument(
        "--name",
        help="Name of the project. A directory with this name will be created underneath the "
        "current directory.",
        required=True,
    )

    args = parser.parse_args()
    assert args.command in ["run", "dry-run", "init"]

    if args.command in ["run", "dry-run"]:
        if args.spec is not None:
            spec_path = Path(args.spec)
            if not spec_path.is_file():
                raise PySparkException(
                    errorClass="PIPELINE_SPEC_FILE_DOES_NOT_EXIST",
                    messageParameters={"spec_path": args.spec},
                )
        else:
            spec_path = find_pipeline_spec(Path.cwd())

        if args.command == "run":
            run(
                spec_path=spec_path,
                full_refresh=args.full_refresh,
                full_refresh_all=args.full_refresh_all,
                refresh=args.refresh,
                dry=False,
            )
        else:
            assert args.command == "dry-run"
            run(
                spec_path=spec_path,
                full_refresh=[],
                full_refresh_all=False,
                refresh=[],
                dry=True,
            )
    elif args.command == "init":
        init(args.name)


if __name__ == "__main__":
    main()
