"""Check the daemon's database boundary and the standalone SQLite builds."""

import json
import os
import subprocess
import sys
from pathlib import Path

WORKSPACE = Path(__file__).resolve().parents[1] / "mosaicod"
ADAPTER = "mosaicod-db-postgres"
SQLITE_ADAPTER = "mosaicod-db-sqlite"
SELECTOR = "mosaicod-db"
TEST_SUPPORT = "mosaicod-test-support"
MISSING_BACKEND = (
    "select exactly one database backend (pass --features postgres for mosaicod, "
    "or --features mosaicod-db/postgres for standalone callers)"
)


def forbidden_dependencies(metadata):
    """Return dependencies that bypass the database boundary."""
    errors = []
    for package in metadata["packages"]:
        name = package["name"]
        for dependency in package["dependencies"]:
            dependency_name = dependency["name"]
            if dependency_name == ADAPTER and name != SELECTOR:
                errors.append(f"{name} depends on {dependency_name}")
            if dependency_name == SQLITE_ADAPTER and not (
                name == "tests-sqlite"
                and dependency["kind"] == "dev"
                and not dependency["optional"]
                and dependency["rename"] is None
                and dependency["target"] is None
                and not dependency["uses_default_features"]
                and dependency["features"] == ["testing"]
            ):
                errors.append(
                    f"Invalid {dependency_name} dependency in {name}. Only tests-sqlite "
                    "may declare it as an unconditional, nonoptional, unrenamed "
                    "dev-dependency with defaults disabled and only the testing feature."
                )
            if name not in (ADAPTER, SQLITE_ADAPTER) and (
                dependency_name == "sqlx" or dependency_name.startswith("sqlx-")
            ):
                errors.append(f"{name} depends on {dependency_name}")
            if dependency_name == TEST_SUPPORT and dependency["kind"] != "dev":
                errors.append(
                    f"{name} depends on {TEST_SUPPORT} outside dev-dependencies"
                )
            if (
                name == TEST_SUPPORT
                and dependency["kind"] != "dev"
                and not dependency["optional"]
            ):
                errors.append(
                    f"{TEST_SUPPORT} has non-optional dependency {dependency_name}"
                )
    return errors


def graph_errors(tree, *, workspace=False):
    """Check production packages and features in a cargo tree listing."""
    adapters = set()
    packages = set()
    errors = []
    for line in tree.splitlines():
        if not line.strip():
            continue
        package, _, features = line.partition("|")
        name = package.split()[0]
        packages.add(name)
        if name.startswith("mosaicod-db-") and name not in (
            "mosaicod-db-model",
            "mosaicod-db-test-macros",
        ):
            adapters.add(name)
        enabled = features.removesuffix(" (*)").split(",")
        if (
            name in ("sqlx-sqlite", "libsqlite3-sys")
            or (name == SQLITE_ADAPTER and "sqlite" in enabled)
            or (
                (name == "sqlx" or name.startswith("sqlx-"))
                and any(
                    feature.startswith("sqlite") or feature in ("_sqlite", "sqlx-sqlite")
                    for feature in enabled
                )
            )
        ):
            errors.append(f"{name} enables SQLite in the production graph")
        if (
            name in adapters or name in (SELECTOR, TEST_SUPPORT)
        ) and "testing" in enabled:
            errors.append(f"{name} enables testing in the production graph")
        if not workspace and name in ("mosaicod-db-test-macros", TEST_SUPPORT):
            errors.append(f"{name} is in the production graph")
    if not workspace and adapters != {ADAPTER}:
        errors.append(f"expected only {ADAPTER}, found {sorted(adapters)}")
    if not workspace and "sqlx-postgres" not in packages:
        errors.append("PostgreSQL driver is missing from the production graph")
    return errors


def cargo(*args, capture=False, check=True):
    """Run Cargo, optionally capture output, and exit on unexpected failure."""
    if capture:
        # Forced colors break comparisons with the captured diagnostics.
        args += ("--color", "never")
    result = subprocess.run(
        ["cargo", *args],
        cwd=WORKSPACE,
        text=True,
        capture_output=capture,
        env={**os.environ, "SQLX_OFFLINE": "true"},
    )
    if check and result.returncode:
        if capture:
            print(result.stderr, file=sys.stderr)
        raise SystemExit(result.returncode)
    return result


def require_clean(errors):
    """Exit with the reported errors if any boundary violations were found."""
    if errors:
        raise SystemExit("\n".join(errors))


def main():
    """Validate database dependencies and the supported backend configurations."""
    metadata = cargo(
        "metadata", "--locked", "--format-version", "1", "--no-deps", capture=True,
    )
    require_clean(forbidden_dependencies(json.loads(metadata.stdout)))

    cargo("check", "--locked", "--bin", "mosaicod")
    cargo("check", "--locked", "-p", SQLITE_ADAPTER, "--features", "sqlite", "--all-targets")
    cargo("check", "--locked", "-p", "tests-sqlite", "--all-targets")
    tree_args = (
        "tree", "--locked", "--edges", "normal,build",
        "--prefix", "none", "--format", "{p}|{f}",
    )
    workspace_tree = cargo(*tree_args, "--workspace", capture=True)
    require_clean(graph_errors(workspace_tree.stdout, workspace=True))

    for features in ((), ("--no-default-features", "--features", "postgres")):
        cargo("build", "--locked", "-p", "mosaicod", "--bin", "mosaicod", *features)
        tree = cargo(*tree_args, "-p", "mosaicod", *features, capture=True)
        require_clean(graph_errors(tree.stdout))

    for package, features in (("mosaicod", ()), (SELECTOR, ("--features", "testing"))):
        result = cargo(
            "check", "--locked", "-p", package, "--no-default-features", *features,
            capture=True, check=False,
        )
        if result.returncode == 0 or f"error: {MISSING_BACKEND}" not in result.stderr:
            raise SystemExit(
                f"{package} did not reject the missing database backend\n"
                f"{result.stderr}"
            )


if __name__ == "__main__":
    main()
