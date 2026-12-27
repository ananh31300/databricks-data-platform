"""Structural consistency tests for the Databricks Asset Bundle YAML definitions."""

from __future__ import annotations

import ast
import json
import re
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
BUNDLE_FILE = REPO_ROOT / "databricks.yml"
RESOURCES_DIR = REPO_ROOT / "resources"

VAR_PATTERN = re.compile(r"\$\{var\.([A-Za-z0-9_]+)\}")
PIPELINE_REF_PATTERN = re.compile(r"\$\{resources\.pipelines\.([A-Za-z0-9_]+)\.id\}")


def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    assert isinstance(data, dict), f"Expected dict at root of {path}"
    return data


def _all_resource_files() -> list[Path]:
    return sorted(RESOURCES_DIR.rglob("*.yml"))


def test_all_yaml_files_parse() -> None:
    _load_yaml(BUNDLE_FILE)
    files = _all_resource_files()
    assert files, "Expected resource YAML files under resources/"
    for yml_path in files:
        _load_yaml(yml_path)


def test_all_referenced_variables_are_declared() -> None:
    bundle = _load_yaml(BUNDLE_FILE)
    declared_vars = set((bundle.get("variables") or {}).keys())
    assert declared_vars, "Expected variables declared in databricks.yml"

    for yml_path in _all_resource_files():
        text = yml_path.read_text(encoding="utf-8")
        referenced = set(VAR_PATTERN.findall(text))
        missing = referenced - declared_vars
        assert not missing, f"Undeclared variables {sorted(missing)} in {yml_path}"


def test_pipeline_libraries_exist_and_python_parses() -> None:
    pipeline_files = sorted((RESOURCES_DIR / "pipelines").glob("*.yml"))
    assert pipeline_files

    for yml_path in pipeline_files:
        doc = _load_yaml(yml_path)
        pipelines = doc["resources"]["pipelines"]
        for pipeline_key, pipeline_cfg in pipelines.items():
            assert pipeline_cfg.get("serverless") is True, f"{pipeline_key} must be serverless"
            assert pipeline_cfg.get("continuous") is False, f"{pipeline_key} must be triggered"
            libraries = pipeline_cfg.get("libraries") or []
            assert libraries, f"{pipeline_key} has no libraries"

            for lib in libraries:
                rel_path = lib["file"]["path"]
                resolved = (yml_path.parent / rel_path).resolve()
                assert resolved.is_file(), f"Missing pipeline library {rel_path} -> {resolved}"
                assert resolved.suffix in {".py", ".sql"}
                if resolved.suffix == ".py":
                    ast.parse(resolved.read_text(encoding="utf-8"), filename=str(resolved))


def test_jobs_reference_valid_pipelines_and_matching_config_tables() -> None:
    declared_pipelines: set[str] = set()
    for yml_path in sorted((RESOURCES_DIR / "pipelines").glob("*.yml")):
        doc = _load_yaml(yml_path)
        declared_pipelines.update((doc["resources"]["pipelines"]).keys())

    job_files = sorted((RESOURCES_DIR / "jobs").glob("*.yml"))
    assert len(job_files) >= 4

    for yml_path in job_files:
        raw_text = yml_path.read_text(encoding="utf-8")
        for ref in PIPELINE_REF_PATTERN.findall(raw_text):
            assert ref in declared_pipelines, f"Unknown pipeline ref '{ref}' in {yml_path}"

        doc = _load_yaml(yml_path)
        jobs = doc["resources"]["jobs"]
        for job_key, job_cfg in jobs.items():
            env_keys = {e["environment_key"] for e in (job_cfg.get("environments") or [])}
            assert env_keys, f"{job_key} must declare serverless environments"

            for task in job_cfg.get("tasks") or []:
                assert "libraries" not in task, (
                    f"{job_key}/{task['task_key']} must not use task-level libraries on Serverless"
                )
                if "for_each_task" not in task:
                    continue

                fe = task["for_each_task"]
                inputs = json.loads(fe["inputs"])
                inner = fe["task"]
                assert inner["environment_key"] in env_keys
                assert "libraries" not in inner

                params = inner["python_wheel_task"]["parameters"]
                cfg_idx = params.index("--config") + 1
                cfg_rel = params[cfg_idx].replace("${workspace.file_path}/", "")
                cfg_path = REPO_ROOT / cfg_rel
                assert cfg_path.is_file(), f"Missing ingestion config {cfg_path}"

                cfg_data = json.loads(cfg_path.read_text(encoding="utf-8"))
                expected_tables = set(cfg_data["tables"].keys())
                assert set(inputs) == expected_tables, (
                    f"{job_key} for_each_task inputs {inputs} != {sorted(expected_tables)}"
                )
                assert len(inputs) == len(set(inputs)), f"Duplicate inputs in {job_key}"


def test_wheel_version_matches_pyproject() -> None:
    import tomllib

    pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    bundle = _load_yaml(BUNDLE_FILE)
    assert pyproject["project"]["version"] == bundle["variables"]["wheel_version"]["default"]


def test_dashboard_definitions_parse() -> None:
    dash_files = sorted((RESOURCES_DIR / "dashboards").glob("*.yml"))
    assert dash_files, "Expected dashboard resource YAML under resources/dashboards/"
    for yml_path in dash_files:
        doc = _load_yaml(yml_path)
        for dash_cfg in (doc["resources"]["dashboards"]).values():
            resolved = (yml_path.parent / dash_cfg["file_path"]).resolve()
            assert resolved.is_file(), f"Missing dashboard file {resolved}"
            payload = json.loads(resolved.read_text(encoding="utf-8"))
            assert payload.get("datasets")
            assert payload.get("pages")
