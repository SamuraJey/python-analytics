import configparser
import tomllib
from collections import deque

from packaging.utils import canonicalize_name

from .dependencies import Manifest, failure


def _table(parent, key, manifest):
    value = parent.get(key, {})
    if isinstance(value, dict):
        return value
    manifest.partial = True
    return {}


def _requirement_groups(manifest, groups, kind, source):
    for requirements in groups.values():
        manifest.requirements(requirements, kind, source)


def _dependency_groups(manifest, groups):
    # We report all groups as development dependencies, so expanding includes
    # would only repeat rows. Validate the include graph separately.
    names = {name: canonicalize_name(name) for name in groups}
    edges = {name: [] for name in names.values()}
    indegree = dict.fromkeys(edges, 0)
    manifest.partial |= len(edges) != len(groups)
    for group, requirements in groups.items():
        if not isinstance(requirements, list):
            manifest.partial = True
            continue
        for requirement in requirements:
            if isinstance(requirement, dict):
                target = requirement.get("include-group")
                target = canonicalize_name(target) if isinstance(target, str) else None
                if len(requirement) != 1 or target not in edges:
                    manifest.partial = True
                else:
                    edges[names[group]].append(target)
                    indegree[target] += 1
            else:
                manifest.requirements(
                    (requirement,), "development", "dependency-groups"
                )
    queue = deque(name for name in indegree if indegree[name] == 0)
    remaining = len(edges)
    while queue:
        remaining -= 1
        for target in edges[queue.popleft()]:
            indegree[target] -= 1
            if not indegree[target]:
                queue.append(target)
    if remaining:
        manifest.partial = True


def _poetry_dependencies(manifest, dependencies, kind, source):
    for name, constraints in dependencies.items():
        if name.lower() == "python":  # Interpreter constraint, not a distribution.
            continue
        for constraint in (
            constraints if isinstance(constraints, list) else (constraints,)
        ):
            if isinstance(constraint, str):
                manifest.add(name, constraint, kind, source)
            elif isinstance(constraint, dict):
                optional = "optional" if constraint.get("optional") is True else kind
                manifest.add(name, constraint.get("version"), optional, source)
            else:
                manifest.partial = True


def _lock(document, kind):
    manifest = Manifest(kind)
    packages = document.get("package", [])
    if not isinstance(packages, list):
        return failure(kind)
    for package in packages:
        if not isinstance(package, dict) or "name" not in package:
            manifest.partial = True
            continue
        if not isinstance(package.get("version"), str):
            manifest.partial = True
        manifest.add(
            package["name"], package.get("version"), "resolved", kind, direct=None
        )
    return manifest.result()


def _pyproject(document, tool):
    manifest = Manifest("pyproject.toml")
    project = _table(document, "project", manifest)
    if "dependencies" in project:
        manifest.requirements(
            project["dependencies"], "runtime", "project.dependencies"
        )
    if "dynamic" in project:
        dynamic = project["dynamic"]
        if not isinstance(dynamic, list) or any(
            name in dynamic for name in ("dependencies", "optional-dependencies")
        ):
            manifest.partial = True
    _requirement_groups(
        manifest,
        _table(project, "optional-dependencies", manifest),
        "optional",
        "project.optional-dependencies",
    )
    _dependency_groups(manifest, _table(document, "dependency-groups", manifest))
    poetry = _table(tool, "poetry", manifest)
    _poetry_dependencies(
        manifest,
        _table(poetry, "dependencies", manifest),
        "runtime",
        "tool.poetry.dependencies",
    )
    _poetry_dependencies(
        manifest,
        _table(poetry, "dev-dependencies", manifest),
        "development",
        "tool.poetry.dev-dependencies",
    )
    groups = _table(poetry, "group", manifest)
    for name in groups:
        group = _table(groups, name, manifest)
        _poetry_dependencies(
            manifest,
            _table(group, "dependencies", manifest),
            "development",
            "tool.poetry.group",
        )
    build = _table(document, "build-system", manifest)
    if "requires" in build:
        manifest.requirements(build["requires"], "build", "build-system.requires")
    return manifest.result()


def parse_toml(source):
    try:
        document = tomllib.loads(source)
    except ValueError, RecursionError:
        return "error", [failure("unknown")]
    metadata = document.get("metadata")
    tool = document.get("tool")
    tool = tool if isinstance(tool, dict) else {}
    project = document.get("project")
    if (
        any(key in document for key in ("build-system", "dependency-groups"))
        or "poetry" in tool
        or (
            isinstance(project, dict)
            and any(
                key in project
                for key in (
                    "dependencies",
                    "optional-dependencies",
                    "dynamic",
                    "requires-python",
                )
            )
        )
    ):
        result = _pyproject(document, tool)
    elif isinstance(metadata, dict) and "lock-version" in metadata:
        result = _lock(document, "poetry.lock")
    elif (
        type(document.get("version")) is int
        and "requires-python" in document
        and ("package" in document or "revision" in document or "manifest" in document)
    ):
        result = _lock(document, "uv.lock")
    else:
        return "success", []
    # Syntax is known, but structure alone cannot establish the filename.
    if result["parse_status"] == "success":
        result["parse_status"] = "partial"
    return result["parse_status"], [result]


def _ini_requirements(manifest, value, kind, source):
    requirements = []
    for line in value.splitlines():
        line = line.strip()
        if not line:
            continue
        directive, _, _ = line.partition(":")
        if directive.strip() in {"file", "attr"}:
            manifest.partial = True
        else:
            requirements.append(line)
    manifest.requirements(requirements, kind, source)


def parse_ini(source):
    parser = configparser.ConfigParser(interpolation=None, default_section=None)
    try:
        parser.read_string(source)
    except configparser.Error:
        return "error", [failure("unknown")]
    runtime = parser.has_option("options", "install_requires")
    extras = parser.has_section("options.extras_require")
    if (
        not runtime
        and not extras
        and not (parser.has_section("metadata") and parser.has_section("options"))
    ):
        return "success", []
    manifest = Manifest("setup.cfg")
    if runtime:
        _ini_requirements(
            manifest,
            parser["options"]["install_requires"],
            "runtime",
            "install_requires",
        )
    if extras:
        for value in parser["options.extras_require"].values():
            _ini_requirements(manifest, value, "optional", "extras_require")
    result = manifest.result()
    return result["parse_status"], [result]
