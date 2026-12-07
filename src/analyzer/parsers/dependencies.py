import re
from dataclasses import dataclass, field

from packaging.requirements import InvalidRequirement, Requirement
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

_NAME = re.compile(r"[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?")
# No raw URLs, paths, git revisions, markers, or arbitrary equality strings.
_VERSION_TOKEN = re.compile(
    r"(?:\d+!)?\d+(?:\.\d+)*"
    r"(?:[._-]?(?:a|b|rc|alpha|beta|pre|preview|c)[._-]?\d*)?"
    r"(?:-\d+|[._-]?(?:post|rev|r)[._-]?\d*)?"
    r"(?:[._-]?dev[._-]?\d*)?(?:\.\*)?",
    re.ASCII | re.IGNORECASE,
)


def safe_constraint(value: object) -> str | None:
    if not isinstance(value, str) or len(value) > 256:
        return None
    groups = []
    for group in value.split("||"):
        tokens = []
        for token in group.split(","):
            match = re.fullmatch(r"\s*(===|==|!=|~=|<=|>=|[<>=~^])?\s*(\S+)\s*", token)
            if not match:
                return None
            operator, version = match.groups()
            if "+" in version:
                try:
                    version = Version(version).public
                except InvalidVersion:
                    return None
            if version != "*" and not _VERSION_TOKEN.fullmatch(version):
                return None
            tokens.append((operator or "") + version)
        groups.append(",".join(tokens))
    return " || ".join(groups)


@dataclass
class Manifest:
    manifest_type: str
    partial: bool = False
    dependencies: list[dict] = field(default_factory=list)
    _seen: set[tuple] = field(default_factory=set)

    def add(self, name, version, kind, source, direct=True):
        if not isinstance(name, str) or len(name) > 256 or not _NAME.fullmatch(name):
            self.partial = True
            return
        package = canonicalize_name(name)
        safe = safe_constraint(version) if version is not None else None
        if version is not None and safe is None:
            self.partial = True
        key = package, safe, kind, direct, source
        if key not in self._seen:
            self._seen.add(key)
            self.dependencies.append(
                dict(
                    zip(
                        (
                            "package",
                            "version",
                            "dependency_type",
                            "is_direct",
                            "source_type",
                        ),
                        key,
                    )
                )
            )

    def requirements(self, values, kind, source):
        if not isinstance(values, (list, tuple)):
            self.partial = True
            return
        for value in values:
            if not isinstance(value, str) or len(value) > 8192:
                self.partial = True
                continue
            try:
                requirement = Requirement(value)
            except InvalidRequirement, RecursionError:
                self.partial = True
                continue
            self.add(requirement.name, str(requirement.specifier) or None, kind, source)

    def result(self):
        return {
            "manifest_type": self.manifest_type,
            "manifest_identity": "structural",
            "parse_status": "partial" if self.partial else "success",
            "dependencies": self.dependencies,
        }


def failure(manifest_type: str, manifest_identity: str | None = None):
    return {
        "manifest_type": manifest_type,
        "manifest_identity": manifest_identity,
        "parse_status": "error",
        "dependencies": [],
    }
