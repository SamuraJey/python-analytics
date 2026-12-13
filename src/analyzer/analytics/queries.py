from typing import NamedTuple


def _repo_python_input(content_id_column: str = "") -> str:
    return f"""
        SELECT r.*
        FROM (
            SELECT unnest(group_repo_ids(repo_ids)) AS repo_id, parse_status, imports{content_id_column}
            FROM python_files
        ) AS r
        {{sample_join}}
        WHERE r.repo_id IS NOT NULL
    """


REPO_PYTHON_WITH_CONTENT = _repo_python_input(", content_id")


# Expand each list in its own projection. UNNEST calls in the same SELECT zip
# rather than multiply, and correlated joins can hash and spill long arrays.
GROUP_INPUTS = {
    "repo_python": _repo_python_input(),
    "repo_manifests": """
        SELECT r.*
        FROM (
            SELECT unnest(group_repo_ids(repo_ids)) AS repo_id,
                   parse_status, manifest_type, manifest_identity, dependencies
            FROM manifests_files
            WHERE manifest_type NOT IN ('unknown') AND parse_status IN ('success', 'partial')
        ) AS r
        {sample_join}
        WHERE r.repo_id IS NOT NULL
    """,
}

_DIRECT_MANIFESTS = "('pyproject.toml', 'setup.py', 'setup.cfg')"
_DIRECT_TYPES = "('runtime', 'optional', 'development')"
_MANIFEST_IDENTITIES = "('structural', 'path_confirmed')"


def _repo_observations(
    file_count_column: str = "", file_count_projection: str = ""
) -> str:
    return f"""
        WITH python_observations AS (
            SELECT repo_id,
                   bool_or(parse_status = 'success') AS has_success,
                   bool_or(parse_status = 'partial') AS has_partial,
                   bool_or(parse_status IS DISTINCT FROM 'success') AS has_incomplete_python
                   {file_count_column}
            FROM repo_python
            GROUP BY repo_id
        ), manifest_observations AS (
            SELECT repo_id,
                   max(CASE WHEN parse_status = 'success'
                            AND manifest_type IN {_DIRECT_MANIFESTS}
                            AND manifest_identity IN {_MANIFEST_IDENTITIES}
                            AND (len(dependencies) = 0 OR list_contains(
                                list_transform(dependencies, lambda d: d.is_direct IS TRUE
                                    AND d.dependency_type IN {_DIRECT_TYPES}), true
                            ))
                       THEN CASE WHEN manifest_identity = 'path_confirmed' THEN 2 ELSE 1 END
                       ELSE 0 END) AS direct_manifest_level
            FROM repo_manifests
            GROUP BY repo_id
        )
        SELECT repo_id, p.repo_id IS NOT NULL AS has_python,
               coalesce(has_success, false) AS has_success,
               coalesce(has_partial, false) AS has_partial,
               coalesce(has_incomplete_python, false) AS has_incomplete_python,
               m.repo_id IS NOT NULL AS has_manifest,
               coalesce(direct_manifest_level, 0) AS direct_manifest_level
               {file_count_projection}
        FROM python_observations AS p
        FULL JOIN manifest_observations AS m USING (repo_id)
    """


# Each repo has one exact count, so disjoint counts can be summed for any range.
REPO_OBSERVATIONS_BY_PYTHON_FILES = _repo_observations(
    ", count(DISTINCT content_id) AS python_file_count",
    ", coalesce(p.python_file_count, 0) AS python_file_count",
)

# Highest observed evidence wins per repository/package: offline (0),
# structural declaration (1), path-confirmed declaration (2).
GROUP_TABLES = {
    "repo_observations": _repo_observations(),
    "repo_imports": """
        SELECT DISTINCT repo_id, item.root_module AS root_module,
               item.module_path AS module_path, item.imported_symbol AS imported_symbol,
               item.is_relative AS is_relative
        FROM (
            SELECT repo_id, unnest(imports) AS item
            FROM repo_python
            WHERE parse_status IN ('success', 'partial')
        )
    """,
    "repo_dependencies": f"""
        SELECT repo_id, item.package AS package,
               item.dependency_type AS dependency_type, item.is_direct AS is_direct,
               max(CASE WHEN manifest_type IN {_DIRECT_MANIFESTS}
                            AND manifest_identity IN {_MANIFEST_IDENTITIES}
                            AND item.is_direct IS TRUE AND item.dependency_type IN {_DIRECT_TYPES}
                        THEN CASE WHEN manifest_identity = 'path_confirmed' THEN 2 ELSE 1 END
                        ELSE 0 END) AS declaration_level
        FROM (
            SELECT repo_id, manifest_type, manifest_identity, unnest(dependencies) AS item
            FROM repo_manifests
        )
        WHERE item.package IS NOT NULL
        GROUP BY repo_id, item.package, item.dependency_type, item.is_direct
    """,
    "repo_resolution": """
        WITH roots AS (
            SELECT DISTINCT repo_id, root_module, is_relative
            FROM repo_imports
            WHERE nullif(root_module, '') IS NOT NULL
        ), repo_evidence AS (
            SELECT repo_id, package, max(declaration_level) AS declaration_level
            FROM repo_dependencies
            WHERE declaration_level > 0
            GROUP BY repo_id, package
        ), choices AS (
            SELECT r.repo_id, r.root_module, r.is_relative, s.inventory_version,
                   count(a.package) AS candidate_count,
                   min(a.package) AS offline_package,
                   count(a.package) FILTER (WHERE d.package IS NOT NULL) AS direct_count,
                   min(d.package) AS direct_package,
                   max(d.declaration_level) AS direct_level
            FROM roots AS r
            LEFT JOIN stdlib_names AS s
                ON r.root_module = s.root_module AND NOT r.is_relative
            LEFT JOIN package_aliases AS a
                ON r.root_module = a.root_module
                AND NOT r.is_relative AND s.root_module IS NULL
            LEFT JOIN repo_evidence AS d
                ON r.repo_id = d.repo_id AND NOT r.is_relative AND s.root_module IS NULL
                AND d.package = coalesce(
                    a.package, regexp_replace(lower(r.root_module), '[-_.]+', '-', 'g')
                )
            GROUP BY r.repo_id, r.root_module, r.is_relative, s.inventory_version
        ), selection AS (
            SELECT *, CASE
                WHEN candidate_count = 0 THEN direct_package
                WHEN direct_count = 1 THEN direct_package
                WHEN candidate_count = 1 THEN offline_package
            END AS package
            FROM choices
        )
        SELECT repo_id, root_module, is_relative, package, inventory_version,
               CASE
                   WHEN is_relative THEN 'relative'
                   WHEN inventory_version IS NOT NULL THEN 'stdlib'
                   WHEN package IS NOT NULL THEN 'third_party'
                   WHEN candidate_count > 1 THEN 'ambiguous'
                   ELSE 'unknown'
               END AS resolution,
               CASE
                   WHEN package = direct_package AND candidate_count > 0 THEN 'alias_direct'
                   WHEN package = offline_package THEN 'offline_alias'
                   WHEN package = direct_package THEN 'declared_name'
                   WHEN candidate_count > 1 THEN 'offline_alias_collision'
               END AS evidence,
               CASE WHEN package = direct_package THEN direct_level ELSE 0 END AS declaration_level
        FROM selection
    """,
    "repo_packages": """
        SELECT repo_id, package, max(declaration_level) AS declaration_level
        FROM repo_resolution
        WHERE resolution = 'third_party'
        GROUP BY repo_id, package
    """,
}

# Positive matches may come from partial sources. Absence requires adequate
# observation; build and resolved dependencies are not declarations of use.
_MISMATCHES = """
    SELECT r.repo_id, 'import' AS direction,
           CASE
               WHEN r.resolution IN ('unknown', 'ambiguous') THEN r.resolution
               WHEN r.declaration_level = 2 THEN 'matched_path_confirmed'
               WHEN r.declaration_level = 1 THEN 'matched_direct'
               WHEN o.direct_manifest_level = 2 THEN 'direct_not_observed'
               WHEN o.direct_manifest_level = 1 THEN 'direct_not_observed_structural'
               ELSE 'direct_manifest_unobserved'
           END AS status,
           r.root_module, r.package, NULL::VARCHAR AS dependency_type,
           NULL::BOOLEAN AS is_direct, r.evidence,
           CASE r.declaration_level WHEN 2 THEN 'path_confirmed' WHEN 1 THEN 'structural' END
               AS manifest_identity
    FROM repo_resolution AS r
    JOIN repo_observations AS o USING (repo_id)
    WHERE r.resolution IN ('unknown', 'ambiguous', 'third_party')
    UNION ALL
    SELECT d.repo_id, 'declaration' AS direction,
           CASE
               WHEN p.package IS NOT NULL THEN 'matched_import'
               WHEN a.package IS NOT NULL THEN 'import_ambiguous'
               WHEN NOT (o.has_success OR o.has_partial) THEN 'python_unobserved'
               WHEN mapped.package IS NULL THEN 'mapping_unknown'
               WHEN NOT o.has_success THEN 'python_partial_only'
               WHEN o.has_incomplete_python THEN 'python_incomplete'
               ELSE 'import_not_observed'
           END AS status,
           NULL::VARCHAR AS root_module, d.package, d.dependency_type, d.is_direct,
           CASE
               WHEN p.package IS NOT NULL THEN 'resolved_import'
               WHEN a.package IS NOT NULL OR mapped.package IS NOT NULL THEN 'offline_alias'
           END AS evidence,
           CASE d.declaration_level WHEN 2 THEN 'path_confirmed' WHEN 1 THEN 'structural' END
               AS manifest_identity
    FROM repo_dependencies AS d
    JOIN repo_observations AS o USING (repo_id)
    LEFT JOIN repo_packages AS p USING (repo_id, package)
    LEFT JOIN (
        SELECT DISTINCT r.repo_id, a.package
        FROM repo_resolution AS r
        JOIN package_aliases AS a USING (root_module)
        WHERE r.resolution = 'ambiguous'
    ) AS a USING (repo_id, package)
    LEFT JOIN (SELECT DISTINCT package FROM package_aliases) AS mapped USING (package)
    WHERE d.declaration_level > 0
"""


class Report(NamedTuple):
    dimensions: str
    repo_rows: str
    denominator: str | None = "python_eligible"

    @property
    def local_counts(self) -> str:
        return f"""
            SELECT {self.dimensions}, count(*) AS repository_count
            FROM ({self.repo_rows})
            GROUP BY {self.dimensions}
        """


CORE_REPORTS = {
    "top_modules": Report(
        "root_module, is_relative",
        "SELECT repo_id, root_module, is_relative FROM repo_resolution",
    ),
    "top_submodules": Report(
        "root_module, module_path, is_relative",
        """SELECT DISTINCT repo_id, root_module, module_path, is_relative
           FROM repo_imports WHERE contains(ltrim(module_path, '.'), '.')""",
    ),
    "top_stdlib": Report(
        "root_module, inventory_version",
        """SELECT repo_id, root_module, inventory_version
           FROM repo_resolution WHERE resolution = 'stdlib'""",
    ),
    "top_third_party": Report("package", "SELECT repo_id, package FROM repo_packages"),
    "top_third_party_heuristic": Report(
        "package",
        "SELECT repo_id, package FROM repo_packages WHERE declaration_level = 0",
    ),
    "top_third_party_declared": Report(
        "package",
        "SELECT repo_id, package FROM repo_packages WHERE declaration_level = 1",
    ),
    "top_third_party_confirmed": Report(
        "package",
        "SELECT repo_id, package FROM repo_packages WHERE declaration_level = 2",
    ),
    "top_declared": Report(
        "package, dependency_type, is_direct",
        "SELECT repo_id, package, dependency_type, is_direct FROM repo_dependencies",
        "manifest_eligible",
    ),
}

EXTENDED_REPORTS = {
    "module_symbols": Report(
        "module_path, imported_symbol, is_relative",
        """SELECT DISTINCT repo_id, module_path, imported_symbol, is_relative
           FROM repo_imports WHERE imported_symbol IS NOT NULL""",
    ),
    "package_cooccurrence": Report(
        "package_a, package_b",
        """SELECT a.repo_id, a.package AS package_a, b.package AS package_b
           FROM repo_packages AS a JOIN repo_packages AS b
               ON a.repo_id = b.repo_id AND a.package < b.package""",
    ),
    "dependency_mismatch": Report(
        "direction, status, root_module, package, dependency_type, is_direct, "
        "evidence, manifest_identity",
        _MISMATCHES,
        None,
    ),
}

PYTHON_FILE_COVERAGE = "python_file_counts"
PYTHON_FILE_RANKINGS = {name: f"{name}_by_python_file_count" for name in CORE_REPORTS}
BASE_CORE_REPORT_NAMES = (*CORE_REPORTS, "coverage")
THRESHOLD_CORE_REPORT_NAMES = (
    *BASE_CORE_REPORT_NAMES,
    "python_file_thresholds",
    *(f"{name}_by_python_files" for name in CORE_REPORTS),
)
FILE_COUNT_CORE_REPORT_NAMES = (
    *BASE_CORE_REPORT_NAMES,
    PYTHON_FILE_COVERAGE,
    *PYTHON_FILE_RANKINGS.values(),
)
EXTENDED_REPORT_NAMES = tuple(EXTENDED_REPORTS)
SOURCE_REPORT_NAMES = (
    "source_files",
    "python_imports",
    "toml_dependencies",
    "source_cohort",
    "source_comparison",
)
CORE_REPORT_NAMES = (*FILE_COUNT_CORE_REPORT_NAMES, *SOURCE_REPORT_NAMES)
REPORT_NAMES = frozenset(
    (*CORE_REPORT_NAMES, *THRESHOLD_CORE_REPORT_NAMES, *EXTENDED_REPORT_NAMES)
)

# repo_packages is already unique on (repo_id, package).
PAIR_CARDINALITY = """
    SELECT coalesce(sum(k * (k - 1) // 2), 0)
    FROM (SELECT count(*)::HUGEINT AS k FROM repo_packages GROUP BY repo_id)
"""

# Group-local repository metrics; file and shard counts instead cover all inputs.
REPO_METRICS = {
    "python_observed": "has_python",
    "python_eligible": "has_success OR has_partial",
    "python_success_observed": "has_success",
    "python_partial_only": "has_partial AND NOT has_success",
    "python_without_usable_parse": "has_python AND NOT (has_success OR has_partial)",
    "manifest_eligible": "has_manifest",
    "direct_manifest_observed": "direct_manifest_level > 0",
    "direct_manifest_path_confirmed": "direct_manifest_level = 2",
    "direct_manifest_structural_only": "direct_manifest_level = 1",
    "python_and_manifest_eligible": "(has_success OR has_partial) AND has_manifest",
}
