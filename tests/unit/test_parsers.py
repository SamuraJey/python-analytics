from analyzer.parsers import parse_source


def test_python_imports_keep_case_relative_paths_and_type_checking_branches():
    status, parser, imports, manifests = parse_source(
        "Python",
        """
from typing_extensions import TYPE_CHECKING as TC
import PIL.Image, pathlib as pl
import PIL.Image
from .. import models
from .core import *
if TC and enabled:
    from sklearn.model_selection import train_test_split
else:
    import numpy
if not TC:
    import json
else:
    import pandas
""",
    )
    assert (status, parser, manifests) == ("success", "ast", [])
    assert [
        (row["module_path"], row["imported_symbol"], row["is_type_checking"])
        for row in imports
    ] == [
        ("typing_extensions", "TYPE_CHECKING", False),
        ("PIL.Image", None, False),
        ("pathlib", None, False),
        ("..", "models", False),
        (".core", "*", False),
        ("sklearn.model_selection", "train_test_split", True),
        ("numpy", None, False),
        ("json", None, False),
        ("pandas", None, True),
    ]
    assert imports[3]["is_relative"] is True
    assert imports[3]["root_module"] is None
    assert imports[4]["root_module"] == "core"


def test_long_import_identifiers_symbols_and_paths_are_kept_whole():
    root = "r" * 257
    symbol = "s" * 300
    path = ".".join([root, *("p" * 255 for _ in range(8))])
    status, parser, imports, _ = parse_source(
        "Python",
        f"import {path}\nfrom .{path} import {symbol}\n"
        f"from importlib import import_module as load\nload({path!r})\n",
    )
    assert (status, parser) == ("success", "ast")
    assert [
        (row["root_module"], row["module_path"], row["imported_symbol"])
        for row in imports
        if row["root_module"] != "importlib"
    ] == [(root, path, None), (root, "." + path, symbol), (root, path, None)]


def test_dynamic_imports_use_literal_arguments_and_resolved_aliases():
    _, _, imports, _ = parse_source(
        "Python",
        """
import importlib as il
importlib.import_module('not_bound')
import importlib
importlib.import_module('bound_module')
from importlib import import_module as direct
direct('bound_function')
def shadowed_later():
    importlib.import_module('unbound_local')
    importlib = replacement
consume(lambda direct: direct('shadowed_lambda'))
[direct('shadowed_comprehension') for direct in functions]
direct('still_bound')
importlib = replacement
importlib.import_module('shadowed_module')
from builtins import __import__ as builtin_import
load = il.import_module
load('requests.sessions')
il.import_module(name='.utils', package='parent')
builtin_import('submodule', level=2)
__import__('json')
__import__('unsafe://user:private@host')
__import__('untrusted\u0020text')
__import__(module_name)
def fake(il):
    il.import_module('not_real')
il = something_else
il.import_module('also_not_real')
""",
    )
    dynamic = [row for row in imports if row["is_dynamic"]]
    assert [
        (row["root_module"], row["module_path"], row["is_relative"]) for row in dynamic
    ] == [
        ("bound_module", "bound_module", False),
        ("bound_function", "bound_function", False),
        ("still_bound", "still_bound", False),
        ("requests", "requests.sessions", False),
        ("utils", ".utils", True),
        ("submodule", "..submodule", True),
        ("json", "json", False),
    ]
    assert all(row["import_kind"] == "dynamic" for row in dynamic)


def test_function_bodies_skip_class_aliases_but_defaults_and_decorators_use_them():
    _, _, imports, _ = parse_source(
        "Python",
        """
from importlib import import_module as load

def outer():
    from importlib import import_module as closure_load

    class Example:
        load = replacement
        from importlib import import_module as class_load

        @class_load('decorator')
        async def method(self, value=class_load('default')):
            load('module_binding')
            closure_load('closure_binding')
            class_load('ignored_class_binding')

            def nested():
                closure_load('nested_binding')
            return nested

        class Nested:
            class_load('ignored_outer_class_binding')
            closure_load('nested_class_binding')
""",
    )
    assert [row["module_path"] for row in imports if row["is_dynamic"]] == [
        "decorator",
        "default",
        "module_binding",
        "closure_binding",
        "nested_binding",
        "nested_class_binding",
    ]


def test_dynamic_import_accepts_signed_integer_levels_without_evaluation():
    _, _, imports, _ = parse_source(
        "Python",
        """
__import__('positive', level=+2)
__import__('zero', None, None, (), -0)
__import__('invalid_negative', level=-1)
__import__('invalid_boolean', level=+True)
__import__('invalid_expression', level=1 + 1)
__import__('invalid_large', level=+2049)
""",
    )
    assert [(row["module_path"], row["is_relative"]) for row in imports] == [
        ("..positive", True),
        ("zero", False),
    ]


def test_tree_sitter_salvages_imports_and_skips_non_code():
    status, parser, imports, _ = parse_source(
        "Python",
        """
from typing import TYPE_CHECKING as TC
from importlib import import_module as load
if TC:
    import typing_only
    load('typing_dynamic')
# import comment_only
broken = )
import after_error
""",
    )
    assert (status, parser) == ("partial", "tree-sitter")
    assert [(row["root_module"], row["is_type_checking"]) for row in imports] == [
        ("typing", False),
        ("importlib", False),
        ("typing_only", True),
        ("typing_dynamic", True),
        ("after_error", False),
    ]
    assert parse_source("Python", ")") == ("error", "tree-sitter", [], [])


def test_setup_static_names_and_kwargs_do_not_evaluate_expressions():
    status, _, _, manifests = parse_source(
        "Python",
        """
from setuptools import setup as configure
base = ['Django>=4', 'local-wheel @ https://user:secret@example.test/private.whl']
extras = {'tests': ['pytest~=8.0', load_external('private')], 'cli': ('Click',)}
kwargs = {'install_requires': base + ['certifi'], 'extras_require': extras}
configure(**kwargs)
""",
    )
    assert status == "success"
    (manifest,) = manifests
    assert (manifest["manifest_type"], manifest["parse_status"]) == (
        "setup.py",
        "partial",
    )
    assert [
        (row["package"], row["version"], row["dependency_type"], row["is_direct"])
        for row in manifest["dependencies"]
    ] == [
        ("django", ">=4", "runtime", True),
        ("local-wheel", None, "runtime", True),
        ("certifi", None, "runtime", True),
        ("pytest", "~=8.0", "optional", True),
        ("click", None, "optional", True),
    ]
    assert "private" not in repr(manifests) and "secret" not in repr(manifests)


def test_setup_requires_extracts_build_dependencies_without_hiding_unknowns():
    status, _, _, manifests = parse_source(
        "Python",
        """
from setuptools import setup
kwargs = {'setup_requires': ['Cython>=3', discover()]}
setup(setup_requires=['wheel'])
setup(**kwargs)
""",
    )
    assert status == "success"
    (manifest,) = manifests
    assert manifest["parse_status"] == "partial"
    assert [
        (row["package"], row["dependency_type"], row["source_type"], row["is_direct"])
        for row in manifest["dependencies"]
    ] == [
        ("wheel", "build", "setup_requires", True),
        ("cython", "build", "setup_requires", True),
    ]


def test_setup_does_not_treat_mutated_assignments_as_static():
    _, _, _, manifests = parse_source(
        "Python",
        """
from distutils.core import setup
requirements = ['old_dependency']
alias = requirements
alias.clear()
setup(install_requires=requirements)
""",
    )
    assert manifests == [
        {
            "manifest_type": "setup.py",
            "manifest_identity": "structural",
            "parse_status": "partial",
            "dependencies": [],
        }
    ]


def test_pathless_project_requires_packaging_evidence():
    assert parse_source("TOML", '[project]\nname = "unrelated"\nversion = "1"') == (
        "success",
        "tomllib",
        [],
        [],
    )


def test_structural_empty_manifests_are_successful():
    for language, source, parser, kind in (
        ("TOML", "[project]\ndependencies = []", "tomllib", "pyproject.toml"),
        ("TOML", "[dependency-groups]", "tomllib", "pyproject.toml"),
        ("INI", "[options]\ninstall_requires =", "configparser", "setup.cfg"),
        ("INI", "[options.extras_require]", "configparser", "setup.cfg"),
        ("Python", "from setuptools import setup\nsetup()", "ast", "setup.py"),
    ):
        status, actual_parser, _, manifests = parse_source(language, source)
        assert (status, actual_parser, manifests) == (
            "success",
            parser,
            [
                {
                    "manifest_type": kind,
                    "manifest_identity": "structural",
                    "parse_status": "success",
                    "dependencies": [],
                }
            ],
        )


def test_pyproject_dependency_sources_and_redaction():
    status, _, _, manifests = parse_source(
        "TOML",
        """
[project]
dependencies = ['Requests[security]>=2; python_version > "3.10"', 'urlpkg @ git+https://private:secret@example.test/secret.git', 'unsafe===secret']
[project.optional-dependencies]
cli = ['Rich']
[dependency-groups]
check = [{include-group = 'Test_Suite'}, 'ruff']
Test-Suite = ['pytest']
[tool.poetry.dependencies]
python = '^3.11'
Flask = '^3.0'
poetry_git = {git = 'https://private:secret@example.test/secret.git', rev = 'secret', optional = true}
[tool.poetry.dev-dependencies]
legacy = '~2.1'
[tool.poetry.group.docs.dependencies]
sphinx = '>=3,<9'
[build-system]
requires = ['hatchling']
""",
    )
    assert status == "partial"
    (manifest,) = manifests
    assert manifest["manifest_type"] == "pyproject.toml"
    assert {
        row["package"]: (row["dependency_type"], row["version"])
        for row in manifest["dependencies"]
    } == {
        "requests": ("runtime", ">=2"),
        "urlpkg": ("runtime", None),
        "unsafe": ("runtime", None),
        "rich": ("optional", None),
        "ruff": ("development", None),
        "pytest": ("development", None),
        "flask": ("runtime", "^3.0"),
        "poetry-git": ("optional", None),
        "legacy": ("development", "~2.1"),
        "sphinx": ("development", ">=3,<9"),
        "hatchling": ("build", None),
    }
    assert "secret" not in repr(manifests)


def test_dependency_group_cycles_and_dynamic_metadata_are_partial():
    status, _, _, manifests = parse_source(
        "TOML",
        """
[project]
dynamic = ['dependencies']
[dependency-groups]
a = [{include-group = 'b'}, 'keep']
b = [{include-group = 'a'}, {include-group = 'missing'}]
""",
    )
    assert status == "partial"
    assert [row["package"] for row in manifests[0]["dependencies"]] == ["keep"]


def test_locks_are_structural_and_do_not_infer_direct_dependencies():
    for kind, metadata in (
        ("uv.lock", 'version = 1\nrequires-python = ">=3.10"\n'),
        ("poetry.lock", '[metadata]\nlock-version = "2.1"\n'),
    ):
        status, _, _, manifests = parse_source(
            "TOML",
            metadata
            + """
[[package]]
name = "Foo_Bar"
version = "1.0+private"
source = {url = "https://private:secret@example.test/secret"}
""",
        )
        assert status == "success"
        assert manifests == [
            {
                "manifest_type": kind,
                "manifest_identity": "structural",
                "parse_status": "success",
                "dependencies": [
                    {
                        "package": "foo-bar",
                        "version": "1.0",
                        "dependency_type": "resolved",
                        "is_direct": None,
                        "source_type": kind,
                    }
                ],
            }
        ]
    assert parse_source("TOML", '[[package]]\nname = "not-a-lock"') == (
        "success",
        "tomllib",
        [],
        [],
    )


def test_setup_cfg_reads_markers_and_does_not_follow_file_directives():
    status, _, _, manifests = parse_source(
        "INI",
        """
[options]
install_requires =
    requests >= 2; python_version >= "3.10"
    widget @ https://u:secret@example.test/a%20b.whl
[options.extras_require]
test =
    pytest
    file: secret.txt
""",
    )
    assert status == "partial"
    (manifest,) = manifests
    assert manifest["manifest_type"] == "setup.cfg"
    assert [
        (r["package"], r["version"], r["dependency_type"])
        for r in manifest["dependencies"]
    ] == [
        ("requests", ">=2", "runtime"),
        ("widget", None, "runtime"),
        ("pytest", None, "optional"),
    ]
    assert "secret" not in repr(manifests)
    assert parse_source("INI", "[unrelated]\nkey=value") == (
        "success",
        "configparser",
        [],
        [],
    )


def test_invalid_manifest_syntax_reports_status_only():
    for language, source in (("TOML", "[broken secret"), ("INI", "broken secret")):
        status, _, imports, manifests = parse_source(language, source)
        assert (status, imports, manifests) == (
            "error",
            [],
            [
                {
                    "manifest_type": "unknown",
                    "manifest_identity": None,
                    "parse_status": "error",
                    "dependencies": [],
                }
            ],
        )
