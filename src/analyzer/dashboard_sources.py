"""File-level views of Python imports and TOML dependencies in the full corpus."""

from collections import Counter
from pathlib import Path
from typing import NamedTuple

import pyarrow.parquet as pq
import streamlit as st
from streamlit.delta_generator import DeltaGenerator

from analyzer.dashboard_data import FileRange, download, rows
from analyzer.dashboard_visuals import (
    Metric,
    display_number,
    metric_cards,
    overview_panels,
    ranking_chart,
    source_toolbar,
)


class _Ranking(NamedTuple):
    column: str
    title: str
    explanation: str
    condition: str = "true"
    detail: str | None = None


_PARSERS = {"ast": "AST", "tree-sitter": "Tree-sitter", "both": "Оба парсера"}
_IMPORT_TYPES = {
    "Все": "true",
    "Статические": "is_static",
    "Динамические": "is_dynamic",
    "TYPE_CHECKING": "is_type_checking",
}
_IMPORTS = {
    "Корневые модули": _Ranking(
        "root_module",
        "Модуль",
        "`import os`, `from os import path, getenv` и `import os.path` в одном файле дают один `os`.",
        "root_module IS NOT NULL",
        "is_relative",
    ),
    "Подмодули": _Ranking(
        "module_path",
        "Путь",
        "Пути с точкой между именами: `os.path` и `.app.models` входят в рейтинг, "
        "а `.models` — нет. Имя символа после `import` в путь не входит.",
        "contains(ltrim(module_path, '.'), '.')",
    ),
    "Стандартная библиотека": _Ranking(
        "root_module",
        "Модуль",
        "Корневые имена абсолютных импортов из списка стандартной библиотеки Python.",
        "resolution = 'stdlib'",
    ),
    "Сторонние пакеты": _Ranking(
        "package",
        "Пакет",
        "Используем только локальный словарь имён, без файлов зависимостей. "
        "Например, `PIL` соответствует `pillow`. Неизвестные и неоднозначные имена исключены.",
        "package IS NOT NULL",
    ),
    "Относительные импорты": _Ranking(
        "module_path",
        "Путь",
        "Сохраняем начальные точки: `from ..core import api` даёт `..core`, "
        "а `from . import x` — `.`. Одинаковые пути могут вести к разным модулям.",
        "is_relative AND module_path IS NOT NULL",
    ),
}
_ALL_FILES = "Все типы файлов"
_MANIFESTS = ("pyproject.toml", "poetry.lock", "uv.lock")
_DEPENDENCY_TYPES = {
    "all": "Все типы",
    "runtime": "Запуск (runtime)",
    "build": "Сборка (build)",
    "development": "Разработка (development)",
    "optional": "Дополнительные (optional)",
}
_LOCK_TYPES = {"resolved": "Зафиксированные (resolved)"}
_ALL_TYPES = _DEPENDENCY_TYPES | _LOCK_TYPES


def _overview(
    directory: Path, source: str, file_range: FileRange
) -> tuple[Counter[str], dict[str, int]]:
    files = rows(
        directory,
        "source_files",
        """SELECT kind, sum(file_count) AS parsed
           FROM report WHERE source = ? AND parse_status IN ('success', 'partial')
           GROUP BY kind""",
        source,
        file_range=file_range,
    )
    parsed = {row["kind"]: row["parsed"] for row in files}
    if source == "Python":
        report = "python_imports"
        query = """SELECT parser AS kind, resolution AS category, sum(file_count) AS entries
                   FROM report WHERE root_module IS NOT NULL GROUP BY 1, 2"""
        kinds = ("ast", "tree-sitter")
        title = "Пары «файл — модуль»"
    else:
        report = "toml_dependencies"
        query = """SELECT manifest_type AS kind, dependency_type AS category, sum(observations) AS entries
                   FROM report GROUP BY 1, 2"""
        kinds = _MANIFESTS
        title = "Записи TOML"

    # Read the large report once for both the cards and the chart.
    entries: Counter[str] = Counter()
    categories: Counter[str] = Counter()
    for row in rows(directory, report, query, file_range=file_range):
        entries[row["kind"]] += row["entries"]
        categories[row["category"]] += row["entries"]

    count = sum(parsed.get(key, 0) for key in kinds)
    total = entries.total()
    cards = [Metric(title, total, f"Файлов: {display_number(count)}")]
    for key in kinds:
        cards.append(
            Metric(
                _PARSERS.get(key, key),
                entries[key],
                f"Файлов: {display_number(parsed.get(key, 0))}",
            )
        )
    if source == "Python":
        average = f"{total / count:.2f}".replace(".", ",") if count else "—"
        cards.append(Metric("Модулей на файл", average, "Оба парсера"))
        parsed["both"] = count
    metric_cards(*cards, source=source)
    return categories, parsed


def _show_ranking(
    directory: Path,
    report: str,
    ranking: _Ranking,
    where: str,
    parameters: tuple,
    header: DeltaGenerator,
    *,
    file_range: FileRange,
    parsed_files: int | None = None,
) -> None:
    with header:
        if parsed_files is not None:
            search, limit, export = source_toolbar(
                "Рейтинг импортов", "Поиск по имени", report
            )
        else:
            prompt = (
                "Поиск по пакету или версии" if ranking.detail else "Поиск по пакету"
            )
            search, limit, export = source_toolbar(
                "Рейтинг зависимостей", prompt, report
            )
    with st.container(key="ranking_guide"):
        st.caption(f":material/info: {ranking.explanation}")

    if parsed_files is not None:
        measure = "file_count"
        unit = "Файлы"
        total = parsed_files
        base = "Разобрано файлов"
        help_text = (
            "Доля файлов с этим импортом среди всех файлов выбранного парсера, "
            "включая файлы без импортов. Один файл может содержать разные модули."
        )
    else:
        measure = "observations"
        unit = "Записи"
        (summary,) = rows(
            directory,
            report,
            f"SELECT sum(observations) AS total FROM report WHERE {where}",
            *parameters,
            file_range=file_range,
        )
        total = summary["total"]
        base = "Записей по фильтрам"
        help_text = (
            "Долю считаем от этого числа. Поиск и размер списка на него не влияют."
        )
    if not total:
        st.info("Нет записей для выбранных условий. Измените фильтры.")
        return
    with st.container(key="source_base", horizontal=True, vertical_alignment="center"):
        st.caption(
            f"{base}: **{display_number(total)}**",
            help=help_text,
        )
        scale = st.radio(
            "Шкала рейтинга",
            ("Количество", "Доля, %"),
            key="source_scale",
            horizontal=True,
            label_visibility="collapsed",
        )
    fields = ranking.column
    if ranking.detail:
        fields += f", {ranking.detail}"
    if search:
        match = f"contains(lower({ranking.column}), lower(?))"
        parameters += (search,)
        if ranking.detail == "version":
            match += " OR contains(lower(version), lower(?))"
            parameters += (search,)
        where += f" AND ({match})"
    # Filter before grouping; sort only the top N, not a window over every path.
    records = rows(
        directory,
        report,
        f"""SELECT {fields}, sum({measure}) AS count FROM report
            WHERE {where} GROUP BY {fields} ORDER BY count DESC, {fields} LIMIT ?""",
        *parameters,
        limit,
        file_range=file_range,
    )
    if not records:
        st.info("Ничего не найдено. Измените фильтры или строку поиска.")
        return
    for row in records:
        label = row[ranking.column]
        if ranking.detail == "version":
            label += f" · {row['version'] or 'нет данных'}"
        elif row.get("is_relative"):
            label += " · отн."
        row["label"] = label
        row["share_pct"] = 100 * row["count"] / total
    with export:
        download(records, f"{report}.csv")
    ranking_chart(records, ranking.title, scale == "Доля, %", files=True, unit=unit)


def show_python(directory: Path, coverage: list[dict], file_range: FileRange) -> None:
    if "file_count" not in pq.read_schema(directory / "python_imports.parquet").names:
        st.info(
            "В этой сводке посчитаны символы, а не файлы. Чтобы обновить подсчёт, "
            "запустите `analyzer aggregate` с конфигурацией этой папки. "
            "Заново разбирать Python не нужно."
        )
        return
    counts, parsed = _overview(directory, "Python", file_range)
    with overview_panels(
        coverage,
        title="Структура импортов",
        help_text=(
            "Считаем пары «файл — корневой модуль» в выбранном диапазоне по обоим парсерам. "
            "Абсолютные и относительные имена различаем. Импорты без корня не входят. "
            "К неопределённым относятся неизвестные и неоднозначные имена."
        ),
        unit="пар",
        groups={
            "Стандартная библиотека": counts["stdlib"],
            "Сторонние пакеты": counts["third_party"],
            "Относительные": counts["relative"],
            "Не определены": counts["unknown"] + counts["ambiguous"],
        },
    ):
        header = st.container()
        with st.container(key="source_filters", horizontal=True):
            parser = st.selectbox(
                "Парсер",
                tuple(_PARSERS),
                format_func=_PARSERS.__getitem__,
                help="AST — основной парсер. При ошибке AST используем Tree-sitter.",
            )
            mode = st.selectbox("Тип импорта", tuple(_IMPORT_TYPES))
            view = st.selectbox("Рейтинг", tuple(_IMPORTS))
        ranking = _IMPORTS[view]
        where = f"{_IMPORT_TYPES[mode]} AND {ranking.condition}"
        parameters = ()
        if parser != "both":
            where += " AND parser = ?"
            parameters = (parser,)
        _show_ranking(
            directory,
            "python_imports",
            ranking,
            where,
            parameters,
            header,
            file_range=file_range,
            parsed_files=parsed.get(parser, 0),
        )
        _python_methodology()


def _python_methodology() -> None:
    with st.expander("Как считаем импорты", icon=":material/info:"):
        st.write(
            "Для каждой строки рейтинга считаем файлы, а не строки кода или символы. "
            "Если файл импортирует `os` и `os.path`, для корня `os` это один файл. "
            "В рейтинге подмодулей отдельно учитываем путь `os.path`. "
            "Для пакета `attrs` имена `attr` и `attrs` в одном файле тоже считаем один раз."
        )
        st.write(
            "Доля — процент всех полностью или частично разобранных файлов выбранного парсера. "
            "В базу входят файлы без импортов. Доли разных модулей нельзя складывать. "
            "Абсолютные и относительные импорты различаем. У `from . import x` нет корня: "
            "смотрите рейтинг относительных путей."
        )
        st.write(
            "Статические импорты — это `import` и `from … import`. Для динамических "
            "ищем вызовы `importlib.import_module` и `__import__` со строковым литералом. "
            "Фильтр `TYPE_CHECKING` выбирает оба вида в ветках для проверки типов. "
            "Файл может попасть в несколько фильтров, но в режиме «Все» учитывается один раз."
        )


def show_toml(directory: Path, coverage: list[dict], file_range: FileRange) -> None:
    counts, _ = _overview(directory, "TOML", file_range)
    with overview_panels(
        coverage,
        title="Типы зависимостей",
        help_text=(
            "Карточки и диаграмма учитывают все типы файлов в выбранном диапазоне. "
            "В pyproject.toml указаны требования проекта, в lock-файлах — выбранные версии."
        ),
        groups={
            "Зафиксированные": counts["resolved"],
            "Запуск": counts["runtime"],
            "Разработка": counts["development"],
            "Дополнительные": counts["optional"],
            "Сборка": counts["build"],
        },
    ):
        header = st.container()
        ranking, where, parameters = _toml_filters()
        _show_ranking(
            directory,
            "toml_dependencies",
            ranking,
            where,
            parameters,
            header,
            file_range=file_range,
        )
        _toml_methodology()


def _toml_filters() -> tuple[_Ranking, str, tuple]:
    with st.container(key="source_filters", horizontal=True):
        manifest = st.selectbox("Тип файла", (_ALL_FILES, *_MANIFESTS))
        if manifest == _ALL_FILES:
            types = _ALL_TYPES
        elif manifest == "pyproject.toml":
            types = _DEPENDENCY_TYPES
        else:
            types = _LOCK_TYPES
        kind = st.selectbox(
            "Тип зависимости",
            tuple(types),
            format_func=types.__getitem__,
            disabled=len(types) == 1,
        )
        view = st.selectbox("Рейтинг", ("Пакеты", "Пакеты и версии"))
    where = "true"
    parameters = ()
    if manifest != _ALL_FILES:
        where = "manifest_type = ?"
        parameters = (manifest,)
    if kind != "all":
        where += " AND dependency_type = ?"
        parameters += (kind,)
    versions = view == "Пакеты и версии"
    if manifest == _ALL_FILES and kind == "all":
        explanation = "Если пакет встречается в `pyproject.toml` и в lock-файле, учитываем обе записи."
    elif kind == "resolved":
        explanation = (
            "В lock-файлах могут быть как прямые, так и транзитивные зависимости."
        )
    else:
        explanation = (
            "В `pyproject.toml` указаны прямые зависимости. Ограничение версии "
            "не показывает, какую версию установили."
        )
    if versions:
        explanation += (
            " «Нет данных» — версия не указана или анализатор её не сохранил."
        )
    ranking = _Ranking(
        "package",
        "Пакет и версия" if versions else "Пакет",
        explanation,
        detail="version" if versions else None,
    )
    return ranking, where, parameters


def _toml_methodology() -> None:
    with st.expander("Как считаем зависимости", icon=":material/info:"):
        st.write(
            "Тип файла определяем по структуре TOML. Учитываем полный и частичный разбор. "
            "В число файлов входят и те, из которых не удалось извлечь зависимости."
        )
        st.write(
            "Считаем записи, а не проекты или файлы. Например, один пакет может быть "
            "нужен и для запуска, и для сборки — это две записи. В рейтинге пакетов "
            "суммируем все версии, а в рейтинге с версиями каждое сохранённое "
            "ограничение или номер версии показываем отдельно."
        )
