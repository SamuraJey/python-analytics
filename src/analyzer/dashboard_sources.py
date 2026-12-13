"""File-level views of Python imports and TOML dependencies in the full corpus."""

from html import escape
from pathlib import Path
from typing import NamedTuple

import streamlit as st

from analyzer.dashboard_data import download, rows
from analyzer.dashboard_visuals import display_number, ranking_chart


class _Ranking(NamedTuple):
    column: str
    title: str
    explanation: str
    condition: str = "true"
    detail: str | None = None


_PARSERS = {"ast": "AST", "tree-sitter": "Tree-sitter", "both": "Оба парсера"}
_IMPORT_TYPES = {
    "Все": "true",
    "Статические": "NOT is_dynamic",
    "Динамические": "is_dynamic",
    "TYPE_CHECKING": "is_type_checking",
}
_IMPORTS = {
    "Корневые модули": _Ranking(
        "root_module",
        "Модуль",
        "В `from os.path import join` корень — `os`. Относительные импорты считаем "
        "отдельно. У `from . import x` корня нет — ищите его в «Относительных импортах».",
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
        "resolution = 'third_party'",
    ),
    "Относительные импорты": _Ranking(
        "module_path",
        "Путь",
        "Сохраняем начальные точки: `from ..core import api` даёт `..core`, "
        "а `from . import x` — `.`. Одинаковые пути могут вести к разным модулям.",
        "is_relative",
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


def _overview(directory: Path, source: str, report: str, column: str) -> None:
    files = rows(
        directory,
        "source_files",
        """SELECT kind, sum(file_count) AS parsed
           FROM report WHERE source = ? AND parse_status IN ('success', 'partial')
           GROUP BY kind""",
        source,
    )
    totals = rows(
        directory,
        report,
        f"SELECT {column} AS kind, sum(observations) AS entries FROM report GROUP BY 1",
    )
    parsed = {row["kind"]: row["parsed"] for row in files}
    entries = {row["kind"]: row["entries"] for row in totals}
    if source == "Python":
        parsed["both"] = parsed.get("ast", 0) + parsed.get("tree-sitter", 0)
        entries["both"] = entries.get("ast", 0) + entries.get("tree-sitter", 0)
        labels = _PARSERS.items()
    else:
        labels = ((kind, kind) for kind in _MANIFESTS)
    cards = "".join(
        f"<div><b>{escape(title)}</b><strong>{display_number(entries.get(kind, 0))}</strong>"
        f"<span>Разобрано файлов: {display_number(parsed.get(kind, 0))}</span></div>"
        for kind, title in labels
    )
    st.html(f'<div class="insights source-summary">{cards}</div>')


def _show_ranking(
    directory: Path,
    report: str,
    ranking: _Ranking,
    where: str,
    *parameters: object,
) -> None:
    with st.container(key="ranking_guide"):
        st.caption(f":material/info: {ranking.explanation}")
    with st.container(
        key="ranking_title", horizontal=True, vertical_alignment="center"
    ):
        prompt = (
            "Поиск по пакету или версии"
            if ranking.detail == "version"
            else "Поиск по имени"
        )
        search = st.text_input(
            prompt,
            placeholder=prompt,
            icon=":material/search:",
            label_visibility="collapsed",
            key=f"{report}_search",
        ).strip()
        limit = st.selectbox(
            "Показать топ",
            (10, 15, 25, 50, 100),
            format_func=lambda n: f"Топ-{n}",
            label_visibility="collapsed",
            width=115,
            key=f"{report}_size",
        )
        export = st.container(width=76)

    # Keep the denominator independent of search and cache it across top sizes.
    (summary,) = rows(
        directory,
        report,
        f"SELECT sum(observations) AS total FROM report WHERE {where}",
        *parameters,
    )
    total = summary["total"]
    if not total:
        st.info("Нет записей для выбранных условий. Измените фильтры.")
        return
    st.caption(
        f"Записей по фильтрам: {display_number(total)}. "
        "Поиск и размер списка не меняют базу расчёта долей."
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
        f"""SELECT {fields}, sum(observations) AS count FROM report
            WHERE {where} GROUP BY {fields} ORDER BY count DESC, {fields} LIMIT ?""",
        *parameters,
        limit,
    )
    if not records:
        st.info("Ничего не найдено. Измените или очистите строку поиска.")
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
    ranking_chart(records, ranking.title, False, files=True, unit="Записи")


def show_python(directory: Path) -> None:
    st.header("Импорты в коде Python", anchor=False)
    st.caption(
        "Число записей об импорте во всём обработанном корпусе, до фильтров. "
        "AST — основной разбор. Tree-sitter восстанавливает фрагменты при ошибке AST."
    )
    _overview(directory, "Python", "python_imports", "parser")
    with st.container(horizontal=True):
        parser = st.selectbox(
            "Парсер", tuple(_PARSERS), format_func=_PARSERS.__getitem__
        )
        mode = st.selectbox("Тип импорта", tuple(_IMPORT_TYPES))
        view = st.selectbox("Рейтинг", tuple(_IMPORTS))
    ranking = _IMPORTS[view]
    where = f"{_IMPORT_TYPES[mode]} AND {ranking.condition}"
    parameters = ()
    if parser != "both":
        where += " AND parser = ?"
        parameters = (parser,)
    _show_ranking(directory, "python_imports", ranking, where, *parameters)
    with st.expander("Как считаем импорты", icon=":material/info:"):
        st.write(
            "Считаем файлы с полным или частичным разбором, даже если импортов нет. "
            "Внутри файла повтор одной записи учитываем один раз: сравниваем путь, "
            "символ, вид импорта, относительность и признак `TYPE_CHECKING`. "
            "Так, `from os import path, getenv` даёт две записи для `os`."
        )
        st.write(
            "Статические импорты — это `import` и `from … import`. Для динамических "
            "ищем вызовы `importlib.import_module` и `__import__` со строковым литералом. "
            "Фильтр `TYPE_CHECKING` выбирает оба вида в ветках для проверки типов. "
            "Код не запускаем: записи не показывают, сколько раз модуль загрузили."
        )


def show_toml(directory: Path) -> None:
    st.header("Зависимости в TOML", anchor=False)
    st.caption(
        "Число записей о зависимостях во всём обработанном корпусе, до фильтров. "
        "В pyproject.toml указаны требования проекта, в lock-файлах — результат подбора версий."
    )
    _overview(directory, "TOML", "toml_dependencies", "manifest_type")
    with st.container(horizontal=True):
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
        explanation = (
            "Суммируем записи из `pyproject.toml`, `poetry.lock` и `uv.lock`. "
            "Если пакет есть и в проекте, и в lock-файле, учитываем обе записи."
        )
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
    _show_ranking(directory, "toml_dependencies", ranking, where, *parameters)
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
