import argparse
import json
from pathlib import Path
from typing import NamedTuple

import pyarrow.parquet as pq
import streamlit as st

from analyzer.analytics.generation import diagnostic_directory, report_directory
from analyzer.analytics.queries import (
    CORE_REPORTS,
    PYTHON_FILE_COVERAGE,
    PYTHON_FILE_RANKINGS,
)
from analyzer.dashboard_compare import show_comparison
from analyzer.dashboard_data import FileRange, download, report_roots, rows
from analyzer.dashboard_sources import show_python, show_toml
from analyzer.dashboard_visuals import (
    BRAND,
    Metric,
    display_number,
    insight_cards,
    metric_cards,
    overview_panels,
    package_comparison,
    ranking_chart,
    shard_progress,
)


class Ranking(NamedTuple):
    report: str
    label: str
    explanation: str
    filter_column: str | None = None
    short_title: str | None = None


RANKINGS = {
    "Необработанные имена импортов": Ranking(
        "top_modules",
        "root_module",
        "Берём первую часть пути из кода. В `from PIL import Image` это `PIL`, а не `pillow`. "
        "Учитываем также локальные модули и стандартную библиотеку.",
        "is_relative",
        "Имена импортов",
    ),
    "Стандартная библиотека": Ranking(
        "top_stdlib",
        "root_module",
        "Абсолютные импорты модулей из списка стандартной библиотеки Python. "
        "Например, `import os` попадает сюда, а `import numpy` — нет.",
    ),
    "Все сторонние пакеты": Ranking(
        "top_third_party",
        "package",
        "Объединяем импорты по названиям сторонних пакетов. Так, `from PIL import Image` "
        "даёт `pillow`. Пакет определяем по словарю имён или списку зависимостей проекта.",
    ),
    "Сторонние: эвристическое сопоставление": Ranking(
        "top_third_party_heuristic",
        "package",
        "Определяем пакет только по словарю имён: `sklearn` указывает на `scikit-learn`. "
        "В том же репозитории анализатор не нашёл прямую зависимость.",
        short_title="Сторонние · эвристика",
    ),
    "Сторонние: структурно найденная декларация": Ranking(
        "top_third_party_declared",
        "package",
        "В репозитории есть импорт и прямая зависимость. Анализатор распознал файл зависимостей "
        "по содержимому, но не подтвердил его по пути.",
        short_title="Сторонние · по декларации",
    ),
    "Сторонние: декларация подтверждена путём": Ranking(
        "top_third_party_confirmed",
        "package",
        "В репозитории есть импорт и прямая зависимость. Путь подтверждает тип файла зависимостей, "
        "например `pyproject.toml`. Без путей этот отчёт пуст.",
        short_title="Сторонние · по пути файла",
    ),
    "Подмодули": Ranking(
        "top_submodules",
        "module_path",
        "Полные пути с точкой между модулями. Например, `from os.path import join` "
        "попадёт сюда как `os.path`, а в «Имена импортов» — как `os`.",
        "is_relative",
    ),
    "Импортируемые символы": Ranking(
        "module_symbols",
        "module_path || ' : ' || imported_symbol",
        "Что именно импортируют из модуля. Например, `from pathlib import Path` "
        "даёт пару `pathlib : Path`. Обычный `import pathlib` сюда не входит.",
        "is_relative",
    ),
    "Объявленные зависимости": Ranking(
        "top_declared",
        "package || ' · ' || dependency_type || CASE WHEN is_direct IS TRUE THEN ' (прямая)' WHEN is_direct IS FALSE THEN ' (непрямая)' ELSE '' END",
        "Пакеты из файлов зависимостей, даже если в коде нет импорта. "
        "Прямые и непрямые зависимости показаны отдельно. `runtime` — для запуска, `build` — для сборки.",
        "dependency_type",
        "Зависимости",
    ),
}


def _ranking_title(kind: str) -> str:
    return RANKINGS[kind].short_title or kind


COLUMNS = {
    "label": "Название",
    "repository_count": "Репозитории",
    "eligible_repository_count": "База расчёта",
    "share_pct": st.column_config.NumberColumn("Доля, %", format="%.2f"),
    "count": "Количество",
    "package": "Пакет",
    "package_a": "Первый пакет",
    "package_b": "Второй пакет",
    "root_module": "Модуль",
    "status": "Статус",
    "dependency_type": "Тип зависимости",
    "manifest_identity": "Манифест",
    "evidence": "Основание",
    "subject": "Источник",
    "shards": "Шарды",
    "input_rows": "Входные строки",
    "failed_rows": "Ошибки и пропуски",
    "classification": "Класс",
    "observations": "Наблюдения",
    "language": "Язык",
    "available_shards": "Доступно шардов",
    "completed_shards": "Обработано шардов",
    "previous_shards": "Шардов до",
    "current_shards": "Шардов после",
    "shared_packages": "Общие пакеты",
    "spearman": st.column_config.NumberColumn("Спирмен", format="%.4f"),
    "p50": "Медиана",
    "p90": "90-й перцентиль",
    "p99": "99-й перцентиль",
    "p999": "99,9-й перцентиль",
    "maximum": "Максимум",
    "scenario": "Сценарий",
    "max_fanout": "Репозиториев на файл",
    "position": "Место",
    "eligible_baseline": "База до фильтра",
    "eligible_filtered": "База после фильтра",
    "repos": "Репозитории",
    "size_bytes": "Байт",
    "parse_status": "Разбор",
    "content_id": "ID файла",
}

STATUSES = {
    "PENDING": "В очереди",
    "DOWNLOADING": "Загрузка",
    "DOWNLOADED": "Загружено",
    "PROCESSING": "Обработка",
    "COMMITTING": "Сохранение",
    "COMPLETED": "Обработано",
    "FAILED": "Ошибка",
    "ambiguous": "Неоднозначное сопоставление",
    "direct_manifest_unobserved": "Прямой манифест не наблюдался",
    "direct_not_observed_structural": "Не найдена в структурно распознанном манифесте",
    "direct_not_observed": "Прямая декларация не найдена",
    "error": "Ошибка разбора",
    "import_ambiguous": "Импорт сопоставлен неоднозначно",
    "import_not_observed": "Импорт не найден",
    "mapping_unknown": "Соответствие пакета не известно",
    "matched_direct": "Совпадает с декларацией из структуры файла",
    "matched_path_confirmed": "Декларация в подтверждённом по пути манифесте",
    "matched_import": "Импорт найден",
    "partial": "Частичный разбор",
    "python_incomplete": "Неполный разбор Python",
    "python_partial_only": "Только частичный Python-разбор",
    "python_unobserved": "Нет пригодного Python-разбора",
    "resolved_only": "Только в lock-файле",
    "success": "Полный разбор",
    "timeout": "Превышено время разбора",
    "too_large": "Файл превышает лимит размера",
    "unknown": "Неизвестный модуль",
    "worker_error": "Сбой процесса разбора файла",
}


_EVIDENCE = {
    "alias_direct": "Имя и декларация",
    "offline_alias": "Словарь имён",
    "declared_name": "Имя из декларации",
    "offline_alias_collision": "Несколько пакетов",
    "resolved_import": "Сопоставленный импорт",
    "path_confirmed": "По пути",
    "structural": "По структуре",
}


def _table(records: list[dict]) -> None:
    st.dataframe(
        records,
        column_config=COLUMNS,
        placeholder="—",
        hide_index=True,
        width="stretch",
    )


def data_table(records: list[dict], filename: str) -> None:
    _table(records)
    download(records, filename)


def bar_chart(records: list[dict], field: str, title: str, tooltip: list[dict]) -> None:
    st.vega_lite_chart(
        records,
        {
            "mark": {"type": "bar", "cornerRadiusEnd": 5, "size": 18},
            "height": {"step": 34},
            "encoding": {
                "x": {"field": field, "type": "quantitative", "title": title},
                "y": {
                    "field": "label",
                    "type": "nominal",
                    "sort": "-x",
                    "title": None,
                    "axis": {"labelLimit": 270, "labelPadding": 10},
                },
                "tooltip": [
                    {"field": "label", "type": "nominal", "title": "Название"},
                    *tooltip,
                ],
            },
        },
        width="stretch",
    )


def count_tooltip(field: str = "repository_count", title: str = "Репозитории") -> dict:
    return {"field": field, "type": "quantitative", "title": title, "format": ",d"}


def _clear_file_range() -> None:
    st.session_state["min_python_files"] = None
    st.session_state["max_python_files"] = None


def _file_range() -> FileRange:
    st.markdown("**Python-файлов в репозитории**")
    st.caption(
        "Границы включаются. Оставьте поле пустым, чтобы не задавать границу. "
        "Считаются уникальные файлы, в том числе без импортов и с ошибками разбора."
    )
    start, end = st.columns(2)
    lower = start.number_input(
        "От", min_value=0, value=None, step=1, key="min_python_files"
    )
    upper = end.number_input(
        "До", min_value=0, value=None, step=1, key="max_python_files"
    )
    if lower is not None or upper is not None:
        st.button("Сбросить диапазон", on_click=_clear_file_range)
    return FileRange(lower, upper)


def _home_range(directory: Path) -> FileRange:
    lower = st.session_state.get("min_python_files")
    upper = st.session_state.get("max_python_files")
    if lower is not None and upper is not None:
        label = f"{lower}–{upper}"
    elif lower is not None:
        label = f"от {lower}"
    elif upper is not None:
        label = f"до {upper}"
    else:
        label = "все"
    with (
        st.container(key="home_range", width="content"),
        st.popover(f"Python-файлы: {label}", icon=":material/tune:"),
    ):
        if (
            "python_file_counts"
            not in pq.read_schema(directory / "source_files.parquet").names
        ):
            st.info("Для диапазона обновите Core: `analyzer aggregate --mode core`.")
            return FileRange()
        bounds = _file_range()
        st.caption(
            "Для общего файла достаточно одного подходящего репозитория. "
            "Сам файл учитывается один раз. Репозиторий без Python-файлов имеет размер 0."
        )
        return bounds


def _keep_ranking() -> None:
    # Save once when leaving the ranking; Streamlit discards hidden widget keys.
    state = st.session_state
    if "min_python_files" in state:
        state.saved_range = FileRange(state.min_python_files, state.max_python_files)
    elif state.navigation in ("Главная", "Рейтинги") and "saved_range" in state:
        state.min_python_files, state.max_python_files = state.pop("saved_range")
    if state.navigation == "Рейтинги":
        state.update(state.pop("saved_ranking", {}))
    elif "ranking_kind" in state:
        keys = (
            "ranking_kind",
            "ranking_search",
            "ranking_size",
            "scale",
            "import_mode",
            "dependency_type",
        )
        state.saved_ranking = {key: state[key] for key in keys if key in state}


def _reset_ranking() -> None:
    _clear_file_range()
    st.session_state.update(
        ranking_kind=next(iter(RANKINGS)),
        ranking_search="",
        ranking_size=15,
        import_mode="Абсолютные",
        dependency_type="Все",
    )


def show_ranking(directory: Path, extended: Path | None = None) -> None:
    with st.container(
        key="ranking_title", horizontal=True, vertical_alignment="center"
    ):
        title = st.empty()
        scale = st.radio(
            "Шкала рейтинга",
            ("Количество", "Доля, %"),
            key="scale",
            horizontal=True,
            label_visibility="collapsed",
        )
        export_slot = st.container(width=76)
    choices = tuple(
        label
        for label, item in RANKINGS.items()
        if item.report != "module_symbols" or extended is not None
    )
    with st.container(key="filters", horizontal=True, vertical_alignment="center"):
        kind = st.selectbox(
            "Отчёт",
            choices,
            format_func=_ranking_title,
            key="ranking_kind",
            label_visibility="collapsed",
        )
        search = st.text_input(
            "Поиск по имени",
            placeholder="Поиск по имени",
            icon=":material/search:",
            key="ranking_search",
            label_visibility="collapsed",
        ).strip()
        st.session_state.setdefault("ranking_size", 15)
        limit = st.selectbox(
            "Показать топ",
            range(5, 101, 5),
            format_func=lambda n: f"Топ-{n}",
            key="ranking_size",
            label_visibility="collapsed",
        )
        filters_panel = st.popover("Фильтры", icon=":material/tune:")
    ranking = RANKINGS[kind]
    report, label, filter_column = ranking.report, ranking.label, ranking.filter_column
    with st.container(key="ranking_guide"):
        st.caption(f":material/info: **{_ranking_title(kind)}.** {ranking.explanation}")
    item = "Модуль"
    if report == "module_symbols" and extended is not None:
        directory = extended
        item = "Символ"
    elif report == "top_declared":
        item = "Зависимость"
    elif label == "package":
        item = "Пакет"
    title.subheader(
        {
            "Зависимость": "Рейтинг зависимостей",
            "Пакет": "Рейтинг пакетов",
            "Символ": "Рейтинг символов",
        }.get(item, "Рейтинг импортов"),
        anchor=False,
    )
    with filters_panel:
        if filter_column == "is_relative":
            mode = st.radio(
                "Тип импорта",
                ("Абсолютные", "Относительные", "Все"),
                key="import_mode",
            )
        if report == "module_symbols":
            st.caption("Для символов нет разбивки по числу Python-файлов.")
        file_range = FileRange()
        if report in PYTHON_FILE_RANKINGS:
            if (directory / f"{PYTHON_FILE_COVERAGE}.parquet").is_file():
                file_range = _file_range()
            else:
                st.caption(
                    "Для диапазона обновите Core: `analyzer aggregate --mode core`."
                )
    lower, upper = file_range
    if lower is not None and upper is not None and lower > upper:
        filters_panel.error("Значение «От» должно быть не больше значения «До».")
        st.info("Исправьте диапазон в фильтрах, чтобы увидеть рейтинг.")
        return
    condition, bound_args = file_range.predicate()
    source = report
    range_filter = ""
    rank_query = "SELECT * FROM report"
    rank_args: tuple = ()
    if condition:
        range_filter = f"WHERE {condition}"
        spec = CORE_REPORTS[report]
        (population,) = rows(
            directory,
            PYTHON_FILE_COVERAGE,
            f"""SELECT coalesce(sum({spec.denominator}), 0) AS baseline,
                       coalesce(sum({spec.denominator}) FILTER (WHERE {condition}), 0) AS eligible
                FROM report""",
            *bound_args,
        )
        eligible = population["eligible"]
        filters_panel.caption(
            f"В знаменателе после фильтра: {display_number(eligible)}; "
            f"исключено: {display_number(population['baseline'] - eligible)}."
        )
        source = PYTHON_FILE_RANKINGS[report]
        rank_query = f"""
            SELECT {spec.dimensions}, sum(repository_count)::BIGINT AS repository_count,
                   ?::BIGINT AS eligible_repository_count
            FROM report {range_filter} GROUP BY {spec.dimensions}
        """
        rank_args = (eligible, *bound_args)
    filters = []
    args: list[object] = []
    summary = []
    if search:
        filters.append("contains(lower(label), lower(?))")
        args.append(search)
    filter_projection = f", {filter_column}" if filter_column else ""
    if filter_column == "is_relative":
        summary.append(f"{mode} импорты")
        if mode != "Все":
            filters.append("is_relative = ?")
            args.append(mode == "Относительные")
        label = f"({label}) || CASE WHEN is_relative THEN ' · отн.' ELSE '' END"
    elif filter_column == "dependency_type":
        options = rows(
            directory,
            source,
            f"SELECT DISTINCT dependency_type FROM report {range_filter} ORDER BY 1",
            *bound_args,
        )
        types = [row["dependency_type"] for row in options]
        with filters_panel:
            chosen = st.selectbox(
                "Тип зависимости", ("Все", *types), key="dependency_type"
            )
        if chosen != "Все":
            summary.append(f"Тип: {chosen}")
            filters.append("dependency_type = ?")
            args.append(chosen)
    if condition:
        summary.append(f"Файлов: {lower or 0}–{upper if upper is not None else '∞'}")
    with filters_panel:
        st.button(
            "Сбросить фильтры", icon=":material/restart_alt:", on_click=_reset_ranking
        )
    show_share = scale == "Доля, %"
    # Every row has the same denominator. Switching scales needs no new query.
    where = "WHERE " + " AND ".join(filters) if filters else ""
    args.append(limit)
    records = rows(
        directory,
        source,
        f"""SELECT label, repository_count, eligible_repository_count, share_pct
            FROM (
                SELECT {label} AS label, repository_count, eligible_repository_count,
                       100.0 * repository_count / nullif(eligible_repository_count, 0) AS share_pct
                       {filter_projection}
                FROM ({rank_query})
            ) {where}
            ORDER BY repository_count DESC, label LIMIT ?""",
        *rank_args,
        *args,
    )
    if not records:
        if report == "top_third_party_confirmed" and not (search or condition):
            st.info("В этом наборе нет деклараций с подтверждённым путём к файлу.")
        else:
            st.info("Ничего не найдено. Измените запрос или условия отбора.")
        st.button("Сбросить фильтры", key="clear_empty", on_click=_reset_ranking)
        return
    suffix = (
        f"-python-files-{lower if lower is not None else 'any'}-{upper if upper is not None else 'any'}"
        if condition
        else ""
    )
    with export_slot:
        download(records, f"{report}{suffix}.csv")
    base = display_number(records[0]["eligible_repository_count"])
    population_label = (
        "с манифестом" if report == "top_declared" else "с разбором Python"
    )
    summary.append(f"Репозитории {population_label}: {base}")
    st.caption("  ·  ".join(summary))
    ranking_chart(records, item, show_share)
    with st.expander("Таблица данных", icon=":material/table_view:"):
        _table(records)
    with st.expander("Как выбрать отчёт и читать рейтинг", icon=":material/info:"):
        st.write(
            "Доля — процент репозиториев из указанной базы. Один репозиторий может "
            "содержать несколько импортов, поэтому доли нельзя складывать. Поиск не меняет базу."
        )
        st.write(
            "В режиме «Количество» длина полосы показана относительно лидера, "
            "в режиме «Доля, %» — относительно всей базы."
        )
        st.markdown("**Чем отличаются отчёты**")
        st.write(
            "Декларация — запись о зависимости в файле проекта. Например, автор может "
            "указать `pillow` в `pyproject.toml`, а в коде импортировать `PIL`. "
            "Прямую зависимость выбирает сам проект, непрямую требует другая зависимость."
        )
        for choice in choices:
            st.markdown(f"**{_ranking_title(choice)}.** {RANKINGS[choice].explanation}")
        st.write(
            "Для каждой пары «репозиторий — пакет» учитывается только самое надёжное "
            "сопоставление: по пути, затем по декларации, затем по словарю. "
            "Записи о сборке и lock-файлы не подтверждают прямую зависимость. "
            "Наличие импорта не доказывает, что код выполнялся."
        )


def show_pairs(directory: Path, core: Path) -> None:
    st.header("Совместные импорты", anchor=False)
    limit = st.slider("Сколько популярных пакетов сравнить", 5, 30, 12, width=420)
    packages = [
        row["package"]
        for row in rows(
            core,
            "top_third_party",
            "SELECT package FROM report ORDER BY repository_count DESC, package LIMIT ?",
            limit,
        )
    ]
    pairs = rows(
        directory,
        "package_cooccurrence",
        """SELECT package_a, package_b, repository_count FROM report
           WHERE list_contains(?, package_a) AND list_contains(?, package_b)
           ORDER BY repository_count DESC, package_a, package_b""",
        packages,
        packages,
    )
    st.caption(
        "Чем темнее ячейка, тем больше репозиториев используют оба пакета. "
        "Карта симметрична. На диагонали и для пар без наблюдений ячейки пусты."
    )
    if not pairs:
        st.info("В выбранном наборе нет наблюдаемых пар.")
        return
    st.vega_lite_chart(
        [
            {**row, "package_a": a, "package_b": b}
            for row in pairs
            for a, b in (
                (row["package_a"], row["package_b"]),
                (row["package_b"], row["package_a"]),
            )
        ],
        {
            "height": {"step": 34 if limit <= 15 else 24},
            "mark": {"type": "rect", "cornerRadius": 4, "stroke": "white"},
            "encoding": {
                "x": {
                    "field": "package_a",
                    "type": "nominal",
                    "scale": {"domain": packages},
                    "axis": {"orient": "top", "labelOverlap": False},
                    "title": None,
                },
                "y": {
                    "field": "package_b",
                    "type": "nominal",
                    "scale": {"domain": packages},
                    "axis": {"labelOverlap": False},
                    "title": None,
                },
                "color": {
                    "field": "repository_count",
                    "type": "quantitative",
                    "title": "Репозитории",
                    "scale": {"range": ["#e6edfe", "#315fe8"]},
                    "legend": {"orient": "bottom"},
                },
                "tooltip": [
                    {"field": "package_a", "title": "Пакет"},
                    {"field": "package_b", "title": "Вместе с"},
                    count_tooltip(),
                ],
            },
        },
        width="stretch",
    )
    data_table(pairs, "package_cooccurrence.csv")


def show_mismatches(directory: Path) -> None:
    st.header("Импорты и декларации", anchor=False)
    st.caption(
        "Отсутствие в отчёте не доказывает, что проект не использует или не объявляет пакет."
    )
    direction = st.radio(
        "Сравнение",
        ("import", "declaration"),
        horizontal=True,
        key="direction",
        label_visibility="collapsed",
        format_func={
            "import": "От импорта к декларации",
            "declaration": "От декларации к импорту",
        }.__getitem__,
    )
    left, right = st.columns(2)
    search = left.text_input(
        "Пакет или модуль", icon=":material/search:", placeholder="Например, numpy"
    ).strip()
    options = rows(
        directory,
        "dependency_mismatch",
        "SELECT DISTINCT status FROM report WHERE direction = ? ORDER BY 1",
        direction,
    )
    choice = right.selectbox(
        "Статус",
        ("Все", *(row["status"] for row in options)),
        format_func=lambda value: STATUSES.get(value, value),
    )
    records = rows(
        directory,
        "dependency_mismatch",
        """SELECT root_module, package, status, dependency_type, manifest_identity, evidence, repository_count
           FROM report WHERE direction = ? AND (? = 'Все' OR status = ?)
             AND contains(lower(coalesce(root_module, '') || ' ' || coalesce(package, '')), lower(?))
           ORDER BY repository_count DESC, status, root_module, package, dependency_type, manifest_identity, evidence LIMIT 100""",
        direction,
        choice,
        choice,
        search,
    )
    if records:
        st.caption(
            "До 100 строк по фильтрам. Один репозиторий может попасть в несколько строк, поэтому их нельзя складывать."
        )
        # The two directions have different dimensions. Keep raw values in CSV.
        fields = [
            field
            for field in records[0]
            if any(row[field] is not None for row in records)
        ]
        translations = {
            "status": STATUSES,
            "manifest_identity": _EVIDENCE,
            "evidence": _EVIDENCE,
        }
        _table(
            [
                {
                    field: translations[field].get(row[field], row[field])
                    if field in translations
                    else row[field]
                    for field in fields
                }
                for row in records
            ]
        )
        download(records, "dependency_mismatch.csv")
    else:
        st.info("Нет строк по выбранным фильтрам.")


def show_coverage(coverage: list[dict]) -> None:
    st.header("Покрытие и качество разбора", anchor=False)
    st.caption(
        "Шарды и файлы учитываются по всему корпусу, даже для выборки репозиториев."
    )
    left, right = st.columns([1, 2.2], gap="medium")
    with left:
        st.subheader("Обработано шардов", anchor=False)
        shard_progress(coverage)
    with right:
        st.subheader("Статусы файлов", anchor=False)
        kind = st.radio(
            "Источник",
            ("Python", "Манифесты"),
            horizontal=True,
            label_visibility="collapsed",
            key="file_source",
        )
        section = "python_parse" if kind == "Python" else "manifest_parse"
        records = []
        for row in coverage:
            if row["section"] == section:
                status = STATUSES.get(row["status"], row["status"])
                records.append(
                    {"label": f"{row['subject']} · {status}", "count": row["count"]}
                )
        if records:
            total = sum(row["count"] for row in records)
            for row in records:
                row["share_pct"] = 100 * row["count"] / total
            records.sort(key=lambda row: row["count"], reverse=True)
            ranking_chart(records, "Статус", share=True, files=True)
            download(records, f"{section}.csv")
        else:
            st.info("Нет результатов разбора для выбранного источника.")
    st.subheader("Зарегистрированные шарды", anchor=False)
    shards = {}
    for row in coverage:
        if row["section"] == "shards":
            language, status = row["subject"], row["status"]
            group = shards.setdefault(
                (language, status),
                {"subject": language, "status": STATUSES.get(status, status)},
            )
            group[row["metric"]] = row["count"]
    _table(list(shards.values()))


def show_diagnostics(directory: Path) -> None:
    st.header("Диагностика данных", anchor=False)
    if not (directory / "quantiles.parquet").is_file():
        st.info(
            "Запустите `analyzer audit` для обработанных шардов. Эта страница не скачивает исходники и не считает аудит при открытии."
        )
        return
    coverage = rows(
        directory, "dataset_coverage", "SELECT * FROM report ORDER BY language"
    )
    with st.expander("Покрытие исходных данных", icon=":material/database:"):
        _table(coverage)
        st.caption(
            "Доля шардов не равна доле проанализированных репозиториев. "
            "Файлы одного репозитория могут лежать в других шардах."
        )
    view = st.radio(
        "Диагностика",
        ("Распределения", "Влияние общих файлов", "Классификация", "Стабильность"),
        horizontal=True,
        label_visibility="collapsed",
        key="diagnostic_view",
    )
    if view == "Распределения":
        label = st.selectbox(
            "Распределение",
            ("Репозиториев на файл", "Файлов на репозиторий"),
            width=360,
        )
        metric = (
            "repos_per_file" if label == "Репозиториев на файл" else "files_per_repo"
        )
        _table(
            rows(
                directory,
                "quantiles",
                "SELECT * EXCLUDE(metric) FROM report WHERE metric = ?",
                metric,
            )
        )
        records = rows(
            directory,
            "distributions",
            """
            SELECT CASE WHEN upper IS NULL THEN lower::VARCHAR || '+'
                        WHEN lower = upper THEN lower::VARCHAR
                        ELSE lower::VARCHAR || '–' || upper::VARCHAR END AS label, observations
            FROM report WHERE metric = ? ORDER BY lower
        """,
            metric,
        )
        st.vega_lite_chart(
            records,
            {
                "mark": {"type": "bar", "cornerRadiusEnd": 4, "color": "#416df5"},
                "encoding": {
                    "x": {
                        "field": "label",
                        "type": "ordinal",
                        "sort": None,
                        "axis": {"labelAngle": 0 if len(records) < 6 else -45},
                        "title": label,
                    },
                    "y": {
                        "field": "observations",
                        "type": "quantitative",
                        "stack": None,
                        "scale": {"type": "symlog"},
                        "title": "Наблюдения (шкала symlog)",
                    },
                    "tooltip": [
                        {"field": "label", "title": label},
                        count_tooltip("observations", "Наблюдения"),
                    ],
                },
            },
        )
        st.caption(
            "Шкала по вертикали линейная около нуля и логарифмическая для больших значений. "
            "Перцентили дискретные; считаются уникальные связи файла с репозиторием."
        )
    elif view == "Влияние общих файлов":
        st.caption(
            "Пороги исключают файл, а не репозиторий. Знаменатель во всех сценариях — "
            "репозитории с пригодным Python-разбором до применения порога."
        )
        focus = st.text_input("Название пакета", placeholder="django").strip()
        sensitivity = rows(
            directory,
            "sensitivity",
            """
            SELECT scenario, max_fanout, package, repository_count, share_pct, position, eligible_baseline, eligible_filtered
            FROM report
            WHERE package IN (
                SELECT package FROM report
                WHERE scenario = 'baseline' AND contains(lower(package), lower(?))
                ORDER BY position, package LIMIT 15
            )
            ORDER BY original_count DESC, package, max_fanout DESC NULLS FIRST
        """,
            focus,
        )
        if sensitivity:
            names = {
                row["scenario"]: "Без фильтра"
                if row["max_fanout"] is None
                else f"До {display_number(row['max_fanout'])}"
                for row in sensitivity
            }
            for row in sensitivity:
                row["scenario"] = names[row["scenario"]]
            st.vega_lite_chart(
                sensitivity,
                {
                    "mark": {"type": "bar", "cornerRadiusEnd": 2},
                    "height": {"step": 11},
                    "encoding": {
                        "x": {
                            "field": "share_pct",
                            "type": "quantitative",
                            "title": "Доля от пригодного Python-разбора до порога, %",
                        },
                        "y": {
                            "field": "package",
                            "type": "nominal",
                            "sort": None,
                            "title": None,
                        },
                        "yOffset": {"field": "scenario", "sort": list(names.values())},
                        "color": {
                            "field": "scenario",
                            "type": "nominal",
                            "title": "Репозиториев на файл",
                            "legend": {"orient": "top"},
                            "sort": list(names.values()),
                        },
                        "tooltip": [
                            {"field": "package", "title": "Пакет"},
                            {"field": "scenario", "title": "Сценарий"},
                            count_tooltip(),
                            {"field": "position", "title": "Позиция"},
                        ],
                    },
                },
            )
            data_table(sensitivity, "sensitivity.csv")
        else:
            st.info("Нет пакетов по выбранному фильтру.")
        root = st.selectbox(
            "Топ-20 файлов с импортом", ("django", "numpy", "typing_extensions")
        )
        files = rows(
            directory,
            "top_files",
            "SELECT * FROM report WHERE root_module = ? ORDER BY position",
            root,
        )
        if files:
            data_table(files, f"{root}-top-files.csv")
        else:
            st.info("Нет файлов с этим импортом.")
    elif view == "Классификация":
        classifications = {
            "stdlib": "Стандартная библиотека",
            "third_party_direct": "С совпадением в декларации",
            "third_party_structural": "Декларация из структуры файла",
            "third_party_confirmed": "Манифест подтверждён путём",
            "third_party_heuristic": "Эвристика без декларации",
            "ambiguous": "Неоднозначное",
            "unknown": "Неизвестное",
            "relative": "Относительное",
        }
        observations = rows(
            directory,
            "classification",
            "SELECT * FROM report ORDER BY observations DESC",
        )
        if observations:
            for row in observations:
                row["label"] = classifications.get(
                    row["classification"], row["classification"]
                )
            bar_chart(
                observations,
                "share_pct",
                "Доля, %",
                [count_tooltip("observations", "Связки репозиторий–модуль")],
            )
            data_table(observations, "classification.csv")
        st.caption(
            "Знаменатель: все связки репозиторий–корневой модуль–тип относительности, "
            "включая неизвестные и неоднозначные. Это доля связок, не доля репозиториев."
        )
    else:
        checkpoints = rows(
            directory,
            "trajectory",
            "SELECT DISTINCT python_shards FROM report ORDER BY 1",
        )
        if len(checkpoints) < 2:
            st.info(
                "Пока доступна одна контрольная точка. Тренд и корреляция Спирмена появятся после следующего вложенного этапа с неизменным набором TOML/INI-шардов."
            )
            return
        st.caption(
            "Только вложенные наборы Python-шардов с одинаковыми внешними манифестами. "
            "Знаменатель каждой точки — репозитории с пригодным Python-разбором на данном этапе. "
            "Стабильность не доказывает отсутствие смещения."
        )
        trajectory = rows(
            directory,
            "trajectory",
            """
            SELECT * FROM report WHERE package IN (
                SELECT package FROM report WHERE python_shards = (SELECT max(python_shards) FROM report)
                ORDER BY position, package LIMIT 10
            ) ORDER BY python_shards, position, package
        """,
        )
        st.vega_lite_chart(
            trajectory,
            {
                "mark": {"type": "line", "point": True},
                "encoding": {
                    "x": {
                        "field": "python_shards",
                        "type": "ordinal",
                        "title": "Обработано Python-шардов",
                    },
                    "y": {
                        "field": "share_pct",
                        "type": "quantitative",
                        "title": "Доля от пригодного Python-разбора этапа, %",
                    },
                    "color": {"field": "package", "title": "Пакет"},
                    "tooltip": [
                        {"field": "package", "title": "Пакет"},
                        {"field": "python_shards", "title": "Шарды Python"},
                        {"field": "position", "title": "Место"},
                        {"field": "share_pct", "title": "Доля, %", "format": ".2f"},
                    ],
                },
            },
        )
        _table(
            rows(directory, "spearman", "SELECT * FROM report ORDER BY current_shards")
        )
        st.caption(
            "Спирмен по пакетам, присутствующим в обеих соседних точках; равным значениям присваивается средний ранг."
        )


def _matching_extended(root: Path, core: Path) -> Path | None:
    try:
        candidate = report_directory(root, mode="extended")
        a, b = (
            json.loads((directory / "metadata.json").read_text())
            for directory in (core, candidate)
        )
    except OSError, ValueError:
        return None
    scope = ("inputs", "sample_sha256", "aggregation_version")
    if (
        all(a[k] == b[k] for k in scope)
        and a["settings"]["resolution_sha256"] == b["settings"]["resolution_sha256"]
    ):
        return candidate
    return None


SECTIONS = {
    "Главная": ":material/home: Главная",
    "Рейтинги": ":material/leaderboard: Рейтинги",
    "Инсайты": ":material/lightbulb: Инсайты",
    "Данные": ":material/dataset: Данные",
}
SOURCE_VIEWS = {
    "Только Python": show_python,
    "Только TOML": show_toml,
    "Python + TOML": show_comparison,
}


def _source_selector(coverage: list[dict]) -> str:
    available = {
        row["subject"]
        for row in coverage
        if row["section"] == "shards"
        and row["status"] == "COMPLETED"
        and row["metric"] == "shards"
        and row["subject"] in {"Python", "TOML"}
    }
    if not available:
        st.info("В этой папке нет обработанных файлов Python или TOML.")
        st.stop()
    icons = {
        "Только Python": "code",
        "Только TOML": "description",
        "Python + TOML": "compare_arrows",
    }
    if len(available) == 1:
        source = next(iter(available))
        scope = f"Только {source}"
        st.markdown(
            f":material/{icons[scope]}: В этой папке только {source}", width="content"
        )
        return scope
    return st.radio(
        "Источник анализа",
        tuple(SOURCE_VIEWS),
        format_func=lambda name: f":material/{icons[name]}: {name}",
        horizontal=True,
        key="analysis_scope",
        label_visibility="collapsed",
    )


def _switch_dataset() -> None:
    # A stored query or a module_symbols selection may be invalid in the next study.
    st.session_state.pop("saved_ranking", None)
    st.session_state.pop("saved_range", None)
    st.session_state.pop("analysis_scope", None)
    _reset_ranking()


def _dataset_selector(initial: Path | None) -> Path:
    data = Path("data").resolve()
    options = report_roots(data, initial)
    if not options:
        st.info("В data/ нет папок с каталогом analytics. Подготовьте основные отчёты.")
        st.stop()

    def label(root: Path) -> str:
        name = (
            root.parent.name
            if root.parent.parent == data and root.name == "analytics"
            else str(root)
        )
        return name if (root / "CURRENT").is_file() else f"{name} · нет отчётов"

    return st.selectbox(
        "Папка данных",
        options,
        format_func=label,
        key="dataset",
        on_change=_switch_dataset,
        label_visibility="collapsed",
        width=290,
    )


def _navigation(initial: Path | None) -> tuple[Path, Path, list[dict], str, FileRange]:
    file_range = FileRange()
    with st.container(key="masthead"):
        with st.container(
            key="brand_row", horizontal=True, vertical_alignment="center"
        ):
            st.html(BRAND)
            st.markdown(":material/folder_open: Папка данных", width="content")
            root = _dataset_selector(initial)
            about = st.popover("О данных", icon=":material/info:")
        try:
            directory = report_directory(root)
        except (OSError, ValueError) as error:
            st.error(
                "Нет готового набора отчётов. Выберите другую папку или подготовьте основные отчёты."
            )
            st.code(str(root), language=None, wrap_lines=True)
            with st.expander("Подробности"):
                st.code(str(error), language=None, wrap_lines=True)
            st.stop()
        coverage = rows(
            directory,
            "coverage",
            "SELECT * FROM report ORDER BY scope, section, subject, status, metric",
        )
        with about:
            st.markdown("**The Stack v3 Full**")
            st.write(
                "Показатели репозиториев рассчитаны по выборке. Шарды и файлы — по всему корпусу."
                if any(row["scope"] == "repository_sample" for row in coverage)
                else "Учтены все наблюдения из обработанных шардов, без выборки репозиториев."
            )
            st.write(
                "Для разбора Python нужен хотя бы один полный или частичный результат. "
                "«Разбор и манифест» — пересечение двух групп. Манифесты включают и setup.py, "
                "а в разделе TOML показаны только файлы TOML."
            )
            st.write(
                "Раздел Text не обрабатывается: покрытие requirements.txt неполное. "
                "Без путей и метаданных нельзя надёжно отличить форки, сторонний код "
                "внутри проекта и абсолютные локальные импорты."
            )
            st.caption("Каталог отчётов Parquet")
            st.code(str(directory), language=None, wrap_lines=True)
        with st.container(key="nav_row", horizontal=True, vertical_alignment="center"):
            section = st.radio(
                "Раздел",
                tuple(SECTIONS),
                format_func=SECTIONS.__getitem__,
                key="navigation",
                horizontal=True,
                on_change=_keep_ranking,
                label_visibility="collapsed",
            )
            if section == "Главная" and (directory / "source_files.parquet").is_file():
                file_range = _home_range(directory)
                section = _source_selector(coverage)
    return root, directory, coverage, section, file_range


def _package_ranks(directory: Path, limit: int) -> list[dict]:
    # Both reports belong to the same immutable core generation. Rank before
    # filtering so that a package outside one top list keeps its actual position.
    return rows(
        directory,
        "top_third_party",
        """, imports AS (
                SELECT package, repository_count AS imports,
                       row_number() OVER (ORDER BY repository_count DESC, package) AS import_rank
                FROM report
            ), declarations AS (
                SELECT package, repository_count AS declarations,
                       row_number() OVER (ORDER BY repository_count DESC, package) AS declaration_rank
                FROM read_parquet(?)
                WHERE dependency_type = 'runtime' AND is_direct
            )
            SELECT package, import_rank, imports, declaration_rank, declarations
            FROM imports FULL JOIN declarations USING (package)
            WHERE import_rank <= ? OR declaration_rank <= ?
            ORDER BY least(import_rank, declaration_rank), import_rank, package""",
        str(directory / "top_declared.parquet"),
        limit,
        limit,
    )


def _show_insights(directory: Path) -> None:
    st.header("Частые и редкие импорты", anchor=False)
    st.caption(
        "По всему набору отчётов. Поиск и фильтры из «Рейтингов» здесь не действуют."
    )
    (names,) = rows(
        directory,
        "top_modules",
        """SELECT count(*) AS names, count(*) FILTER (repository_count = 1) AS singletons,
                  coalesce(sum(repository_count), 0) AS links,
                  coalesce(list_sum(max(repository_count, 100)), 0) AS top_links
           FROM report WHERE NOT is_relative""",
    )
    # Evidence levels are mutually exclusive per repository/package.
    (packages,) = rows(
        directory,
        "top_third_party",
        """SELECT coalesce(sum(repository_count), 0) AS links,
                  (SELECT coalesce(sum(repository_count), 0) FROM read_parquet(?)) AS heuristic
           FROM report""",
        str(directory / "top_third_party_heuristic.parquet"),
    )
    insight_cards(names, packages)
    with st.expander("Как считаем доли и что влияет на результат"):
        st.write(
            "В первых двух карточках учитываются только абсолютные импорты. "
            "Повторы одного имени в одном репозитории дают одну связку. "
            "Один репозиторий с `import os` и `import sys` даёт две связки."
        )
        st.write(
            "В третьей карточке считаем пары «репозиторий — сторонний пакет». "
            "Ищем прямую зависимость для запуска, разработки или дополнительных функций в том же репозитории. "
            "Отсутствие совпадения не означает, что автор забыл указать зависимость: "
            "нужные файлы могли не попасть в выборку."
        )

    st.subheader("Лидеры по импортам и зависимостям", anchor=False)
    st.caption(
        "Рядом с местом — число репозиториев. Здесь сравниваем импорты и прямые зависимости "
        "для запуска (`runtime`) из всех манифестов, включая `setup.py`. Выборки разные. "
        "Для сравнения на общих репозиториях выберите «Главная → Python + TOML»."
    )
    with st.container(
        key="comparison_filters", horizontal=True, vertical_alignment="center"
    ):
        limit = st.selectbox(
            "Размер каждого списка",
            (10, 20, 50),
            format_func=lambda n: f"Топ-{n}",
            label_visibility="collapsed",
            width=115,
        )
        differences = st.toggle("Только в одном топе")
        export_slot = st.container(width=76)
        summary = st.empty()
    records = _package_ranks(directory, limit)
    if not any(row["imports"] for row in records) or not any(
        row["declarations"] for row in records
    ):
        st.info(
            "Для сравнения нужны и импорты сторонних пакетов, и прямые зависимости для запуска."
        )
        return
    common = 0
    shown = []
    for row in records:
        in_imports = row["import_rank"] is not None and row["import_rank"] <= limit
        in_declarations = (
            row["declaration_rank"] is not None and row["declaration_rank"] <= limit
        )
        if in_imports and in_declarations:
            common += 1
            if differences:
                continue
        shown.append(row)
    summary.markdown(
        f"**В обоих топах: {common}**  ·  Только в одном: {len(records) - common}"
    )
    if shown:
        with export_slot:
            download(shown, f"packages-top-{limit}.csv")
        package_comparison(shown, limit)
        st.caption(
            "Цветом отмечены места в выбранном топе. При равном числе репозиториев сортируем "
            "по имени пакета. Прочерк означает, что пакета нет в отчёте."
        )
    else:
        st.info("Состав обоих списков совпадает. Порядок пакетов может различаться.")


def _overview(directory: Path, extended: Path | None, coverage: list[dict]) -> None:
    # A repository can import the same root both absolutely and relatively.
    # Only absolute roots can be classified as standard library.
    counts = {
        row["is_relative"]: row["links"]
        for row in rows(
            directory,
            "top_modules",
            "SELECT is_relative, sum(repository_count) AS links FROM report GROUP BY 1",
        )
    }
    (stdlib,) = rows(
        directory,
        "top_stdlib",
        "SELECT coalesce(sum(repository_count), 0) AS links FROM report",
    )
    standard = stdlib["links"]
    with overview_panels(
        coverage,
        title="Структура импортов",
        help_text=(
            "По всему набору, без фильтров рейтинга. Одна связка — репозиторий, "
            "корневой модуль и тип импорта. Стандартная библиотека входит "
            "в абсолютные импорты. Остальные абсолютные могут быть локальными."
        ),
        groups={
            "Стандартная библиотека": standard,
            "Прочие абсолютные": counts.get(False, 0) - standard,
            "Относительные": counts.get(True, 0),
        },
        unit="связок",
    ):
        show_ranking(directory, extended)


def main() -> None:
    parser = argparse.ArgumentParser(description="Статистика Python Ecosystem Analyzer")
    parser.add_argument("--reports-dir", type=Path)
    initial = parser.parse_args().reports_dir
    st.set_page_config(
        page_title="Экосистема Python", page_icon=":material/monitoring:", layout="wide"
    )
    st.html(Path(__file__).with_suffix(".css"))
    root, directory, coverage, section, file_range = _navigation(
        initial.resolve() if initial else None
    )
    if section in SOURCE_VIEWS:
        lower, upper = file_range
        if lower is not None and upper is not None and lower > upper:
            st.error(
                "В фильтре Python-файлов значение «От» должно быть не больше значения «До»."
            )
            st.button(
                "Сбросить диапазон", key="clear_home_range", on_click=_clear_file_range
            )
            return
        SOURCE_VIEWS[section](directory, coverage, file_range)
        return
    repositories = {
        row["status"]: row["count"]
        for row in coverage
        if row["section"] == "repositories"
    }
    metric_cards(
        Metric("Python-репозитории", repositories.get("python_observed")),
        Metric("С разбором Python", repositories.get("python_eligible")),
        Metric("С манифестом", repositories.get("manifest_eligible")),
        Metric("Разбор и манифест", repositories.get("python_and_manifest_eligible")),
    )
    if section in ("Главная", "Рейтинги"):
        _overview(directory, _matching_extended(root, directory), coverage)
        return
    with st.container(key="report"):
        if section == "Инсайты":
            _show_insights(directory)
            return
        section = st.radio(
            "Дополнительные отчёты",
            ("Покрытие", "Диагностика", "Совместные импорты", "Импорты и декларации"),
            horizontal=True,
            key="extra_reports",
            label_visibility="collapsed",
        )
        if section in ("Совместные импорты", "Импорты и декларации"):
            extended = _matching_extended(root, directory)
            if extended is None:
                st.header(section, anchor=False)
                st.info("Для этого набора шардов пока нет расширенных отчётов.")
                st.write(
                    "Подготовьте их с теми же входными данными, что и основной отчёт."
                )
                st.code("analyzer aggregate --mode extended", language="bash")
            elif section == "Совместные импорты":
                show_pairs(extended, directory)
            else:
                show_mismatches(extended)
        elif section == "Покрытие":
            show_coverage(coverage)
        else:
            try:
                diagnostic = diagnostic_directory(root, directory)
            except (OSError, ValueError) as error:
                st.header("Диагностика данных", anchor=False)
                st.info("Для текущего набора отчётов диагностика недоступна.")
                st.code("analyzer audit", language="bash")
                with st.expander("Подробности"):
                    st.code(str(error), language=None, wrap_lines=True)
            else:
                show_diagnostics(diagnostic)


if __name__ == "__main__":
    main()
