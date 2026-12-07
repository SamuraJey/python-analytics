# Фоновый production ingestion через systemd

`python-analytics-ingest@.service` — системный шаблон. Экземпляр `python-analytics-ingest@USER.service` работает от имени `USER`, а не от root. Он запускает только ingestion; команды сборки аналитики в unit нет. Не запускайте параллельно другой ingestion или сборку отчётов в том же production-каталоге.

## Подготовка и первый запуск

1. В `/home/USER/python-analytics` один раз подготовьте `.venv` командой `uv sync --locked --python 3.14.10` от сервисного пользователя. Unit вызывает этот Python по абсолютному пути и не устанавливает зависимости. Пользователю нужен доступ на запись к состоянию, кэшу, результатам и измерениям.
2. Проверьте уже зарегистрированный замороженный инвентарь и отчёт TOML. На существующем checkpoint не запускайте `init`: служба должна продолжить тот же снимок. Из каталога проекта от имени сервисного пользователя проверьте бюджет:

   ```sh
   .venv/bin/python -m analyzer.production --config config.production.unattended.toml --memory-gib 18 ingest \
     --toml-measurements data/toml-validation-measured/measurements/toml-validation.json --budget-only
   ```

   **Оценка по 50 production Python-шардам и трём проверочным TOML:** для продолжения нужны **43,17 GB свободного места (40,21 ГиБ)**, включая запас 25% на остаточный рост. Это примерно 28,14 GB новых результатов, до 5 ГиБ исходного кэша, по 512 МиБ на временный вывод и метаданные/журнал, плюс резерв 8 ГиБ. Уже занятые ОС, `.venv`, журналом и 3,22 GB готовых результатов блоки входят в текущую занятость файловой системы. DuckDB и отчёты в бюджет не включены. На диске 60 GB бюджет проходит только при текущей занятости/недоступных блоках не более **16,83 GB**. Preflight показывает фактический дефицит `free_space_deficit_bytes` и необходимый размер файловой системы `minimum_filesystem_capacity_bytes`.

3. Когда проверки пройдены и принято решение о запуске, установите unit. Подставьте имя пользователя вместо `USER`:

   ```sh
   sudo install -m 0644 deploy/python-analytics-ingest@.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl start python-analytics-ingest@USER.service
   ```

   Для запуска при загрузке отдельно выполните `sudo systemctl enable python-analytics-ingest@USER.service`.

Если проект находится в другом каталоге, создайте drop-in через `sudo systemctl edit python-analytics-ingest@USER.service`. Переопределите рабочий каталог **и оба** пути к интерпретатору; строки без значения сбрасывают исходные команды. Если подтверждённый отчёт TOML находится в другом месте, измените также `--toml-measurements`:

```ini
[Service]
WorkingDirectory=/srv/python-analytics
ExecStart=
ExecStart=/srv/python-analytics/.venv/bin/python -m analyzer.production --config config.production.unattended.toml --memory-gib 18 ingest --toml-measurements data/toml-validation-measured/measurements/toml-validation.json
ExecStopPost=
ExecStopPost=/srv/python-analytics/.venv/bin/python -m analyzer.production --config config.production.unattended.toml service-exit
```

## Остановка и возобновление

Порог памяти дерева процессов — 18 ГиБ; предел для cgroup — 20 ГиБ, swap отключён. При остановке systemd сначала сигнализирует основному процессу и может принудительно завершить оставшиеся процессы по истечении 90 секунд. `OOMPolicy=stop` останавливает сервис при OOM в его cgroup; команда `service-exit` получает от systemd `SERVICE_RESULT` для диагностики завершения, даже если сам ingestion не смог записать итог.

Неожиданный сбой допускает перезапуск с задержкой, но максимум три запуска за 30 минут. После намеренной паузы (`20`), неполного корпуса (`21`) или штатной остановки (`22`) автоперезапуска нет. `0` означает, что все 439 шардов проверены и завершены. При OOM эффективное число воркеров снижается с 6 до 4 один раз; повторный OOM требует вмешательства.

```sh
sudo systemctl stop python-analytics-ingest@USER.service
.venv/bin/python -m analyzer.production --config config.production.unattended.toml pause "Maintenance"
# После устранения причины:
.venv/bin/python -m analyzer.production --config config.production.unattended.toml clear-pause
sudo systemctl reset-failed python-analytics-ingest@USER.service
sudo systemctl start python-analytics-ingest@USER.service
```

`stop` прекращает текущий запуск, а `pause` делает остановку устойчивой к перезагрузке. Если причина — конкретный постоянный отказ шарда, после её устранения можно в остановленном workspace выполнить `analyzer --config config.production.unattended.toml retry-failed --language Python` под тем же ограничением памяти, а затем запустить сервис. Для несовместимого или повреждённого результата используйте `verify --artifact-key KEY`, затем `requeue-invalid KEY`. Не удаляйте базу или готовые результаты.

## Уведомления и хранение журналов

Конфигурация `[ingestion]` задаёт `notify_url_env = "ANALYZER_NOTIFY_URL"`. Чтобы включить уведомления, добавьте в необязательный `/etc/python-analytics/ingest-USER.env` строку `ANALYZER_NOTIFY_URL=https://…` с URL получателя JSON POST. Храните файл с секретным URL под root с правами `0600`; не записывайте URL в unit или репозиторий. Без переменной внешние уведомления не отправляются.

```sh
.venv/bin/python -m analyzer.production --config config.production.unattended.toml status
sudo systemctl status python-analytics-ingest@USER.service
sudo journalctl -u python-analytics-ingest@USER.service -b
sudo journalctl -u python-analytics-ingest@USER.service -f
```

Убедитесь, что на сервере включено постоянное хранение journald, если нужны записи после перезагрузки. Задайте лимит диска (`SystemMaxUse=`) и срок хранения (`MaxRetentionSec=`) в конфигурации journald согласно политике сервера: эти настройки относятся ко всему системному журналу, а не к одному unit. Для записей всех сохранённых загрузок уберите `-b`. Журнал systemd и файлы измерений в `data/production/measurements/` хранятся отдельно; настройки journald не удаляют файлы измерений. При необходимости архивируйте их отдельно, не затрагивая манифест, базу состояния и результаты ingestion.

На выделенном сервере можно установить [`journald-ingestion-budget.conf`](journald-ingestion-budget.conf) в `/etc/systemd/journald.conf.d/`: постоянный журнал ограничен 256 МиБ, временный — 128 МиБ, срок хранения — 7 дней. Это системные лимиты. Применяйте их в согласованное окно обслуживания или при следующей перезагрузке; не перезапускайте journald ради проверки unit.
