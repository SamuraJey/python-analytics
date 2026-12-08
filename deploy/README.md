# Фоновая обработка данных через systemd

Файл `python-analytics-ingest@.service` задаёт шаблон системной службы. Служба `python-analytics-ingest@USER.service` работает от имени `USER`, а не `root`. Она только обрабатывает исходники и не запускает сборку отчётов. Не запускайте параллельно другую обработку исходников или сборку отчётов в том же рабочем каталоге.

## Подготовка и первый запуск

1. От имени пользователя службы подготовьте `.venv` в `/home/USER/python-analytics` командой `uv sync --locked --python 3.14.10`. Это нужно сделать один раз. Служба вызывает этот интерпретатор по абсолютному пути и не устанавливает зависимости. Пользователю нужен доступ на запись к состоянию, кэшу, результатам и измерениям.
2. Проверьте ранее зарегистрированный список шардов с зафиксированными версиями и проверочный отчёт TOML. При наличии контрольной точки не запускайте `init`. Служба должна продолжить обработку того же снимка. Проверьте бюджет из каталога проекта от имени пользователя службы:

   ```sh
   .venv/bin/python -m analyzer.production --config config.production.unattended.toml --memory-gib 18 ingest \
     --toml-measurements data/toml-validation-measured/measurements/toml-validation.json --budget-only
   ```

   **Оценка по 50 штатным шардам Python и трём проверочным шардам TOML:** для продолжения нужно **43,17 GB свободного места (40,21 ГиБ)**. Оценка включает запас 25% на рост объёма оставшихся результатов. В неё входят примерно 28,14 GB новых результатов и до 5 ГиБ кэша исходников. Она также учитывает по 512 МиБ на временный вывод и на метаданные с журналом, плюс резерв 8 ГиБ.

   ОС, `.venv`, журнал и 3,22 GB готовых результатов уже занимают место в файловой системе. Бюджет не учитывает DuckDB и отчёты. На диске ёмкостью 60 GB проверка проходит, только если занятые или недоступные блоки занимают не более **16,83 GB**. Предварительная проверка показывает фактический дефицит места в `free_space_deficit_bytes`. Она показывает необходимый размер файловой системы в `minimum_filesystem_capacity_bytes`.

3. Когда проверки пройдены и принято решение о запуске, установите службу. Подставьте имя пользователя вместо `USER`:

   ```sh
   sudo install -m 0644 deploy/python-analytics-ingest@.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl start python-analytics-ingest@USER.service
   ```

   Для запуска при загрузке отдельно выполните `sudo systemctl enable python-analytics-ingest@USER.service`.

Если проект находится в другом каталоге:

1. Создайте файл переопределений командой `sudo systemctl edit python-analytics-ingest@USER.service`.
2. Переопределите рабочий каталог **и оба** пути к интерпретатору. Строки без значения сбрасывают исходные команды.
3. Если подтверждённый отчёт TOML находится в другом месте, измените также `--toml-measurements`.

```ini
[Service]
WorkingDirectory=/srv/python-analytics
ExecStart=
ExecStart=/srv/python-analytics/.venv/bin/python -m analyzer.production --config config.production.unattended.toml --memory-gib 18 ingest --toml-measurements data/toml-validation-measured/measurements/toml-validation.json
ExecStopPost=
ExecStopPost=/srv/python-analytics/.venv/bin/python -m analyzer.production --config config.production.unattended.toml service-exit
```

## Остановка и возобновление

Порог памяти дерева процессов составляет 18 ГиБ. Предел памяти cgroup составляет 20 ГиБ. Подкачка отключена.

При остановке systemd сначала отправляет сигнал основному процессу. По истечении 90 секунд systemd может принудительно завершить оставшиеся процессы. `OOMPolicy=stop` останавливает службу при нехватке памяти в её cgroup. Для диагностики команда `service-exit` получает от systemd `SERVICE_RESULT`, даже если обработка не смогла записать итог.

После неожиданного сбоя systemd может перезапустить службу с задержкой. Допускается не более трёх запусков за 30 минут. systemd не перезапускает службу после намеренной паузы (`20`), неполного корпуса (`21`) или штатной остановки (`22`). Код `0` означает, что служба проверила все 439 шардов и завершила их обработку. При OOM число рабочих процессов снижается с 6 до 4 один раз. Повторный OOM требует вмешательства.

```sh
sudo systemctl stop python-analytics-ingest@USER.service
.venv/bin/python -m analyzer.production --config config.production.unattended.toml pause "Maintenance"
# После устранения причины:
.venv/bin/python -m analyzer.production --config config.production.unattended.toml clear-pause
sudo systemctl reset-failed python-analytics-ingest@USER.service
sudo systemctl start python-analytics-ingest@USER.service
```

Команда `stop` прекращает текущий запуск. Команда `pause` сохраняет паузу после перезагрузки.

Если один шард постоянно завершается с ошибкой, после устранения причины можно повторить его обработку. В остановленном рабочем каталоге выполните `analyzer --config config.production.unattended.toml retry-failed --language Python` под тем же ограничением памяти. Затем запустите службу.

Для несовместимого или повреждённого результата выполните `verify --artifact-key KEY`. Затем выполните `requeue-invalid KEY`. Не удаляйте базу или готовые результаты.

## Уведомления и хранение журналов

В разделе `[ingestion]` настройка `notify_url_env = "ANALYZER_NOTIFY_URL"` задаёт имя переменной окружения. Чтобы включить уведомления, добавьте строку `ANALYZER_NOTIFY_URL=https://…` в необязательный файл `/etc/python-analytics/ingest-USER.env`. Укажите URL, на который служба отправит POST-запрос с JSON. Сделайте `root` владельцем файла и задайте права `0600`. Не записывайте секретный URL в файл службы или репозиторий. Без переменной служба не отправляет внешние уведомления.

```sh
.venv/bin/python -m analyzer.production --config config.production.unattended.toml status
sudo systemctl status python-analytics-ingest@USER.service
sudo journalctl -u python-analytics-ingest@USER.service -b
sudo journalctl -u python-analytics-ingest@USER.service -f
```

Если нужны записи после перезагрузки, проверьте, что journald хранит их на диске постоянно. Задайте лимит места (`SystemMaxUse=`) и срок хранения (`MaxRetentionSec=`) согласно политике сервера. Эти настройки относятся ко всему системному журналу, а не к одной службе. Чтобы увидеть записи всех сохранённых загрузок, уберите `-b`.

Журнал systemd и файлы измерений в `data/production/measurements/` хранятся отдельно. Настройки journald не удаляют файлы измерений. При необходимости архивируйте файлы измерений отдельно. Не затрагивайте манифест, базу состояния и результаты обработки.

На выделенном сервере можно установить [`journald-ingestion-budget.conf`](journald-ingestion-budget.conf) в `/etc/systemd/journald.conf.d/`. Файл задаёт системные лимиты: 256 МиБ для постоянного журнала, 128 МиБ для временного и 7 дней хранения. Примените лимиты в согласованное окно обслуживания или при следующей перезагрузке. Не перезапускайте journald ради проверки службы.
