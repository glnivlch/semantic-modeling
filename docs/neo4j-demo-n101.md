# Демонстрационный граф Н-101 в Neo4j Browser

## Загрузка

После [подготовки `.venv` и `.env`](neo4j-local.md#подготовка-окружения) выполните из корня проекта команды в PowerShell. Для ручной проверки используйте пустую учебную базу с применённой схемой. Для проверки на одноразовых экземплярах воспользуйтесь тестами ниже.

```powershell
docker compose up -d
& .\.venv\Scripts\python.exe scripts/check_neo4j.py
& .\.venv\Scripts\python.exe scripts/init_neo4j.py
& .\.venv\Scripts\python.exe scripts/seed_neo4j_demo.py
```

Команда `python scripts/seed_neo4j_demo.py` использует `NEO4J_URI`, `NEO4J_USER`, `NEO4J_PASSWORD`, `NEO4J_DATABASE` из окружения и локального `.env`. Для первой загрузки требуется пустая база с применённой схемой. Команда читает `Submission` и `WritePlan` из файлов примера, передаёт их публичному [`apply_write`](neo4j-apply-write.md) и сверяет сохранённый результат. UUID и `message_no` назначает графовый порт. Одна транзакция фиксирует сообщение и весь граф.

Точный повтор выводит «Демонстрационный граф Н-101 уже загружен, совпадение проверено». Сверка учитывает граф и полную историю. Она принимает как прежнюю Н-101 с фиксированными UUID, так и загрузку с новыми UUID. Объекты и исходные UUID прежней базы сохраняются. Для базы с посторонними, неполными или изменёнными данными, конфликтом `request_id` или дополнительной пользовательской историей команда завершится с ошибкой. Дополнительная история означает, что база уже используется.

Проверка пустоты выполняется после допуска писателя в транзакции `apply_write`, до первой предметной операции. Одновременные запуски с одним `request_id` используют общий механизм повторов. Если обычное действие или вопрос зафиксировались первыми, загрузка откатывается. Если первой зафиксировалась загрузка, последующий штатный писатель может дополнять граф. Повторная команда по-прежнему проверяет весь набор. Записи напрямую через сторонний Cypher не участвуют в этом механизме допуска.

При потере подтверждения фиксации команда сверяет `request_id` через `find_message` и проверяет сохранённый граф. Если подтвердить запись не удалось, она сообщает `commit_unknown`. Повторной записи в рамках того же вызова нет.

Демонстрационные `Submission` и `WritePlan` можно получить без подключения к Neo4j:

```powershell
& .\.venv\Scripts\python.exe -X utf8 scripts/seed_neo4j_demo.py --print-plan
```

## Состав графа

| Узлы | Количество | Рёбра | Количество |
| --- | ---: | --- | ---: |
| `Denotate` | 7 | `STATE` | 5 |
| `Version` | 9 | `EVENT` | 4 |
| `Message` | 1 | `HAS_VERSION` | 9 |
| | | `START_ACTION` | 4 |

Сохранены насос Н‑101, двигатель М‑101, датчик Т‑101, показания 95 и 96 °C, перегрев двигателя и остановка насоса. Старые типы и идентификаторы источника сохранены в `Version.category` и `Version.source_key`. Входные данные ревизии 2 лежат отдельно от кода записи. [Submission](../examples/neo4j_n101/data/submission.json) · [WritePlan](../examples/neo4j_n101/data/write_plan.json)

`STATE` представляет принадлежность двигателя насосу, установку и контроль датчика, а также атрибуцию двух показаний двигателю. Начало установки взято из учебного примера договора 0.3. Для остальных отношений без известных границ сохраняется последнее известное состояние и, для показаний, пометка о характере связи. `EVENT` фиксирует два показания, перегрев и остановку. Отдельные версии двигателя и насоса ссылаются через `event_id` на свои события. [Исходные факты и пример начала установки](data-contract.md#8-демонстрационные-данные-н-101)

Одна демонстрационная отправка объединяет четыре цепочки с собственными `run_id`. Фиксированное учебное время внесения `2026-11-10T10:03:00` хранится как `LOCAL DATETIME`. Времена событий и начала установки перенесены в ту же локальную шкалу `+05:00` и записаны отдельно. Время наблюдения измерений хранится в свойствах версий как локальная ISO-строка. Перегрев предшествует остановке, а причинная связь между ними в исходном наборе отсутствует. `cause_id` и `cause_kind` не заполняются. [Правила записи, времени и причинности](graph-exchange-contracts.md#3-план-записи)

## Запросы для Neo4j Browser

Откройте [Neo4j Browser](http://127.0.0.1:7474/), выберите базу из `NEO4J_DATABASE` и задайте параметр отдельной командой:

```cypher
:param demoRequest => '548c0cab-a607-4dcd-afae-712c10c4df99'
```

### Полный граф Н-101

```cypher
MATCH (:Message {request_id: $demoRequest})-[s:START_ACTION]->()
WITH collect(DISTINCT s.run_id) AS runs
MATCH p=()-[r]->()
WHERE r.run_id IN runs
RETURN p
```

### Предметные сущности и отношения

```cypher
MATCH (:Message {request_id: $demoRequest})-[s:START_ACTION]->()
WITH collect(DISTINCT s.run_id) AS runs
MATCH p=(:Denotate)-[r:EVENT|STATE]->(:Denotate)
WHERE r.run_id IN runs
RETURN p
```

### Версии сущностей

```cypher
MATCH (:Message {request_id: $demoRequest})-[s:START_ACTION]->()
WITH collect(DISTINCT s.run_id) AS runs
MATCH p=(n:Denotate)-[h:HAS_VERSION]->(v:Version)
WHERE h.run_id IN runs
RETURN p, n.name AS entity, v.version_no AS version, v.status AS status
ORDER BY entity, version
```

### События

```cypher
MATCH (:Message {request_id: $demoRequest})-[s:START_ACTION]->()
WITH collect(DISTINCT s.run_id) AS runs
MATCH p=(:Denotate)-[e:EVENT]->(:Denotate)
WHERE e.run_id IN runs
RETURN p, e.event_timestamp AS occurrence, e.timestamp AS recorded
ORDER BY occurrence, e.event_id
```

### Временные отношения

```cypher
MATCH (:Message {request_id: $demoRequest})-[s:START_ACTION]->()
WITH collect(DISTINCT s.run_id) AS runs
MATCH p=(:Denotate)-[r:STATE]->(:Denotate)
WHERE r.run_id IN runs
RETURN p, r.label AS relation, r.start_date AS starts, properties(r)['end_date'] AS ends,
       r.active AS last_known_active, r.comment AS comment
ORDER BY relation, r.state_id
```

### Источники событий, изменившиеся версии и явные причины

```cypher
MATCH source=(:Message {request_id: $demoRequest})-[s:START_ACTION]->(:Denotate)
MATCH fact=(:Denotate)-[e:EVENT]->(:Denotate)
WHERE e.run_id = s.run_id
WITH source, fact, e, properties(e) AS evidence
OPTIONAL MATCH effect=(:Denotate)-[:HAS_VERSION]->(v:Version)
WHERE v.run_id = e.run_id AND v.event_id = e.event_id
OPTIONAL MATCH cause=(:Denotate)-[c:EVENT|STATE]->(:Denotate)
WHERE (evidence['cause_kind'] = 'event' AND c.event_id = evidence['cause_id'])
   OR (evidence['cause_kind'] IN ['state_open', 'state_close'] AND c.state_id = evidence['cause_id'])
RETURN source, fact, effect, cause, evidence['cause_kind'] AS cause_kind
ORDER BY e.event_timestamp, e.event_id
```

`source` показывает сообщение и триггер. `effect` найден для двух событий, изменивших версии оборудования. Столбец `cause` для набора Н‑101 пустой. Путь от сообщения через цепочку не служит доказательством причины между событиями.

## Воспроизводимая проверка

Проверки `Submission`, `WritePlan` и `--print-plan` работают без Neo4j. Интеграционные тесты запускают CLI и проверяют содержимое сохранённого графа в одноразовой базе. Они охватывают обратную совместимость, откат, повторы, конфликты и конкурентных писателей. Для запуска проверок Н‑101 выполните:

```powershell
$env:RUN_NEO4J_INTEGRATION = '1'
& .\.venv\Scripts\python.exe -m pytest -k 'n101 or neo4j_demo or demo_seed'
```

Останавливать рабочий контейнер Compose для этой проверки не требуется. Тесты создают отдельные экземпляры Neo4j на случайных локальных портах и временных файловых системах.

Для сверки прежних данных используется сохранённый эталон графа и полной истории Н-101 с фиксированными UUID. [Эталонный снимок](../examples/neo4j_n101/data/legacy_snapshot.json) · [UUID прежнего набора](../examples/neo4j_n101/data/temporary_seed_ids.json)
