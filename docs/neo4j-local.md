# Локальный запуск Neo4j на Windows

Для графового модуля используются Python 3.12, Neo4j Community 5.26.34, Cypher 5 и драйвер `neo4j==5.28.2`. Команды ниже выполняются из корня репозитория в терминале PowerShell в VS Code. Docker Engine должен работать в режиме Linux-контейнеров. [Единое окружение](FT-00-overview.md#единое-окружение)

## Подготовка окружения

1. В VS Code выберите `.venv\Scripts\python.exe` через `Python: Select Interpreter`.
2. Установите зависимости в этот интерпретатор.

   ```powershell
   & .\.venv\Scripts\python.exe --version
   & .\.venv\Scripts\python.exe -m pip install -r requirements.txt
   ```

3. При первом запуске создайте локальный `.env` из шаблона. Команда сохраняет существующий `.env`, если он уже есть, и генерирует случайный пароль для нового файла.

   ```powershell
   if (-not (Test-Path -LiteralPath .env)) {
       $graphPassword = & .\.venv\Scripts\python.exe -c 'import secrets; print(secrets.token_urlsafe(32))'
       (Get-Content -LiteralPath .env.example) -replace '^NEO4J_PASSWORD=$', "NEO4J_PASSWORD=$graphPassword" |
           Set-Content -LiteralPath .env -Encoding ascii
       Remove-Variable graphPassword
   }
   ```

   `.env` игнорируется Git. Используйте по одному `ИМЯ=значение` на строку, без кавычек, комментариев после значения и подстановок. Скрипт проверки читает этот формат. Значения из окружения процесса имеют приоритет. Начальный пользователь контейнера — `neo4j`.

## Запуск и проверка

```powershell
docker compose up -d
docker compose ps
& .\.venv\Scripts\python.exe scripts/check_neo4j.py
```

Ожидаемый результат проверки — `Neo4j 5.26.34 community, БД neo4j, RETURN 1 = 1`. Если сервер ещё запускается, проверьте `docker compose logs --tail 50 neo4j` и повторите проверку, когда доступен Bolt. Порты `7474` и `7687` привязаны к `127.0.0.1`.

Откройте Neo4j Browser по адресу [http://127.0.0.1:7474](http://127.0.0.1:7474). В форме подключения укажите `bolt://127.0.0.1:7687`, пользователя `neo4j` и пароль из локального `.env`. Выберите базу `neo4j` и выполните `RETURN 1 AS ok`.

## Остановка и повторный запуск

```powershell
docker compose stop
docker compose up -d
```

Данные сохраняются на именованном томе `neo4j-data`, примонтированном к `/data`. Начальный пароль применяется при создании базы. При повторном запуске с тем же томом действует сохранённый пароль, даже если значение в `.env` было заменено.
