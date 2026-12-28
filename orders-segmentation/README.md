# Сегментация покупателей интернет-магазина

**Автор:** Никита Ермишов (naermishov)
Экзамен по курсу «Современные технологии хранения данных», ВШЭ МИЭМ, осень 2026.

DAG Airflow загружает `orders.csv` в PostgreSQL, строит слои Raw, ODS и DDS, обучает два варианта K-Means в PySpark и публикует витрину, если все проверки прошли. Выводы и схема находятся в [REPORT.md](REPORT.md).

## Запуск с нуля

Нужен Docker с Compose v2, около 4 ГБ свободной памяти и 4 ГБ на диске. Команды выполняйте в папке проекта. На Windows используйте Git Bash: PowerShell иначе обрабатывает кавычки в `--conf`.

1. Создайте файл с настройками и замените в нём пароль:

   ```bash
   cp .env.example .env
   ```

2. Соберите образ и поднимите сервисы. Команда завершится, когда Airflow увидит DAG:

   ```bash
   docker compose up -d --build --wait
   ```

3. Проведите три контрольных запуска, это около 2 минут:

   ```bash
   docker compose exec airflow python scripts/control_runs.py
   ```

4. Проведите SQL-эксперимент:

   ```bash
   docker compose exec airflow python scripts/sql_experiment.py
   ```

5. Сверьте SSE и силуэт с независимым расчётом в numpy:

   ```bash
   docker compose exec airflow python scripts/check_metrics.py
   ```

Шаги 3 и 4 перезаписывают файлы в `results/`. На Linux эта папка и `data/` должны быть доступны для записи пользователю с uid 1000.

Остановить проект и удалить базу: `docker compose down -v`.

## Проверка витрины

Обе модели и размеры сегментов за срез:

```bash
docker compose exec airflow psql -x -v as_of=2026-10-01 -f sql/verify_mart.sql
```

Профили сегментов, доля вернувшихся и выручка на клиента:

```bash
docker compose exec airflow psql -x -v as_of=2026-10-01 -f sql/segment_report.sql
```

## Запуск DAG вручную

Откройте http://localhost:8080 (вход без пароля, порт доступен только с этого компьютера) или выполните:

```bash
docker compose exec airflow airflow dags trigger orders_segmentation --conf '{"as_of": "2026-10-01", "source_file": "orders.csv"}'
```

| Параметр | По умолчанию | Смысл |
|---|---|---|
| `as_of` | `2026-10-01` | Дата среза. История: 90 дней до неё, результат: 31 день начиная с неё |
| `source_file` | `orders.csv` | Имя файла в папке `data/` |

Выгрузка покрывает 3 июля – 31 октября 2026 года, то есть ровно окна среза 1 октября. С другой датой DAG остановится на правиле `raw_window_covered`: окна были бы неполными.

## Тестовая запись с ошибкой

`scripts/control_runs.py` сам создаёт `data/orders_conflict.csv`: копирует исходный файл и дописывает первую строку данных с суммой на 1 рубль больше. То же вручную:

```bash
docker compose exec airflow bash -c "(cat data/orders.csv; awk -F, -v OFS=, 'NR==2 {\$4+=1; print}' data/orders.csv) > data/orders_conflict.csv"
```

## Версии

| Инструмент | Версия |
|---|---|
| Apache Airflow | 3.1.8, LocalExecutor |
| PySpark | 4.1.1, режим `local[2]` |
| PostgreSQL | 16 |
| Python / Java | 3.12 / OpenJDK 21 |
| numpy | 2.4.2 |

Зависимости Python перечислены в `requirements.txt`, остальные версии фиксирует официальный файл ограничений Airflow.

## Состав

```
docker-compose.yml, Dockerfile, requirements.txt, .env.example
db/init.sql                    схемы и таблицы
dags/orders_segmentation.py    DAG: загрузка, проверки, порядок шагов
dags/sql/                      сборка слоёв, проверки качества, публикация
jobs/train_segments.py         RFM, стандартизация, K-Means
sql/                           запросы аналитика
scripts/                       контрольные запуски, SQL-эксперимент, сверка метрик
docs/                          схема архитектуры
data/orders.csv                исходные данные
results/                       статусы, журналы, ответы SQL, планы, замеры
```

## Связь с домашними работами

Код написан заново для экзамена, файлы из [домашних работ](https://github.com/endlessagony/modern-data-storage-technologies) не копировались. С ДЗ 2 совпадает выбор окружения: Airflow 3.1.8 с LocalExecutor и PostgreSQL 16 в Docker Compose.
