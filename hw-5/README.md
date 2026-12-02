# ДЗ 5. Распределённый K-Means на PySpark без MLlib

Свой K-Means (Lloyd) на RDD-блоках numpy, k-means++ и случайная инициализация, выбор k, сравнение со Spark ML KMeans и разбор BIRCH/DBSCAN. Данные: минутные замеры электропотребления одного дома (UCI, 2 075 259 строк). Постановка, результаты и выводы описаны в [report.md](report.md).

## Окружение

- Python 3.11+ (проверено на 3.13), Java 17 или 21 (проверено на OpenJDK 21).
- Пакеты с точными версиями в `requirements.txt`, главный из них `pyspark==4.0.1`.
- Spark в локальном режиме `local[2]`, `spark.driver.memory=4g`, 8 разделов (`configs/kmeans.yaml`).
- Проверено на Linux. На Windows для записи Parquet нужны `winutils.exe` и `HADOOP_HOME`, поэтому проще запускать в WSL2.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Данные

```bash
python -m src.prepare_data
```

Скрипт скачивает архив (20 МБ) в `data/raw/`, сверяет SHA-256 с `configs/data.yaml`, чистит и масштабирует данные и пишет:

- `data/prepared.parquet`, подготовленный набор (в репозиторий не входит);
- `results/data_profile.json`, профиль: число строк, размерность, разделы, статистика признаков, параметры масштабирования, корреляции;
- `tests/data/control.csv`, контрольный набор из 10 000 строк для точных тестов.

Контрольная сумма контрольного набора: `sha256 = ead04b553effd76f9673367541d75c637c1965e082e12975fa7c41be5552e46d`. Повторный запуск даёт тот же файл байт в байт, это проверяет тест `test_control_set_checksum`.

Источник: [UCI ML Repository, dataset 235](https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption), лицензия CC BY 4.0. Скачивание идёт с зеркала оригинального архива на GitHub (`jbrownlee/Datasets`), его подлинность проверяет SHA-256.

## Тесты

```bash
python -m pytest
```

19 тестов, около минуты. Они покрывают все восемь групп из задания и проверяют обработку пропусков и масштабирование.

## Полный запуск

```bash
python -m src.prepare_data && python -m src.kmeans && python -m src.experiments
```

| Шаг | Что делает | Время на 2 ядрах |
|---|---|---|
| `src.prepare_data` | данные, профиль, контрольный набор | ~1 мин |
| `src.kmeans` | основной запуск с параметрами из `configs/kmeans.yaml` | ~1 мин |
| `src.experiments` | задания 4–6 и графики | ~50 мин |

Отдельные этапы экспериментов: `python -m src.experiments elbow select init interpret mllib structure plots`. Этап `select` берёт центры из `elbow`, этапы `interpret` и `structure` используют результат `src.kmeans`, а `plots` рисует все графики из уже сохранённых CSV.

## Выходные файлы

| Файл | Содержание |
|---|---|
| `results/data_profile.json` | профиль данных (задание 1) |
| `results/centers.json` | центры основного запуска в масштабированных и исходных единицах, размеры кластеров, итоговое WCSS |
| `results/history.csv` | `iteration, wcss, center_shift, elapsed_seconds, assigned, empty_clusters` |
| `results/partial_states_example.json` | частичные состояния каждого раздела и проверка суммы счётчиков |
| `data/predictions.parquet` | назначения `id, cluster, sq_dist`, строит `python -m src.kmeans` |
| `results/init_comparison.csv`, `init_summary.csv` | random и k-means++ на 5 seed |
| `results/elbow_runs.csv`, `elbow.csv` | WCSS для k = 2…10, по 5 seed |
| `results/k_selection_runs.csv`, `k_selection.csv`, `k_stability.csv` | силуэт и ARI между seed для k = 5, 6, 7 |
| `results/cluster_profile.csv`, `cluster_hours.csv` | интерпретация кластеров |
| `results/raw_measurements.csv` | сырые замеры сравнения с MLlib: прогрев и 15 измерений на реализацию |
| `results/mllib_summary.csv` | сводная таблица сравнения |
| `results/k_distance.csv`, `dbscan_control.csv`, `birch_control.csv` | измерения для BIRCH и DBSCAN |
| `results/plots/*.png` | графики, у каждого есть CSV с исходными значениями |