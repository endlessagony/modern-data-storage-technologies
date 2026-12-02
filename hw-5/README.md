# ДЗ 5. Распределённый K-Means на PySpark без MLlib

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

## Полный запуск

```bash
python -m src.prepare_data && python -m src.kmeans && python -m src.experiments
```
