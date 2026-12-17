# Домашнее задание 7. Spark ALS на MovieLens 20M

Явные рейтинги (`implicitPrefs=False`), временное разбиение 70/15/15 внутри пользователя, подбор ALS по P@10 на проверочной части, первые 10 рекомендаций без просмотренных фильмов, базовая популярность и резервная стратегия. Итоги и выводы находятся в [report.md](report.md).

## Окружение

- Python 3.10–3.13, Java 17 или 21 (нужна для Spark).
- Библиотеки: `requirements.txt` (PySpark 4.0.1, PyYAML, pytest).
- Сданный прогон сделан на выборке 5% пользователей (`sample.user_mod: 20`, см. report.md, раздел 0). Для полного набора поставьте `user_mod: 1`.
- Все параметры заданы в `configs/config.yaml`: пути, Spark (`local[2]`, 5 ГБ драйверу), seed = 42, сетка ALS, правило выбора, порог популярности, границы групп истории.
- Замеры в `results/` получены на 2 ядрах и 7 ГБ памяти; параметры окружения записаны в `results/run_plan.json`.

## Команды: от загрузки данных до итоговой таблицы

Запуск из папки `homework_07/`.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

mkdir -p data
curl -L -o data/ml-20m.zip https://files.grouplens.org/datasets/movielens/ml-20m.zip
unzip -q data/ml-20m.zip -d data             # -> data/ml-20m/ratings.csv, README.txt

pytest -q                                    # 16 тестов на маленьких синтетических данных
python -m src.prepare                        # задание 1: разбиение и проверки
python -m src.train_als                      # задание 2: 8 запусков ALS, выбор по valid P@10
python -m src.recommend                      # задания 3, 5: списки первых 10 для тестовых пользователей
python -m src.evaluate                       # задания 4, 5: тестовые метрики и итоговая таблица
```

В Windows PowerShell первые шаги выглядят так, остальные команды те же:

```powershell
python -m venv .venv; .venv\Scripts\Activate.ps1
pip install -r requirements.txt
New-Item -ItemType Directory -Force data | Out-Null
Invoke-WebRequest https://files.grouplens.org/datasets/movielens/ml-20m.zip -OutFile data\ml-20m.zip
Expand-Archive data\ml-20m.zip -DestinationPath data
```

Итоговая таблица появляется в `results/final_table.md`. Тестовая часть читается только в `recommend.py` и `evaluate.py`, и оба скрипта падают, если нет `results/selected_config.json`, который пишет `train_als.py` после выбора на проверочной части. Если `train_als.py` прервётся, повторный запуск пропустит уже записанные в `raw_measurements.csv` конфигурации.

## Структура

```
homework_07/
  README.md              этот файл
  report.md              отчёт: решения, таблицы, ответы на вопросы задания 6
  requirements.txt, pytest.ini
  configs/config.yaml    все параметры
  dataset/               README набора (копия из архива) и условия лицензии
  src/
    common.py            конфиг, SparkSession, замер времени, запись файлов
    prepare.py           разбиение по времени и автоматические проверки
    train_als.py         план, запуски ALS, сырой журнал, выбор конфигурации
    recommend.py         ALS top-k, популярность, дополнение списков, холодный старт
    evaluate.py          формулы и расчёт метрик, покрытия, группы истории
  tests/                 pytest: разбиение, рекомендации, метрики
  results/
    split_checks.json, split_profile.json, split_example.csv     задание 1
    run_plan.json, raw_measurements.csv, validation_table.md,
    selected_config.json                                          задание 2
    top10.parquet, top10_popularity.parquet, top10_hybrid.parquet,
    recommend_summary.json                                        задания 3, 5
    metrics.json, coverage.json, final_table.md                   задания 4, 5
```

`ratings.csv` в сдачу не входит: лицензия запрещает распространять набор, его нужно скачать командой выше.
