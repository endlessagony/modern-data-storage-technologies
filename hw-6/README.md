# Домашнее задание 6. Распределённые линейные модели и деревья

Окружение: Python 3.11+, Java 17, `pip install pyspark==3.5.3 numpy pytest matplotlib`.
Все параметры, сетки, порог и ресурсы лежат в `configs/experiment.json` и фиксируются до запуска.
Скрипты запускаются из папки `src/`.

```bash
cd src
# 1. Данные: 10 млн строк по схеме семинара 9 + стабильное разбиение по xxhash64(id)
python prepare_data.py                 # по умолчанию rows=10_000_000; для быстрой проверки: --rows 500000
# 2. Тесты (6 групп из задания 2 + остановка по NaN)
python -m pytest ../tests -q
# 3. Модели (каждая пишет прогноз на test в results/pred/<model>, времена в raw_measurements.csv)
python distributed_logreg.py           # свой SGD: сетка шагов/L2, журнал, повторы финального обучения
python train_spark_logreg.py           # контрольная Spark ML LogisticRegression
python train_random_forest.py          # RandomForestClassifier: сетка на valid, стадии Spark
# 4. Общий отчёт: одна тестовая часть, общий код метрик, медианы времени
python evaluate.py                     # -> results/metrics.json, comparison_table.md, threshold_effect.csv
python plot_curve.py                   # -> results/learning_curve.png
```

Перед повторным полным прогоном удалите `results/raw_measurements.csv`, иначе замеры допишутся к старым.

## Что где лежит

| Файл | Содержимое |
|---|---|
| `results/data_profile.json` | схема, версия схемы, seed, строки и доля класса 1 по частям |
| `results/sgd_experiments.csv` | все конфигурации SGD: шаг, L2, итерации, причина остановки, valid-метрики |
| `results/learning_curve.csv` | iteration, train_loss, validation_loss, pr_auc, elapsed_seconds для всех запусков |
| `results/rf_grid.csv` | все конфигурации леса с valid-метриками и временем |
| `results/rf_spark_stages.csv` | стадии одного обучения леса из REST API Spark UI |
| `results/raw_measurements.csv` | сырые времена: модель, этап (fit/predict/tuning), повтор, ресурсы |
| `results/model_params.json` | параметры и коэффициенты выбранных моделей, важности признаков |
| `results/metrics.json` | итоговые метрики на test + отпечаток тестовой части |
| `results/report.md` | отчёт |
