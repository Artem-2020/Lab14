Орехов Артем Алексеевич, группа 221331, Лабораторная работа 14, Вариант 29, Сложность средняя
# Сбор и анализ сельхозданных

Проект выполняет 10 заданий лабораторной работы для предметной области **сбор и анализ сельхозданных**. Источник данных адаптирован под **полевые датчики и метеостанции**: влажность почвы, температура воздуха, влажность воздуха, осадки, скорость ветра, заряд батареи и уровень сигнала.

## Архитектура конвейера

```text
Go-сборщик -> JSONL-файлы -> Polars -> очистка/агрегация -> Parquet -> DuckDB SQL -> графики
```

## Структура

```text
cmd/collector/main.go          # задания 1-3: сборщик, буферизация, graceful shutdown
scripts/pipeline.py            # задания 4-9: импорт, очистка, анализ, Parquet, DuckDB, графики
data/raw/*.jsonl               # сырые данные, по одному JSON-объекту на строку
data/processed/*.parquet       # очищенные данные
reports/figures/*.png          # визуализации
README.md                      # задание 10
```

## 1. Go-сборщик данных

Сборщик запускает отдельную горутину для каждой станции:

- `FS-101`, `FS-102` - полевые датчики;
- `MS-201`, `MS-202` - метеостанции.

Каждая горутина с заданным интервалом генерирует запись телеметрии и отправляет ее в общий канал. Данные сохраняются в формате JSON Lines: каждый объект записывается отдельной строкой.

Запуск:

```powershell
go run ./cmd/collector -duration 20s -interval 300ms -buffer 100 -batch 25 -flush 3s
```

Результат появится в `data/raw/agro_readings_YYYYMMDD_HHMMSS.jsonl`.

## 2. Буферизация и пакетная запись

В сборщике используется буферизированный канал:

```go
readings := make(chan Reading, bufferSize)
```

Запись выполняется пакетами: файл сбрасывается на диск, когда накоплено `N` записей (`-batch`) или прошло `T` секунд (`-flush`). Это снижает количество операций ввода-вывода.

## 3. Graceful shutdown

Программа обрабатывает `SIGINT` и `SIGTERM`. При завершении:

1. контекст отменяется;
2. горутины станций перестают собирать данные;
3. канал закрывается;
4. writer дописывает текущий пакет;
5. файл корректно закрывается.

Остановить вручную можно через `Ctrl+C`.

## 4-9. Python-конвейер

Установка зависимостей:

```powershell
python -m pip install -r requirements.txt
```

Запуск анализа:

```powershell
python scripts/pipeline.py
```

Скрипт выполняет:

- загрузку `.jsonl` в `Polars DataFrame`;
- вывод первых 5 строк, схемы, числа строк и пропусков;
- очистку: удаление дублей, приведение типов, обработку пропусков, фильтрацию невозможных значений;
- агрегацию по `field_id` и `crop` с `SUM`, `AVG`, `MIN`, `MAX`, `COUNT`;
- сохранение очищенных данных в `data/processed/agro_readings_clean.parquet`;
- SQL-анализ через DuckDB по Parquet-файлу;
- сравнение времени выполнения агрегации Polars и DuckDB;
- сохранение двух графиков в `reports/figures`.

## Пример SQL-запроса DuckDB

```sql
SELECT
    field_id,
    crop,
    COUNT(*) AS count_readings,
    SUM(rainfall_mm) AS sum_rainfall_mm,
    AVG(soil_moisture_pct) AS avg_soil_moisture_pct,
    MIN(air_temperature_c) AS min_air_temperature_c,
    MAX(air_temperature_c) AS max_air_temperature_c
FROM read_parquet('data/processed/agro_readings_clean.parquet')
WHERE battery_voltage >= 3.2
GROUP BY field_id, crop
ORDER BY avg_soil_moisture_pct ASC;
```

## Графики

После запуска `scripts/pipeline.py` будут созданы:

- `reports/figures/soil_moisture_time_series.png` - временной ряд средней влажности почвы;
- `reports/figures/air_temperature_histogram.png` - гистограмма распределения температуры воздуха.

## Полный порядок запуска

```powershell
go run ./cmd/collector -duration 20s -interval 300ms -buffer 100 -batch 25 -flush 3s
python -m pip install -r requirements.txt
python scripts/pipeline.py
```

Если нужно собрать больше данных, увеличьте `-duration` или укажите `-duration 0`, чтобы сборщик работал до `Ctrl+C`.
