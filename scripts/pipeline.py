from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import duckdb
import matplotlib.pyplot as plt
import polars as pl


if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")


RAW_SCHEMA = {
    "id": pl.Utf8,
    "timestamp": pl.Datetime(time_zone="UTC"),
    "station_id": pl.Utf8,
    "field_id": pl.Utf8,
    "crop": pl.Utf8,
    "source_type": pl.Utf8,
    "soil_moisture_pct": pl.Float64,
    "air_temperature_c": pl.Float64,
    "air_humidity_pct": pl.Float64,
    "rainfall_mm": pl.Float64,
    "wind_speed_m_s": pl.Float64,
    "battery_voltage": pl.Float64,
    "signal_strength_dbm": pl.Int64,
    "needs_irrigation": pl.Boolean,
}


def load_jsonl(raw_dir: Path) -> pl.DataFrame:
    files = sorted(raw_dir.glob("*.jsonl"))
    if not files:
        raise FileNotFoundError(f"No .jsonl files found in {raw_dir}")

    frames = [pl.read_ndjson(path) for path in files]
    df = pl.concat(frames, how="diagonal")
    print("\nTASK 4. First 5 rows")
    print(df.head(5))
    print("\nTASK 4. Schema")
    print(df.schema)
    print(f"\nRows: {df.height}, columns: {df.width}")
    print("\nNull counts")
    print(df.null_count())
    return df


def clean_data(df: pl.DataFrame) -> pl.DataFrame:
    print("\nTASK 5. Cleaning and validation steps")
    print("1. Drop duplicate records by id.")
    print("2. Parse timestamp and cast numeric/boolean fields to expected types.")
    print("3. Fill optional warning arrays with an empty list.")
    print("4. Remove physically impossible measurements.")
    print("5. Fill missing rainfall with 0 and missing signal strength with -100 dBm.")

    cleaned = (
        df.unique(subset=["id"], keep="first")
        .with_columns(
            pl.col("timestamp").str.to_datetime(strict=False, time_zone="UTC").alias("timestamp")
            if df.schema.get("timestamp") == pl.Utf8
            else pl.col("timestamp"),
            pl.col("soil_moisture_pct").cast(pl.Float64, strict=False),
            pl.col("air_temperature_c").cast(pl.Float64, strict=False),
            pl.col("air_humidity_pct").cast(pl.Float64, strict=False),
            pl.col("rainfall_mm").cast(pl.Float64, strict=False).fill_null(0.0),
            pl.col("wind_speed_m_s").cast(pl.Float64, strict=False),
            pl.col("battery_voltage").cast(pl.Float64, strict=False),
            pl.col("signal_strength_dbm").cast(pl.Int64, strict=False).fill_null(-100),
            pl.col("needs_irrigation").cast(pl.Boolean, strict=False).fill_null(False),
        )
        .filter(
            pl.col("timestamp").is_not_null()
            & pl.col("station_id").is_not_null()
            & pl.col("field_id").is_not_null()
            & pl.col("soil_moisture_pct").is_between(0, 100)
            & pl.col("air_humidity_pct").is_between(0, 100)
            & pl.col("air_temperature_c").is_between(-60, 65)
            & (pl.col("rainfall_mm") >= 0)
            & (pl.col("wind_speed_m_s") >= 0)
            & pl.col("battery_voltage").is_between(0, 6)
        )
        .sort("timestamp")
    )

    print(f"Rows before cleaning: {df.height}")
    print(f"Rows after cleaning: {cleaned.height}")
    print("\nNull counts after cleaning")
    print(cleaned.null_count())
    return cleaned


def aggregate_polars(df: pl.DataFrame) -> tuple[pl.DataFrame, float]:
    start = time.perf_counter()
    result = (
        df.group_by(["field_id", "crop"])
        .agg(
            pl.col("rainfall_mm").sum().alias("sum_rainfall_mm"),
            pl.col("soil_moisture_pct").mean().alias("avg_soil_moisture_pct"),
            pl.col("air_temperature_c").min().alias("min_air_temperature_c"),
            pl.col("air_temperature_c").max().alias("max_air_temperature_c"),
            pl.len().alias("count_readings"),
        )
        .sort("avg_soil_moisture_pct")
    )
    elapsed = time.perf_counter() - start

    print("\nTASK 6. Aggregation by field and crop")
    print(result)
    print(f"Polars aggregation time: {elapsed:.6f} sec")
    return result, elapsed


def save_parquet(df: pl.DataFrame, parquet_path: Path) -> None:
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    df.write_parquet(parquet_path)
    print(f"\nTASK 7. Cleaned data saved to {parquet_path}")


def analyze_duckdb(parquet_path: Path) -> tuple[pl.DataFrame, float]:
    query = f"""
        SELECT
            field_id,
            crop,
            COUNT(*) AS count_readings,
            SUM(rainfall_mm) AS sum_rainfall_mm,
            AVG(soil_moisture_pct) AS avg_soil_moisture_pct,
            MIN(air_temperature_c) AS min_air_temperature_c,
            MAX(air_temperature_c) AS max_air_temperature_c
        FROM read_parquet('{parquet_path.as_posix()}')
        WHERE battery_voltage >= 3.2
        GROUP BY field_id, crop
        ORDER BY avg_soil_moisture_pct ASC
    """
    start = time.perf_counter()
    relation = duckdb.sql(query)
    rows = relation.fetchall()
    result = pl.DataFrame(rows, schema=relation.columns, orient="row")
    elapsed = time.perf_counter() - start

    print("\nTASK 8. DuckDB SQL result")
    print(result)
    print(f"DuckDB query time: {elapsed:.6f} sec")
    return result, elapsed


def visualize(df: pl.DataFrame, out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    hourly = (
        df.with_columns(pl.col("timestamp").dt.truncate("1h").alias("hour"))
        .group_by("hour")
        .agg(pl.col("soil_moisture_pct").mean().alias("avg_soil_moisture_pct"))
        .sort("hour")
    )
    plt.figure(figsize=(10, 5))
    plt.plot(hourly["hour"], hourly["avg_soil_moisture_pct"], marker="o")
    plt.title("Average soil moisture over time")
    plt.xlabel("Hour")
    plt.ylabel("Soil moisture, %")
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    time_series_path = out_dir / "soil_moisture_time_series.png"
    plt.savefig(time_series_path, dpi=160)
    plt.close()

    plt.figure(figsize=(8, 5))
    plt.hist(df["air_temperature_c"], bins=20, edgecolor="black")
    plt.title("Air temperature distribution")
    plt.xlabel("Air temperature, C")
    plt.ylabel("Readings")
    plt.tight_layout()
    histogram_path = out_dir / "air_temperature_histogram.png"
    plt.savefig(histogram_path, dpi=160)
    plt.close()

    print("\nTASK 9. Visualizations saved")
    print(time_series_path)
    print(histogram_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Polars, Parquet, DuckDB and visualization pipeline for agro sensor data.")
    parser.add_argument("--raw-dir", type=Path, default=Path("data/raw"))
    parser.add_argument("--parquet", type=Path, default=Path("data/processed/agro_readings_clean.parquet"))
    parser.add_argument("--charts", type=Path, default=Path("reports/figures"))
    args = parser.parse_args()

    df = load_jsonl(args.raw_dir)
    cleaned = clean_data(df)
    _, polars_time = aggregate_polars(cleaned)
    save_parquet(cleaned, args.parquet)
    _, duckdb_time = analyze_duckdb(args.parquet)
    visualize(cleaned, args.charts)

    print("\nPerformance comparison")
    print(f"Polars aggregation: {polars_time:.6f} sec")
    print(f"DuckDB over Parquet: {duckdb_time:.6f} sec")


if __name__ == "__main__":
    main()
