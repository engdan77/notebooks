#!/usr/bin/env python3
# /// script
# requires-python = ">=3.12"
# dependencies = ["polars==1.29.0"]
# ///

"""Precompute the small, browser-friendly records used by the mobile dashboard."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
from pathlib import Path
from typing import Any

import polars as pl


REPO_ROOT = Path(__file__).resolve().parents[1]
APP_DIR = REPO_ROOT / "apps"
PUBLIC_DIR = APP_DIR / "public"
GARMIN_COLUMNS = [
    "dt",
    "activityType.typeKey",
    "distance",
    "duration",
    "secsInZone1",
    "secsInZone2",
    "secsInZone3",
    "secsInZone4",
    "secsInZone5",
]
EXERCISES = [
    "Barbell Bench Press",
    "Barbell Squat",
    "Barbell Deadlift",
    "Barbell Preacher Curl",
]


def iso_date(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value.date().isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    return str(value)[:10]


def finite_number(value: Any, scale: float = 1.0) -> float | None:
    if value is None:
        return None
    number = float(value) * scale
    if not math.isfinite(number):
        return None
    return round(number, 3)


def source_stats(frame: pl.DataFrame | None) -> dict[str, Any]:
    if frame is None or frame.is_empty():
        return {"min": None, "max": None, "rows": 0}
    minimum, maximum = frame.select(
        pl.col("dt").min().alias("min_dt"),
        pl.col("dt").max().alias("max_dt"),
    ).row(0)
    return {"min": iso_date(minimum), "max": iso_date(maximum), "rows": frame.height}


def read_frame(path: Path, columns: list[str]) -> pl.DataFrame | None:
    if not path.is_file():
        return None
    return pl.read_parquet(path, columns=columns)


def metric_series(apple: pl.DataFrame, metric: str) -> list[dict[str, Any]]:
    frame = (
        apple.filter(pl.col("metric") == metric)
        .group_by("dt")
        .agg(pl.col("value").mean().alias("value"))
        .sort("dt")
        .select(
            pl.col("dt").cast(pl.Date).dt.strftime("%Y-%m-%d").alias("date"),
            "value",
        )
    )
    return [
        {"date": row["date"], "value": finite_number(row["value"])}
        for row in frame.iter_rows(named=True)
        if row["date"] is not None and row["value"] is not None
    ]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()

    garmin_frame = read_frame(PUBLIC_DIR / "all_health_garmin.parquet", GARMIN_COLUMNS)
    apple_frame = read_frame(PUBLIC_DIR / "apple_health.parquet", ["dt", "metric", "value"])
    gym_frame = read_frame(PUBLIC_DIR / "jefit_health.parquet", ["dt", "excercise", "rep_max"])

    garmin_rows: list[dict[str, Any]] = []
    if garmin_frame is not None:
        for row in garmin_frame.iter_rows(named=True):
            date = iso_date(row["dt"])
            if date is None:
                continue
            garmin_rows.append(
                {
                    "date": date,
                    "type": row["activityType.typeKey"],
                    "distanceKm": finite_number(row["distance"], 0.001),
                    "durationSeconds": finite_number(row["duration"]),
                    "zonesSeconds": [
                        finite_number(row[f"secsInZone{zone}"])
                        for zone in range(1, 6)
                    ],
                }
            )

    apple_data: dict[str, list[dict[str, Any]]] = {
        "systolic": [],
        "diastolic": [],
        "weight": [],
        "bodyFat": [],
        "walkingRunning": [],
    }
    if apple_frame is not None:
        apple_data["systolic"] = metric_series(apple_frame, "bloodpressuresystolic")
        apple_data["diastolic"] = metric_series(apple_frame, "bloodpressurediastolic")
        apple_data["weight"] = metric_series(apple_frame, "bodymass")
        apple_data["bodyFat"] = metric_series(apple_frame, "bodyfatpercentage")
        walking = (
            apple_frame.filter(pl.col("metric") == "distancewalkingrunning")
            .with_columns(pl.col("dt").cast(pl.Date).alias("day"))
            .group_by("day")
            .agg(pl.col("value").sum().alias("value"))
            .sort("day")
            .select(pl.col("day").dt.strftime("%Y-%m-%d").alias("date"), "value")
        )
        apple_data["walkingRunning"] = [
            {"date": row["date"], "value": finite_number(row["value"])}
            for row in walking.iter_rows(named=True)
            if row["date"] is not None and row["value"] is not None
        ]

    gym_data: dict[str, Any] = {"days": [], "monthlyMax": []}
    if gym_frame is not None:
        gym_data["days"] = [
            iso_date(row["day"])
            for row in (
                gym_frame.select(pl.col("dt").cast(pl.Date).alias("day"))
                .unique()
                .sort("day")
                .iter_rows(named=True)
            )
            if row["day"] is not None
        ]
        monthly = (
            gym_frame.filter(pl.col("excercise").is_in(EXERCISES))
            .with_columns(pl.col("dt").dt.truncate("1mo").alias("month"))
            .group_by(["month", "excercise"])
            .agg(pl.col("rep_max").round(0).max().alias("repMax"))
            .sort(["month", "excercise"])
        )
        gym_data["monthlyMax"] = [
            {
                "date": iso_date(row["month"]),
                "exercise": row["excercise"],
                "repMax": finite_number(row["repMax"]),
            }
            for row in monthly.iter_rows(named=True)
            if row["month"] is not None and row["repMax"] is not None
        ]

    payload = {
        "schemaVersion": 1,
        "sources": {
            "garmin": source_stats(garmin_frame),
            "apple": source_stats(apple_frame),
            "gym": source_stats(gym_frame),
        },
        "garmin": garmin_rows,
        "apple": apple_data,
        "gym": gym_data,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    args.output.write_text(encoded, encoding="utf-8")
    print(f"Wrote {args.output} ({len(encoded.encode('utf-8')):,} bytes)")
    print(
        "Precomputed records: "
        f"Garmin={len(garmin_rows)}, "
        f"Apple BP={len(apple_data['systolic']) + len(apple_data['diastolic'])}, "
        f"Apple weight/fat={len(apple_data['weight']) + len(apple_data['bodyFat'])}, "
        f"walking={len(apple_data['walkingRunning'])}, "
        f"gym={len(gym_data['monthlyMax'])}"
    )


if __name__ == "__main__":
    main()
