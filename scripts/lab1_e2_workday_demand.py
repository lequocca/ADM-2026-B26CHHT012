"""Thống kê lượt thuê theo giờ ngày làm việc và đối chiếu với CSV gốc."""
import csv
import json
from collections import defaultdict
from math import isclose

from pyspark.sql import functions as F

from common import ROOT, spark_session


def verify_with_csv(source, spark_rows):
    observations = defaultdict(list)
    with source.open(encoding='utf-8', newline='') as handle:
        for row in csv.DictReader(handle):
            if row['workingday'] == '1':
                observations[int(row['hr'])].append(int(row['cnt']))

    assert {row['hr'] for row in spark_rows} == set(observations)
    checks = []
    for row in spark_rows:
        hour = row['hr']
        counts = observations[hour]
        expected = sum(counts) / len(counts)
        assert row['records'] == len(counts) and row['total_rentals'] == sum(counts)
        assert isclose(row['mean_rentals'], expected, rel_tol=0, abs_tol=1e-9)
        if hour in (8, 18):
            checks.append({'hr': hour, 'csv_records': len(counts), 'csv_sum': sum(counts), 'csv_mean': expected})
    return checks


def main():
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    spark = spark_session('Lab1-E2-Workday-Demand')
    try:
        demand = (
            spark.read.csv(str(source), header=True, inferSchema=True)
            .filter(F.col('workingday') == 1)
            .groupBy('hr')
            .agg(F.count('*').alias('records'), F.sum('cnt').alias('total_rentals'),
                 F.avg('cnt').alias('mean_rentals'))
            .orderBy('hr')
        )
        demand.show(24, truncate=False)
        result = [row.asDict() for row in demand.collect()]
        checks = verify_with_csv(source, result)
        print(f'Independent CSV validation passed for {len(result)} hours.')
        print(json.dumps(checks, indent=2))

        output = ROOT / 'reports' / 'lab1' / 'lab1_e2_workday_demand.json'
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps({'hours': result, 'independent_checks': checks}, indent=2), encoding='utf-8')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
