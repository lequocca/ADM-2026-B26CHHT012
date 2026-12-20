"""Đo cùng tác vụ tổng hợp sau warm-up ở một hoặc hai luồng Spark."""
import argparse
import json
from statistics import median
from time import perf_counter

from pyspark.sql import functions as F

from common import ROOT, spark_session


def benchmark(threads):
    master = f'local[{threads}]'
    spark = spark_session(f'Lab1-E1-{threads}', master=master)
    try:
        row_count = 5_000_000
        data = spark.range(row_count, numPartitions=2)
        durations = []
        for run in range(4):
            query = (
                data.withColumn('bucket', F.col('id') % 10)
                .groupBy('bucket')
                .agg(F.count('*').alias('n'), F.sum('id').alias('total_id'))
            )
            start = perf_counter()
            groups = query.collect()
            elapsed = perf_counter() - start
            assert len(groups) == 10 and all(group.n == row_count // 10 for group in groups)
            assert sum(group.total_id for group in groups) == row_count * (row_count - 1) // 2
            if run:
                durations.append(elapsed)

        result = {
            'master': spark.sparkContext.master,
            'rows': row_count,
            'input_partitions': data.rdd.getNumPartitions(),
            'shuffle_partitions': int(spark.conf.get('spark.sql.shuffle.partitions')),
            'driver_memory': spark.sparkContext.getConf().get('spark.driver.memory'),
            'warmup_runs': 1,
            'measured_seconds': durations,
            'median_seconds': median(durations),
        }
        output = ROOT / 'reports' / 'lab1' / f'lab1_e1_local{threads}.json'
        output.parent.mkdir(parents=True, exist_ok=True)
        payload = json.dumps(result, indent=2)
        output.write_text(payload, encoding='utf-8')
        print(payload)
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('threads', type=int, choices=[1, 2])
    benchmark(parser.parse_args().threads)
