"""Khảo sát dữ liệu Bike Sharing và lưu kết quả có thể đối chiếu."""
import json

from common import ROOT, spark_session


def main():
    source = ROOT / 'data' / 'raw' / 'hour.csv'
    output = ROOT / 'reports' / 'lab1' / 'lab1_exploration.json'
    metrics = ('temp', 'hum', 'windspeed', 'cnt')
    spark = spark_session('Lab1-BikeSharing-Exploration')

    try:
        data = spark.read.csv(str(source), header=True, inferSchema=True)
        data.printSchema()
        sample = data.limit(10)
        sample.show(10, truncate=False)
        rows = data.count()
        columns = len(data.columns)
        print(f'Number of rows: {rows}')
        print(f'Number of columns: {columns}')

        descriptive = data.select(*metrics).describe()
        descriptive.show(truncate=False)
        result = {
            'source': source.relative_to(ROOT).as_posix(),
            'rows': rows,
            'columns': columns,
            'spark_schema': data.schema.jsonValue()['fields'],
            'sample': [row.asDict() for row in sample.collect()],
            'descriptive': [row.asDict() for row in descriptive.collect()],
        }
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2, default=str), encoding='utf-8')
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
