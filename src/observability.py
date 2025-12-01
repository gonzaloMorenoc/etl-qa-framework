from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
import os

def push_dq_metrics(test_name, table_name, total_rows, missing_rows, unexpected_rows, dq_failures=0):
    """
    Envía métricas granulares de calidad de datos a InfluxDB
    """
    # Configuración igual a tu conftest.py
    url = "http://localhost:8086"
    client = InfluxDBClient(url=url, token="admin:admin", org="-")
    write_api = client.write_api(write_options=SYNCHRONOUS)
    
    # Bucket formato v1.8: "database/retention_policy"
    bucket = "etl_qa_metrics/autogen" 

    # Crear el punto de métrica
    point = Point("data_quality_detailed") \
        .tag("test_name", test_name) \
        .tag("table_name", table_name) \
        .field("rows_source", total_rows) \
        .field("rows_missing", missing_rows) \
        .field("rows_unexpected", unexpected_rows) \
        .field("dq_rule_failures", dq_failures) \
        .field("match_percentage", 100.0 * (1 - (missing_rows / total_rows)) if total_rows > 0 else 0)

    try:
        write_api.write(bucket=bucket, record=point)
        print(f" -> [Metrics Pushed] {table_name}: Missing={missing_rows}")
    except Exception as e:
        print(f"Error pushing metrics: {e}")