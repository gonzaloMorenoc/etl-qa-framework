import pytest
import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

from src.data_loader import DataLoader
from src.comparator import DataComparator
from src.quality import QualityGate
import time
from influxdb_client import InfluxDBClient, Point
from influxdb_client.client.write_api import SYNCHRONOUS
from src.contracts import ContractValidator

load_dotenv()

@pytest.fixture(scope="session")
def spark_session():
    """
    Spark Session configurada con TODOS los drivers necesarios.
    IMPORTANTE: La lista de paquetes debe estar separada por comas sin espacios extraños.
    """
    # Definimos los paquetes adicionales que no son de Delta
    extra_packages = [
        "org.postgresql:postgresql:42.6.0",
        "org.apache.hadoop:hadoop-aws:3.3.4"
    ]

    builder = SparkSession.builder \
        .appName("ETL_QA_Framework_Enterprise") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", "minioadmin")) \
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin")) \
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://localhost:9000")) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .master("local[*]")

    # Configurar Delta pasando los paquetes extra para que los combine, no los sobrescriba
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    yield spark
    spark.stop()

@pytest.fixture(scope="session")
def data_loader(spark_session):
    return DataLoader(spark_session)

@pytest.fixture(scope="session")
def comparator():
    return DataComparator()

@pytest.fixture(scope="session")
def quality_gate():
    return QualityGate()

@pytest.fixture(scope="session")
def contract_validator():
    return ContractValidator()

@pytest.fixture(scope="session")
def db_config():
    # Configuración de conexión a la BD Docker
    return {
        "url": f"jdbc:postgresql://{os.getenv('DB_HOST', 'localhost')}:{os.getenv('DB_PORT', '5432')}/{os.getenv('DB_NAME', 'datawarehouse')}",
        "user": os.getenv("DB_USER", "admin"),
        "password": os.getenv("DB_PASSWORD", "password123"),
        "driver": "org.postgresql.Driver"
    }

def pytest_terminal_summary(terminalreporter, exitstatus, config):
    """
    HOOK: Se ejecuta automáticamente al finalizar todos los tests.
    Recopila estadísticas y las envía a InfluxDB.
    """
    # 1. Recopilar métricas de la sesión de Pytest
    passed = len(terminalreporter.stats.get('passed', []))
    failed = len(terminalreporter.stats.get('failed', []))
    skipped = len(terminalreporter.stats.get('skipped', []))
    total = passed + failed + skipped
    duration = time.time() - terminalreporter._sessionstarttime

    print(f"\n[OBSERVABILITY] Métricas: Pass={passed}, Fail={failed}, Time={duration:.2f}s")

    # 2. Configuración InfluxDB (Hardcodeada para demo, idealmente en .env)
    url = "http://localhost:8086"
    token = "token-secreto" # En Influx 1.8 se usa user/pass o compatibilidad
    org = "my-org"
    bucket = "etl_qa_metrics/autogen" # database/retention_policy

    # 3. Enviar Datos
    try:
        # Nota: Para InfluxDB 1.8 usamos el cliente v2 con compatibilidad
        client = InfluxDBClient(url=url, token=f"admin:admin", org="-")
        write_api = client.write_api(write_options=SYNCHRONOUS)

        point = Point("test_execution") \
            .tag("env", "local_docker") \
            .field("passed", passed) \
            .field("failed", failed) \
            .field("duration_seconds", duration) \
            .field("total_tests", total)

        write_api.write(bucket=bucket, record=point)
        print("[OBSERVABILITY] ✅ Métricas enviadas a InfluxDB correctamente.")
        
    except Exception as e:
        print(f"[OBSERVABILITY] ⚠️ No se pudo enviar métricas a InfluxDB: {e}")