import pytest
import yaml
import glob
import os
import allure
from src.comparator import DataComparator
from src.contracts import ContractValidator
from src.observability import push_dq_metrics

# --- 1. CARGADOR DE CONFIGURACIONES (YAML) ---
def get_test_configs():
    """
    Busca todos los archivos .yaml en la carpeta configs/
    Retorna una lista de configuraciones para parametrizar el test.
    """
    config_files = glob.glob("configs/*.yaml")
    configs = []
    for file in config_files:
        with open(file, "r") as f:
            config = yaml.safe_load(f)
            # Usamos el nombre del archivo como ID del test case
            configs.append(pytest.param(config, id=os.path.basename(file)))
    return configs

# --- 2. HELPER: SIMULACIÓN DE ESTADO DE LA DB (MOCK) ---
def setup_mock_db_state(spark, db_config, config_yaml):
    """
    Prepara el entorno: Lee el archivo source definido en el YAML
    y lo escribe en la base de datos Target simulando que el ETL corrió.
    """
    # 1. Leer el archivo Source real (Raw)
    source_path = config_yaml["source"]["path"]
    # Nota: Aquí usamos inferSchema=False implícitamente al no ponerlo, o True si se requiere.
    # Para consistencia con el DataLoader, lo leemos como String (sin inferir) para el Mock.
    df_source = spark.read.option("header", True).csv(source_path)
    
    # 2. Simular Lógica del ETL (Transformación)
    # Aplicamos el filtro definido en el YAML (ej: status != REJECTED)
    filter_rule = config_yaml["transformation_logic"]["filter_rule"]
    df_mock_target = df_source.filter(filter_rule)

    # 3. Escribir en Postgres (Target Simulado)
    table_name = config_yaml["target"]["table_name"]
    
    df_mock_target.write \
        .format("jdbc") \
        .option("url", db_config["url"]) \
        .option("dbtable", table_name) \
        .option("user", db_config["user"]) \
        .option("password", db_config["password"]) \
        .option("driver", db_config["driver"]) \
        .mode("overwrite") \
        .save()

# --- 3. HELPER PARA REPORTE CSV (Python 3.12+ compatible) ---
def spark_to_csv_string(df, limit=50):
    """
    Convierte un DataFrame de Spark a string CSV sin usar Pandas.
    Evita errores de distutils en versiones nuevas de Python.
    """
    rows = df.limit(limit).collect()
    if not rows: 
        return ""
    header = ",".join(df.columns)
    # Convertir cada fila a string, manejando nulos como 'None' o vacío
    data = "\n".join([",".join([str(c) if c is not None else "" for c in row]) for row in rows])
    return header + "\n" + data

# --- 4. MOTOR DE TEST DATA DRIVEN (CORE) ---
@pytest.mark.parametrize("config", get_test_configs())
def test_engine_execution(spark_session, data_loader, quality_gate, contract_validator, db_config, config):
    """
    Motor principal: Ejecuta una prueba E2E completa basada en un archivo YAML.
    Pasos:
    1. Setup Mock DB
    2. Load Source (S3/Delta/CSV)
    3. Data Contracts (Validación de Esquema Estricto)
    4. Data Quality Gates (Validación de Reglas de Negocio)
    5. Load Target (JDBC)
    6. Comparación (Schema & Data Hashing)
    7. Reporte
    """
    
    # --- A. METADATOS DEL REPORTE ---
    allure.dynamic.feature("Data Driven ETL Verification")
    allure.dynamic.story(config["test_name"])
    allure.dynamic.description(config["description"])
    
    # --- B. SETUP (Preparar entorno) ---
    setup_mock_db_state(spark_session, db_config, config)

    # --- C. FASE DE CARGA (SOURCE) ---
    with allure.step(f"Cargando Source ({config['source']['format']})"):
        # Usa el loader inteligente (S3, Delta, Time Travel, CSV Raw)
        df_source = data_loader.load_source(config["source"])

    # --- D. FASE DE DATA CONTRACTS (NUEVO - GOBERNANZA) ---
    # Validamos que el esquema físico coincida con el contrato JSON antes de cualquier otra cosa.
    if "data_contract" in config:
        with allure.step("Validando Data Contract"):
            is_compliant, contract_errors = contract_validator.validate(df_source, config["data_contract"])
            
            if not is_compliant:
                error_msg = "DATA CONTRACT BROKEN:\n" + "\n".join(contract_errors)
                allure.attach(error_msg, name="contract_failures.txt", attachment_type=allure.attachment_type.TEXT)
                # Fallo bloqueante: Si rompe el contrato, no seguimos.
                pytest.fail(f"El esquema del source no cumple el contrato definido. \n{error_msg}")

    # --- E. FASE DE DATA QUALITY (SHIFT-LEFT) ---
    # Antes de reconciliar, validamos que el source no sea basura a nivel de datos.
    with allure.step("Ejecutando Data Quality Gates"):
        dq_rules = config.get("dq_rules", [])
        if dq_rules:
            is_valid, dq_errors = quality_gate.validate(df_source, dq_rules)
            
            if not is_valid:
                error_text = "ERRORES DE CALIDAD DETECTADOS:\n" + "\n".join(dq_errors)
                allure.attach(error_text, name="dq_failures.txt", attachment_type=allure.attachment_type.TEXT)
                pytest.fail(f"Data Quality Gate Failed: {len(dq_errors)} reglas violadas (ver adjunto).")
        else:
            allure.attach("No rules defined", name="dq_info", attachment_type=allure.attachment_type.TEXT)

    # --- F. FASE DE TRANSFORMACIÓN Y CARGA TARGET ---
    # Calcular Expected Result (Aplicando lógica de negocio del YAML)
    filter_sql = config["transformation_logic"]["filter_rule"]
    df_expected = df_source.filter(filter_sql)
    
    # Cargar Actual Result (Desde DB Target)
    df_actual = data_loader.load_sql_target(
        config["target"]["table_name"],
        db_config["url"],
        {"user": db_config["user"], "password": db_config["password"], "driver": db_config["driver"]}
    )

    # --- G. FASE DE COMPARACIÓN ---
    comparator = DataComparator()
    
    # Normalización (Importante para evitar falsos positivos por mayúsculas/minúsculas)
    df_expected = comparator.normalize_schema(df_expected)
    df_actual = comparator.normalize_schema(df_actual)

    # 1. Validación de Esquema
    with allure.step("Comparando Esquemas"):
        schema_res = comparator.compare_schemas(df_expected, df_actual)
        allow_drift = config.get("expected_behavior", {}).get("allow_schema_drift", False)
        
        if not allow_drift:
            assert schema_res["match"], f"Schema Drift Detectado: {schema_res}"

    # 2. Validación de Datos (Hashing Strategy)
    with allure.step("Comparando Datos (Hashing)"):
        pk = config["target"]["key_columns"][0]
        missing, unexpected = comparator.get_discrepancies_fast(df_expected, df_actual, key_col=pk)
        
        count_missing = missing.count()
        count_unexpected = unexpected.count()
        count_total = df_expected.count()

        push_dq_metrics(
            test_name=config["test_name"],
            table_name=config["target"]["table_name"],
            total_rows=count_total,
            missing_rows=count_missing,
            unexpected_rows=count_unexpected,
            dq_failures=0 # Aquí podríamos sumar los fallos de Great Expectations si los extraemos
        )

    # --- H. REPORTING Y ASSERT FINAL ---
    # Adjuntar evidencias si hay fallos
    if count_missing > 0:
        csv_data = spark_to_csv_string(missing)
        allure.attach(csv_data, name="missing_records.csv", attachment_type=allure.attachment_type.CSV)
        
    if count_unexpected > 0:
        csv_data = spark_to_csv_string(unexpected)
        allure.attach(csv_data, name="unexpected_records.csv", attachment_type=allure.attachment_type.CSV)

    # Construir mensaje de error
    errors = []
    if count_missing > 0: errors.append(f"Pérdida de datos: Faltan {count_missing} registros en destino.")
    if count_unexpected > 0: errors.append(f"Datos corruptos: Sobran {count_unexpected} registros en destino.")

    # El Test pasa solo si la lista de errores está vacía
    assert not errors, " || ".join(errors)