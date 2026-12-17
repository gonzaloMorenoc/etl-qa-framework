# Framework de Automatización de QA para ETL (Data-Centric)

Este proyecto establece una arquitectura de pruebas automatizadas diseñada para validar pipelines de datos (ETL/ELT) en entornos Big Data. A diferencia de las pruebas unitarias tradicionales, este framework se centra en la validación de datos (Data-Centric Testing), asegurando la integridad, completitud y calidad de la información desde el origen (Source) hasta el destino (Target).

La arquitectura soporta la ejecución guiada por configuración (YAML), validaciones de calidad intrínseca (Great Expectations) y compatibilidad con entornos Cloud (AWS S3, Delta Lake).

## Capacidades Principales

  * **Arquitectura Data-Driven (YAML):** La definición de las pruebas está desacoplada del código. Los casos de prueba se definen en archivos YAML, permitiendo escalar la cobertura sin necesidad de escribir nuevos scripts en Python.
  * **Data Quality Gates (Shift-Left):** Integración con **Great Expectations** para validar la calidad de los datos en el origen antes de proceder con la reconciliación. Esto permite detectar datos sucios ("Garbage In") antes de que afecten al destino.
  * **Soporte Multi-Formato y Cloud:** Capacidad para leer datos desde CSV, Parquet y **Delta Lake** (incluyendo Time Travel). Soporte nativo para sistemas de archivos distribuidos como AWS S3 (s3a://).
  * **Reconciliación de Alto Rendimiento:** Utiliza Apache Spark y estrategias de hashing (SHA-256) para comparar volúmenes masivos de datos entre sistemas heterogéneos (ej. Archivos Raw vs Base de Datos Relacional).
  * **Reporting Avanzado:** Generación automática de reportes con **Allure**, incluyendo evidencia detallada (archivos CSV) de los registros faltantes o discrepantes.

## Stack Tecnológico

  * **Lenguaje:** Python 3.9+
  * **Motor de Procesamiento:** Apache Spark (PySpark) 3.5.0
  * **Data Quality:** Great Expectations
  * **Almacenamiento/Formatos:** Delta Lake, AWS S3, PostgreSQL
  * **Test Runner:** Pytest
  * **Reporting:** Allure Framework
  * **Infraestructura:** Docker & Docker Compose

## Prerrequisitos

Para ejecutar este framework en un entorno local, asegúrese de tener instalado:

1.  **Java 11 (OpenJDK):** Requerido por Apache Spark.
2.  **Python 3.9+:** Intérprete base.
3.  **Docker:** Para levantar la base de datos de destino simulada (PostgreSQL).
4.  **Allure CLI:** Para visualizar los reportes de ejecución.

## Estructura del Proyecto

```text
etl-qa-framework/
├── configs/                # Definición de Test Cases (YAML)
│   └── test_transactions.yaml
├── data/                   # Datos de prueba locales (Source)
├── src/
│   ├── comparator.py       # Lógica de comparación (Hashing & Schema)
│   ├── data_loader.py      # Abstracción de lectura (S3, Delta, JDBC)
│   └── quality.py          # Motor de Data Quality (Great Expectations)
├── tests/
│   ├── conftest.py         # Configuración de Spark Session y Fixtures
│   └── test_data_driven.py # Motor de ejecución de pruebas dinámicas
├── .env                    # Variables de entorno (Credenciales)
├── docker-compose.yml      # Infraestructura efímera
├── pytest.ini              # Configuración de Pytest
└── requirements.txt        # Dependencias del proyecto
```

## Configuración e Instalación

1.  **Clonar el repositorio y crear entorno virtual:**

    ```bash
    git clone https://github.com/gonzaloMorenoc/etl-qa-framework.git
    cd etl-qa-framework
    python -m venv .venv
    source .venv/bin/activate
    ```

2.  **Instalar dependencias:**

    Se han ajustado las versiones para garantizar compatibilidad binaria (específicamente NumPy \< 2.0).

    ```bash
    pip install -r requirements.txt
    ```

3.  **Configurar Variables de Entorno:**

    Cree un archivo `.env` en la raíz del proyecto para gestionar secretos y configuraciones de conexión.

    ```ini
    # Base de Datos Target (Postgres)
    DB_HOST=localhost
    DB_PORT=5432
    DB_NAME=datawarehouse
    DB_USER=admin
    DB_PASSWORD=password123

    # Configuración AWS / MinIO (Para S3)
    AWS_ACCESS_KEY_ID=minioadmin
    AWS_SECRET_ACCESS_KEY=minioadmin
    S3_ENDPOINT=http://localhost:9000
    ```

4.  **Levantar Infraestructura Local:**

    ```bash
    docker-compose up -d
    ```

## Definición de Pruebas (YAML)

Para agregar una nueva prueba, cree un archivo `.yaml` en el directorio `configs/`. No es necesario modificar el código Python.

Ejemplo de configuración completa:

```yaml
test_name: "Validación Financiera - Delta Lake & DQ"
description: "Valida source (con reglas DQ) contra target PostgreSQL"

# 1. Definición del Origen (Source)
source:
  format: "csv"  # Opciones: csv, parquet, delta
  path: "data/raw_transactions.csv" # Soporta rutas locales o s3a://
  # Para Delta Lake Time Travel:
  # version_as_of: 2
  # timestamp_as_of: "2023-10-01 12:00:00"

# 2. Reglas de Calidad (Data Quality Gates)
# Se ejecutan ANTES de la reconciliación. Si fallan, el test se detiene.
dq_rules:
  - type: "not_null"
    column: "tx_id"
  - type: "values_in_set"
    column: "status"
    values: ["COMPLETED", "REJECTED", "PENDING"]
  - type: "between"
    column: "amount"
    min: 0
    max: 1000000

# 3. Definición del Destino (Target)
target:
  table_name: "fact_transactions"
  key_columns: ["tx_id"] # Clave primaria para el hashing

# 4. Lógica de Transformación Esperada
# SQL aplicado al Source para simular la lógica del ETL
transformation_logic:
  filter_rule: "status != 'REJECTED'"

# 5. Comportamiento Esperado
expected_behavior:
  allow_schema_drift: true # true para ignorar diferencias estrictas de tipos (ej. Double vs String)
```

## Ejecución de Pruebas

Para ejecutar toda la suite de pruebas definida en la carpeta `configs/`:

```bash
pytest --alluredir=./allure-results
```

### Visualización del Reporte

Una vez finalizada la ejecución, genere y visualice el reporte HTML interactivo:

```bash
allure serve ./allure-results
```

El reporte incluirá:

  * Estado de los Data Quality Gates.
  * Resultado de la comparación de esquemas.
  * Resultado de la reconciliación de datos.
  * Archivos CSV adjuntos con el detalle de registros faltantes o corruptos (si existen fallos).