from pyspark.sql import SparkSession, DataFrame

class DataLoader:
    def __init__(self, spark: SparkSession):
        self.spark = spark

    def load_source(self, config: dict) -> DataFrame:
        """
        Cargador inteligente que soporta CSV, Parquet y Delta Lake (con Time Travel).
        """
        fmt = config["format"].lower()
        path = config["path"]  # Puede ser "s3a://bucket/..." o local
        
        reader = self.spark.read
        
        # 1. Configuración para Delta Lake (Time Travel)
        if fmt == "delta":
            reader = reader.format("delta")
            
            # Time Travel: Versión específica
            if "version_as_of" in config:
                reader = reader.option("versionAsOf", config["version_as_of"])
            
            # Time Travel: Timestamp específico (ej: "2023-10-25 10:00:00")
            elif "timestamp_as_of" in config:
                reader = reader.option("timestampAsOf", config["timestamp_as_of"])
                
            return reader.load(path)

        # 2. Configuración para CSV (Raw)
        elif fmt == "csv":
            return reader.format("csv") \
                .option("header", "true") \
                .option("inferSchema", "false") \
                .load(path)
        
        # 3. Parquet
        elif fmt == "parquet":
            return reader.parquet(path)
            
        else:
            raise ValueError(f"Formato no soportado: {fmt}")

    def load_sql_target(self, table: str, url: str, props: dict) -> DataFrame:
        return self.spark.read.jdbc(url=url, table=table, properties=props)