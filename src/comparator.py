from pyspark.sql import DataFrame
import pyspark.sql.functions as F

class DataComparator:
    
    def normalize_schema(self, df: DataFrame) -> DataFrame:
        """Convierte columnas a minúsculas para estandarizar."""
        for col in df.columns:
            df = df.withColumnRenamed(col, col.lower())
        return df

    def compare_schemas(self, df_source: DataFrame, df_target: DataFrame):
        """Detecta Schema Drift."""
        source_schema = sorted(df_source.dtypes, key=lambda x: x[0])
        target_schema = sorted(df_target.dtypes, key=lambda x: x[0])
        
        if source_schema != target_schema:
            return {
                "match": False,
                "source_cols": source_schema,
                "target_cols": target_schema
            }
        return {"match": True}

    def add_row_hash(self, df: DataFrame, columns_to_hash: list = None, col_name="row_hash") -> DataFrame:
        """Genera un hash SHA-256 de la fila completa para comparaciones rápidas."""
        if columns_to_hash is None:
            columns_to_hash = df.columns
            
        # Concatenar columnas manejando nulos
        concat_expr = F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("NULL")) for c in columns_to_hash])
        return df.withColumn(col_name, F.sha2(concat_expr, 256))

    def get_discrepancies_fast(self, df_source: DataFrame, df_target: DataFrame, key_col: str = None):
        """Comparación optimizada usando Hashing."""
        # Asegurar columnas comunes
        common_cols = sorted(list(set(df_source.columns) & set(df_target.columns)))
        
        df_src_hashed = self.add_row_hash(df_source.select(common_cols), common_cols)
        df_tgt_hashed = self.add_row_hash(df_target.select(common_cols), common_cols)

        # Left Anti Joins en el Hash
        missing = df_src_hashed.join(df_tgt_hashed, on="row_hash", how="left_anti")
        unexpected = df_tgt_hashed.join(df_src_hashed, on="row_hash", how="left_anti")

        return missing, unexpected