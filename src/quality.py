import great_expectations as gx
from pyspark.sql import DataFrame
import pandas as pd  # <--- Importante: Necesario para la conversión de tipos

class QualityGate:
    def validate(self, df: DataFrame, rules: list, dataset_name="source_data"):
        """
        Aplica reglas de calidad (DQ) sobre un DataFrame.
        Si alguna regla falla, devuelve False y los detalles.
        """
        if not rules:
            return True, []

        # Convertir Spark DF a Great Expectations Dataset
        gx_context = gx.get_context()
        
        # 1. Convertir a Pandas (Spark -> Pandas)
        # Como data_loader.py usa inferSchema="false", todo llega aquí como String.
        pdf = df.toPandas()

        # 2. PRE-PROCESAMIENTO DE TIPOS (FIX):
        # Detectamos reglas que requieren números y convertimos la columna.
        for rule in rules:
            if rule["type"] == "between":
                col = rule.get("column")
                if col in pdf.columns:
                    # 'coerce' convierte errores a NaN. 
                    # Ej: "100.50" -> 100.5 (Float). "ABC" -> NaN.
                    pdf[col] = pd.to_numeric(pdf[col], errors='coerce')

        # 3. Crear el Validator con los datos ya tipados correctamente
        validator = gx_context.sources.pandas_default.read_dataframe(pdf) 

        failures = []

        for rule in rules:
            result = None
            check_type = rule["type"]
            col = rule.get("column")

            # Mapeo de reglas YAML a Great Expectations
            if check_type == "not_null":
                result = validator.expect_column_values_to_not_be_null(column=col)
            
            elif check_type == "unique":
                result = validator.expect_column_values_to_be_unique(column=col)
            
            elif check_type == "between":
                # Ahora 'col' es numérica en 'validator', así que la comparación funciona
                result = validator.expect_column_values_to_be_between(
                    column=col, 
                    min_value=rule["min"], 
                    max_value=rule["max"]
                )
            
            elif check_type == "values_in_set":
                result = validator.expect_column_values_to_be_in_set(
                    column=col,
                    value_set=rule["values"]
                )

            # Verificar resultado
            if result and not result.success:
                failures.append(f"Regla fallida ({check_type}) en '{col}': {result.result}")

        return (len(failures) == 0), failures