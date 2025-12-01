import json
from pyspark.sql import DataFrame

class ContractValidator:
    def validate(self, df: DataFrame, contract_path: str):
        """
        Valida que el DataFrame cumpla con el contrato JSON.
        Retorna: (Bool, Lista de Errores)
        """
        try:
            with open(contract_path, 'r') as f:
                contract = json.load(f)
        except FileNotFoundError:
            return False, [f"El archivo de contrato no existe: {contract_path}"]

        # Extraer esquema esperado del JSON
        expected_cols = {c['name']: c['type'] for c in contract['columns']}
        
        # Extraer esquema real del DataFrame (convertimos tipos de Spark a strings simples)
        # Nota: Spark usa 'string', 'integer', 'double'. Ajustar según necesidad.
        actual_cols = {field.name: field.dataType.typeName() for field in df.schema.fields}
        
        errors = []

        # 1. Validar columnas faltantes y tipos
        for col_name, col_type in expected_cols.items():
            if col_name not in actual_cols:
                errors.append(f"Violación de Contrato: Falta la columna obligatoria '{col_name}'")
            # Validación laxa de tipos (opcional: hacerla estricta)
            # elif actual_cols[col_name] != col_type:
            #     errors.append(f"Tipo incorrecto en '{col_name}'. Esperado {col_type}, Actual {actual_cols[col_name]}")

        # 2. Validar columnas extra (si el contrato es 'strict')
        if contract.get('strict', False):
            for col_name in actual_cols:
                if col_name not in expected_cols:
                    errors.append(f"Violación de Contrato: Columna no permitida '{col_name}' detectada (Modo Strict).")

        return (len(errors) == 0), errors