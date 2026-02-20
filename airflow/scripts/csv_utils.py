import pandas as pd

def enforce_column_types(df: pd.DataFrame) -> pd.DataFrame:
    """
    Принудительно приводит типы колонок:
    - order_date -> datetime
    - unit_price -> numeric(rounded 2)
    - quantity -> Int64
    Возвращает изменённый DataFrame
    """
    if "order_date" in df.columns:
        df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")

    if "unit_price" in df.columns:
        df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce").round(2)

    if "quantity" in df.columns:
        df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce").astype("Int64")

    return df
