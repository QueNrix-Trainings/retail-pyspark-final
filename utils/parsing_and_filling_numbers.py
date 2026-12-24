from pyspark.sql import DataFrame, Window, functions as F

def clean_numbers(df:DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            df = df.withColumn(column, F.regexp_replace(F.regexp_replace(F.regexp_replace(F.col(column), r"^[^0-9-]+", ""), r",", ""), r"[^0-9]+$", ""))
    return df


def nullify_zero_and_negatives_from_string_decimals(df: DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            df = df.withColumn(column, F.when(F.col(column).try_cast("decimal(10, 2)") < 0 , None).otherwise(F.col(column).try_cast("decimal(10, 2)")))
    return df


def nullify_zero_and_negatives_from_string_intgers(df: DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            df = df.withColumn(column, F.when(F.col(column).try_cast("int") < 0 , None).otherwise(F.col(column).try_cast("int")))
    return df

