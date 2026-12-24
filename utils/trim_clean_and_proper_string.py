from pyspark.sql import functions as F
from pyspark.sql import DataFrame

def trim_string(df: DataFrame, provide_columns: list):
    for column in df.columns:
        if column in provide_columns:
            df = df.withColumn(column, F.trim(F.col(column)))
    return df


def squeese_spaces(df:DataFrame, provide_columns:list):
    for column in df.columns:
        if column in provide_columns:
            df = df.withColumn(column, F.regexp_replace(F.col(column), r"\s+", " "))
    return df


def proper_string(df:DataFrame, provide_columns: list):
    for column in df.columns:
        if column in provide_columns:
            df = df.withColumn(column, F.initcap(F.col(column)))
    return df


def proper_hyphen_sep_string(df: DataFrame, provide_columns:list):
    for column in df.columns:
        if column in provide_columns:
            parts = F.split(F.col(column), "-")
            col = F.array_join(F.transform(parts, lambda x: F.initcap(x)), "-")
            df = df.withColumn(column, col)
    return df