from pyspark.sql import  DataFrame, Window, functions as F


def clean_phones(df:DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            df = df.withColumn(column, F.regexp_replace(F.col(column), r"[^0-9]", ""))
    return df


def remove_country_codes(df: DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            df = df.withColumn(column, 
                               F.when((F.col(column).startswith("91")) & (F.length(F.col(column)) == 12) , F.substring(column, 3, 10))
                               .when((F.col(column).startswith("1")) & (F.length(F.col(column)) == 11), F.substring(column, 2, 10))
                               .when((F.col(column).startswith("0")) & (F.length(F.col(column)) == 11), F.substring(column, 2, 10))
                               .otherwise(F.col(column))
                               )
    return df


def fill_null_phones_from_other_records_if_available(df:DataFrame, columns:list, key:str, order_col:str):
    w = (Window.partitionBy(key)
        .orderBy(order_col)
        .rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))

    for column in df.columns:
        if column in columns:
            df = df.withColumn(
                column,
                F.coalesce(F.first(F.col(column), ignorenulls=True).over(w))
            )
    return df