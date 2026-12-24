from pyspark.sql import DataFrame, Window, functions as F

EMAIL_REGEX = (
    r"^[A-Za-z0-9_%+\-]+(\.[A-Za-z0-9_%+\-]+)*"      # local part: dots only between pieces
    r"@"
    r"([A-Za-z0-9]([A-Za-z0-9\-]*[A-Za-z0-9])?\.)+"  # domain labels: no leading/trailing hyphen
    r"[A-Za-z]{2,}$"                                  # ending like .com, .in
)

def parse_email(df: DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            email_ok = F.col(column).rlike(EMAIL_REGEX)
            df = df.withColumn(column, F.when(email_ok, F.col(column)).otherwise(None))
    return df


def fill_null_emails_from_other_redords(df: DataFrame, key:str,  order_col: str, columns: list):
    w =  Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last()).rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    for column in df.columns:
        if column in columns:
            df = df.withColumn(column, F.first(F.col(column)).over(w))
    return df

