from pyspark.sql import DataFrame, functions as F

formats = ["yyyy-MM-dd", "MM-dd-yyyy", "dd-MM-yyyy", "MM/dd/yyyy", "dd/MM/yyyy", "yyyy/MM/dd", "dd/MM/yyyy", "MM/dd/yyyy", "MMM dd, yyyy", "dd MMM yyyy", "dd MMMM yyyy", "MMMM dd, yyyy"]

def parsed_date(df: DataFrame, columns:list):
    for column in df.columns:
        if column in columns:
            attempts = [F.try_to_timestamp(F.col(column), F.lit(fmt)).cast("date") for fmt in formats]
            df = df.withColumn(column, F.coalesce(*attempts))
    return df