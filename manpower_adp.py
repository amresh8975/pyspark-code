from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.functions import *
from pyspark.sql.window import Window 
from pyspark.sql.types import *
from dateutil.relativedelta import relativedelta
from datetime import timedelta
from pyspark.sql.window import Window
from datetime import datetime , date
import io
import psycopg2
import traceback
from botocore.exceptions import ClientError
import os
import sys
import pandas as pd


class tf:
    def InitiateSparkSession():
        '''
        Spark sessions are initiated
        '''
        try:
            spark = SparkSession.builder.appName("Manpower-ADP") \
                .config("spark.sql.extensions", \
                        "io.delta.sql.DeltaSparkSessionExtension") \
                .config("spark.sql.catalog.spark_catalog",\
                        "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
                .config("spark.databricks.delta.retentionDurationCheck.enabled",\
                        "false") \
                .config("spark.databricks.delta.properties.defaults.enableChangeDataFeed",\
                        "true") \
                .config("spark.databricks.delta.schema.autoMerge.enabled",\
                        "true") \
                .config("spark.databricks.delta.autoCompact.enabled",\
                        "true") \
                .config("spark.sql.legacy.parquet.int96RebaseModeInRead", \
                        "CORRECTED") \
                .config("spark.sql.legacy.parquet.int96RebaseModeInWrite", \
                        "CORRECTED") \
                .config("spark.sql.legacy.parquet.datetimeRebaseModeInRead", \
                        "CORRECTED") \
                .config("spark.sql.legacy.parquet.datetimeRebaseModeInWrite", \
                        "CORRECTED") \
                .config('spark.jars.packages', 'org.apache.iceberg:iceberg-aws:1.4.3')\
                .config('spark.jars.packages', 'org.apache.iceberg:iceberg-spark-runtime-3.3_2.13:1.4.3')\
                .config('spark.jars.packages', 'org.apache.iceberg:iceberg-core:1.4.3')\
                .config("spark.sql.defaultCatalog", "glue")\
                .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")\
                .config("spark.sql.catalog.glue", "org.apache.iceberg.spark.SparkCatalog")\
                .config("spark.sql.catalog.glue.warehouse", "s3://msil-dataverse-production/")\
                .config("spark.sql.catalog.glue.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")\
                .config("spark.sql.catalog.glue.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")\
                .config("spark.sql.source.partitionOverviewMode", "dynamic")\
                .config("hive.metastore.client.factory.class", "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory")\
                .getOrCreate()
                   
            spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")
            return spark
        except Exception as e:
            print('Error occured while Initializing the spark session')
            PrintFailure()
            raise Exception('Error occured while Initializing the spark session')

                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      
spark = tf.InitiateSparkSession()

def PrintFailure():
    '''
    Function to display the complete error stack
    '''
    exception_type, exception_value, trace = sys.exc_info()
    print(f'Exception Type : \n{exception_type}')
    print(f'Exception Value : \n{exception_value}')
    trace_str = ''.join(traceback.format_tb(trace))
    print(f'Stack Trace : \n{trace_str}')


target_table = "msil_dataverse_production_catalog.employee_contractor_trainee_master_approval_snapshot_brm"

employee_master_df = spark.read.format('iceberg').load('msil_dataverse_production_catalog.employee_master')
student_training_master_df = spark.read.format('iceberg').load('msil_dataverse_production_catalog.student_training_master')
contractual_employee_approval_df = spark.read.format('iceberg').load('msil_dataverse_production_catalog.contractual_employee_approval')

host = "brm-prod-rds.clyos2sg65gw.ap-south-1.rds.amazonaws.com"

user = sys.argv[4]
dbname = sys.argv[5]
password = sys.argv[6]
table_name = sys.argv[7]
port = sys.argv[8]

print("CONNECTION DETAILS:\n","\tHost:", host, "\n\tPort:", port, "\n\tUser:", user)

# Common active employee condition for reuse
valid_employee_condition = (
    (F.col("empl_status_hcv") != "LO") |
    (
        (F.col("empl_status_hcv") == "LO") &
        (F.col("empl_status_date") >= F.date_add(F.current_date(), -1))
    )
)

window_spec_map_dept_divn = Window.partitionBy("department_code") \
                    .orderBy(F.col("join_date").desc())
                    
#CTE 1: map_dept_divn
map_dept_divn = (
    employee_master_df
    .filter(
        F.col("division_code").isNotNull() &
        valid_employee_condition
    )
    .select(
        "department_code",
        "division_code",
        F.row_number().over(window_spec_map_dept_divn).alias("rn")
    )
)

# CTE 2: map_dept_vertical
map_dept_vertical = (
    employee_master_df
    .filter(
        F.col("vertical").isNotNull() &
        valid_employee_condition
    )
    .groupBy("department_code")
    .agg(
        F.max("vertical").alias("vertical")
    )
)

# CTE 3: Student_Training_Master
student_training_window = (
    Window
    .partitionBy("card_id")
    .orderBy(
        F.col("filter_hist_date").desc(),
        F.col("filter_hist_date_to").desc()
    )
)

student_training_latest = (
    student_training_master_df
    .withColumn(
        "row_rnk",
        F.row_number().over(student_training_window)
    )
    .filter(F.col("row_rnk") == 1)
)

Student_Training_Master = (
    student_training_latest.alias("stm")
    .join(
        map_dept_divn.filter(F.col("rn") == 1).alias("mdd"),
        F.col("mdd.department_code") == F.col("stm.dept"),
        "left"
    )
    .join(
        map_dept_vertical.alias("mdv"),
        F.col("mdv.department_code") == F.col("stm.dept"),
        "left"
    )
    .select(
        F.col("stm.card_id").alias("employee_id"),
        F.col("stm.name").alias("name"),
        F.col("stm.dept").alias("department_code"),
        F.col("mdd.division_code").alias("division_code"),
        F.col("mdv.vertical").alias("vertical"),
        F.when(
            F.upper(F.substring(F.trim(F.col("stm.batch_no")), 1, 3)) == "CTS",
            F.lit("Student Trainee")
        ).otherwise(
            F.lit("Special Student Trainee")
        ).alias("desgination_code"),
        F.col("stm.location").alias("location"),
        F.to_date(F.col("stm.exit_date")).alias("exit_date"),
        F.when(
            F.col("stm.exit_date").isNull(),
            F.lit("OR")
        ).otherwise(
            F.lit("LO")
        ).alias("empl_status_hcv")
    )
)

#CTE 4: contractual_employee_master
contractual_employee_master = (
    contractual_employee_approval_df.alias("cem")
    .join(
        map_dept_divn.filter(F.col("rn") == 1).alias("mdd"),
        F.col("mdd.department_code") == F.col("cem.dept"),
        "left"
    )
    .join(
        map_dept_vertical.alias("mdv"),
        F.col("mdv.department_code") == F.col("cem.dept"),
        "left"
    )
    .select(
        F.col("cem.id").alias("employee_id"),
        F.col("cem.name").alias("name"),
        F.col("cem.dept").alias("department_code"),
        F.col("mdd.division_code").alias("division_code"),
        F.col("mdv.vertical").alias("vertical"),
        F.lit("Contr Worker").alias("desgination_code"),
        F.col("cem.locn_desc").alias("location"),
        F.to_date(F.col("cem.exitdate")).alias("exit_date"),
        F.when(
            F.col("cem.exitdate").isNull(),
            F.lit("OR")
        ).otherwise(
            F.lit("LO")
        ).alias("empl_status_hcv"),
        F.when(
            F.col("cem.app").isNull() | (F.trim(F.col("cem.app")) == ""),
            F.lit("Y")
        ).otherwise(
            F.lit("N")
        ).alias("contractual_approval_flag")
    )
)

# =========================================================
# Final SELECT 1: Regular Employees
# =========================================================

regular_employee_filter = (
    (F.col("em.empl_status_hcv") != "LO") |
    (
        (F.col("em.empl_status_hcv") == "LO") &
        (F.col("em.empl_status_date") >= F.date_add(F.current_date(), -1))
    )
)

regular_employee_df = (
    employee_master_df.alias("em")
    .join(
        map_dept_divn.alias("mdd"),
        (
            (F.col("mdd.department_code") == F.col("em.department_code")) &
            (F.col("mdd.rn") == 1)
        ),
        "left"
    )
    .filter(regular_employee_filter)
    .select(
        F.lit("Regular").alias("employee_type"),
        F.col("em.employee_id").alias("employee_id"),
        F.col("em.name").alias("name"),
        F.col("em.department_code").alias("department_code"),
        F.col("em.division_code").alias("division_code"),
        F.col("em.vertical").alias("vertical"),
        F.col("em.desgination_code").alias("desgination_code"),
        F.col("em.location").alias("location"),
        F.to_date(F.col("em.exit_date"), "yyyy-MM-dd").alias("exit_date"),
        F.col("em.empl_status_hcv").alias("empl_status_hcv"),
        F.date_format(
            F.date_add(F.current_date(), -1),
            "yyyyMM"
        ).alias("year_month"),
        F.lit("N").alias("contractual_approval_flag"),
        F.col("em.empl_level").alias("empl_level"),
        F.current_timestamp().alias("etl_inserted_date"),
        F.current_timestamp().alias("etl_modified_date"),
        F.lit("platform_admin").alias("etl_created_by"),
        F.lit("platform_admin").alias("etl_updated_by"),
        F.current_date().alias("snapshot_date")
    )
    .distinct()
)


# =========================================================
# Final SELECT 2: Trainee Employees
# =========================================================

trainee_employee_filter = (
    (F.col("empl_status_hcv") != "LO") |
    (
        (F.col("empl_status_hcv") == "LO") &
        (F.col("exit_date") >= F.date_add(F.current_date(), -1))
    )
)

trainee_employee_df = (
    Student_Training_Master
    .filter(trainee_employee_filter)
    .select(
        F.lit("Trainee").alias("employee_type"),
        F.col("employee_id"),
        F.col("name"),
        F.col("department_code"),
        F.col("division_code"),
        F.col("vertical"),
        F.col("desgination_code"),
        F.col("location"),
        F.col("exit_date"),
        F.col("empl_status_hcv"),
        F.date_format(
            F.date_add(F.current_date(), -1),
            "yyyyMM"
        ).alias("year_month"),
        F.lit("N").alias("contractual_approval_flag"),
        F.col("desgination_code").alias("empl_level"),
        F.current_timestamp().alias("etl_inserted_date"),
        F.current_timestamp().alias("etl_modified_date"),
        F.lit("platform_admin").alias("etl_created_by"),
        F.lit("platform_admin").alias("etl_updated_by"),
        F.current_date().alias("snapshot_date")
    )
    .distinct()
)


# =========================================================
# Final SELECT 3: Contractor Employees
# =========================================================

contractor_employee_filter = (
    (F.col("empl_status_hcv") != "LO") |
    (
        (F.col("empl_status_hcv") == "LO") &
        (F.col("exit_date") >= F.date_add(F.current_date(), -1))
    )
)

contractor_employee_df = (
    contractual_employee_master
    .filter(contractor_employee_filter)
    .select(
        F.lit("Contractor").alias("employee_type"),
        F.col("employee_id"),
        F.col("name"),
        F.col("department_code"),
        F.col("division_code"),
        F.col("vertical"),
        F.col("desgination_code"),
        F.col("location"),
        F.col("exit_date"),
        F.col("empl_status_hcv"),
        F.date_format(
            F.date_add(F.current_date(), -1),
            "yyyyMM"
        ).alias("year_month"),
        F.col("contractual_approval_flag"),
        F.col("desgination_code").alias("empl_level"),
        F.current_timestamp().alias("etl_inserted_date"),
        F.current_timestamp().alias("etl_modified_date"),
        F.lit("platform_admin").alias("etl_created_by"),
        F.lit("platform_admin").alias("etl_updated_by"),
        F.current_date().alias("snapshot_date")
    )
    .distinct()
)

#Final DataFrame by union of above 3 DataFrames
employee_master_df = (
    regular_employee_df
    .unionByName(trainee_employee_df)
    .unionByName(contractor_employee_df)
)

def postgres_connection(host, port, dbname, user, password):
    
    conn = None
    cur = None
    connection_status = "Not Connected"

    try:
        conn = psycopg2.connect(
            host = host,
            port = port,
            dbname = dbname,
            user = user,
            password = password
        )
        
        print("Connected successfully!")
        connection_status = 'Connected'

        # Create a cursor:
        cur = conn.cursor()

        cur.execute(f"""SELECT * FROM public.{table_name};""")
        
        rows = cur.fetchall()

        # Get column names
        col_names = [desc[0] for desc in cur.description]
        
        
        # Create DataFrame
        df = pd.DataFrame(rows, columns=col_names)

        print(df.head())

        # Convert Pandas DataFrame to Spark DataFrame
        brm_tables_df = spark.createDataFrame(df)

        
        return brm_tables_df 



    except Exception as e:
        if connection_status != 'Connected':
            print("Error connecting to PostgreSQL:", e)
        else:
            print(f"Error reading data from Table: ", e)
    
    
    finally:
            if cur is not None:
                cur.close()

            if conn is not None:
                conn.close()


#BRM dates are fetched from postgres
brm_tables_df = postgres_connection(host, port, dbname, user, password)

brm_tables_df.show(20)

# 1. Prepare input_data
input_data_df = employee_master_df.alias("input_data")

# 2. Brm_closure_details 
brm_closure_details_df = brm_tables_df.select(
    "pk_brm_id", 
    "fk_brm_type_id", 
    "brm_period_from_date", 
    "brm_period_to_date", 
    "status", 
    "brm_date"
).filter(
    F.date_add(
        F.to_date(F.substring(F.col("brm_period_to_date"), 1, 10), "yyyy-MM-dd"), 
        1
    ) >= F.current_date()
).alias("brm_closure_details")

# 3. Perform the INNER JOIN ON 1 = 1 (Cross Join)
joined_df = input_data_df.crossJoin(brm_closure_details_df)

# 4. Explicitly select exactly as the SQL does to preserve output structure
final_df_clean = joined_df.select("input_data.*", "brm_closure_details.*")

final_df_clean = final_df_clean.withColumn("brm_period_to_date_time",regexp_replace(col("brm_period_to_date"), " Asia/Calcutta", ""))
final_df_clean = final_df_clean.withColumn("brm_period_to_date_re",substring(col("brm_period_to_date_time").cast("string"), 1, 11))

final_df_clean=final_df_clean.withColumn("brm_date_time",regexp_replace(col("brm_date"), " Asia/Calcutta", ""))
final_df_clean=final_df_clean.withColumn("brm_date_re",substring(col("brm_date_time").cast("string"), 1, 11))

final_df_clean.show()

print("Writing to Iceberg table...")
try:
    target_df = spark.table(target_table)
    target_cols = target_df.columns
    incoming_cols = final_df_clean.columns

    print("Incoming columns count:", len(incoming_cols))
    print("Target columns count  :", len(target_cols))

    extra_cols = [c for c in incoming_cols if c not in target_cols]
    missing_cols = [c for c in target_cols if c not in incoming_cols]

    print("Extra columns in incoming DF :", extra_cols)
    print("Missing columns in incoming DF:", missing_cols)

    # incoming schema types
    incoming_schema = {field.name: field.dataType.simpleString() for field in final_df_clean.schema.fields}

    # Add new columns to Iceberg table
    for c in extra_cols:
        dtype = incoming_schema[c]
        print(f"Adding column {c} {dtype}")
        spark.sql(f"ALTER TABLE {target_table} ADD COLUMNS ({c} {dtype})")

    # Refresh target schema after ALTER
    updated_target_cols = spark.table(target_table).columns

    aligned_df = final_df_clean

    # Add any columns present in target but missing in incoming as null
    for c in updated_target_cols:
        if c not in aligned_df.columns:
            aligned_df = aligned_df.withColumn(c, F.lit(None))

    # Reorder target schema
    aligned_df = aligned_df.select(*updated_target_cols)

    print(f"Clean DP : {final_df_clean}")

    print(f"Final DP : {aligned_df}")
    
    aligned_df.writeTo(target_table).tableProperty("write.spark.accept-any-schema", "true").overwritePartitions()
    
except Exception as e:
    msg = str(e).lower()

    print(f"Target table does not exist. Creating table for first run: {target_table}")
    print("Writing to Iceberg table for the first time...")
    
    final_df_clean.writeTo(target_table) \
        .using("iceberg") \
        .partitionedBy("pk_brm_id", "year_month") \
        .tableProperty("write.spark.accept-any-schema", "true") \
        .createOrReplace()
        
print("Pipeline complete.")


