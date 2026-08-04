# Databricks notebook source
base = "/Workspace/Users/xliu@lermaagency.com/Databricks Tutorial"
csv_path = f"file:{base}/BigMart Sales.csv"
json_path = f"file:{base}/drivers.json"
output_path = f"file:{base}/output"

# COMMAND ----------

# MAGIC %md
# MAGIC # Schema Definition

# COMMAND ----------

# MAGIC %md
# MAGIC ## DDL (Data Definition Language) Schema

# COMMAND ----------

my_ddl_schema = '''
                Item_Identifier string,
                Item_Weight string,
                Item_Fat_Content string,
                Item_Visibility double,
                Item_Type string,
                Item_MRP double,
                Outlet_Identifier string,
                Outlet_Establishment_Year long,
                Outlet_Size string,
                Outlet_Location_Type string,
                Outlet_Type string,
                Item_Outlet_Sales double
                '''

df = spark.read.format('csv').schema(my_ddl_schema).option('header', True).load(csv_path)
df.display()
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## StructType() Schema

# COMMAND ----------

from pyspark.sql.types import *
from pyspark.sql.functions import *

# COMMAND ----------

my_struct_schema = StructType([
    StructField('Item_Identifier', StringType(), True), # True means nullable
    StructField('Item_Weight', StringType(), True),
    StructField('Item_Fat_Content', StringType(), True),
    StructField('Item_Visibility', StringType(), True),
    StructField('Item_Type', StringType(), True),
    StructField('Item_MRP', StringType(), True),
    StructField('Outlet_Identifier', StringType(), True),
    StructField('Outlet_Establishment_Year', StringType(), True),
    StructField('Outlet_Size', StringType(), True),
    StructField('Outlet_Location_Type', StringType(), True),
    StructField('Outlet_Type', StringType(), True),
    StructField('Item_Outlet_Sales', StringType(), True)
])

df = spark.read.format('csv').schema(my_struct_schema).option('header', True).load(csv_path)
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Data Reading

# COMMAND ----------

# MAGIC %md
# MAGIC ## CSV

# COMMAND ----------

df = spark.read.format('csv').option('inferSchema', True).option('header', True).load(csv_path)
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## JSON

# COMMAND ----------

df_json = spark.read.format('json').option('inferSchema', True)\
            .option('header', True)\
            .option('multiline', False)\
            .load(json_path)
df_json.display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Basic Transformation

# COMMAND ----------

# MAGIC %md
# MAGIC ## SELECT

# COMMAND ----------

df_select = df.select('Item_Identifier', 'Item_Weight', 'Item_Fat_Content').display()

# COMMAND ----------

df.select(col('Item_Identifier'), col('Item_Weight'), col('Item_Fat_Content')).display() # col means column objects

# COMMAND ----------

# MAGIC %md
# MAGIC ## ALIAS

# COMMAND ----------

df.select(col('Item_Identifier').alias('Item_ID')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## FILTER/WHERE
# MAGIC
# MAGIC ### Scenario 1

# COMMAND ----------

df.filter(col('Item_Fat_Content') == 'Regular').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.filter((col('Item_Type') == 'Soft Drinks') & (col('Item_Weight') < 10)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 3

# COMMAND ----------

df.filter((col('Outlet_Size').isNull()) & (col('Outlet_Location_Type').isin('Tier 1', 'Tier 2'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## withColumnRenamed

# COMMAND ----------

df.withColumnRenamed('Item_Weight', 'Item_Wt').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## with Column

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1

# COMMAND ----------

df = df.withColumn('flag', lit("new")) # lit means create a new column containing a literal or constant value
df.display()

# COMMAND ----------

df.withColumn('multiply', col('Item_Weight') * col('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.withColumn('Item_Fat_Content', regexp_replace(col('Item_Fat_Content'), 'Regular', 'Reg'))\
    .withColumn('Item_Fat_Content', regexp_replace(col('Item_Fat_content'), 'Low Fat', 'LF'))\
    .display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Type Casting

# COMMAND ----------

df = df.withColumn('Item_Weight', col('Item_Weight').cast(StringType()))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sort / orderBy

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1

# COMMAND ----------

df.sort(col('Item_Weight').desc()).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.sort(col('Item_Visibility').asc()).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 3

# COMMAND ----------

df.sort(['Item_Weight', 'Item_Visibility'], ascending = [False, True]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Limit

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## DROP

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1

# COMMAND ----------

df.drop('Item_Visibility').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.drop('Item_Visibility', 'Item_Type').display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Intermediate Transformation

# COMMAND ----------

# MAGIC %md
# MAGIC ## DROP_DUPLICATES

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1

# COMMAND ----------

df.dropDuplicates().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.drop_duplicates(subset = ['Item_Type']).display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## UNION and UNION BYNAME

# COMMAND ----------

# MAGIC %md
# MAGIC ### Union

# COMMAND ----------

data1 = [('1', 'kad'),
         ('2', 'sid')]
schema1 = 'id string, name string'
df1 = spark.createDataFrame(data1, schema1)

data2 = [('3', 'rahul'),
         ('4', 'jas')]
schema2 = 'id string, name string'
df2 = spark.createDataFrame(data2, schema2)

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Union by Name
# MAGIC **Frequent Interview Questions**

# COMMAND ----------

data1 = [('kad', '1'),
         ('sid', '2')]
schema1 = 'name string, id string'
df1 = spark.createDataFrame(data1, schema1)

data2 = [('3', 'rahul'),
         ('4', 'jas')]
schema2 = 'id string, name string'
df2 = spark.createDataFrame(data2, schema2)

# COMMAND ----------

df1.unionByName(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## String Functions

# COMMAND ----------

# MAGIC %md
# MAGIC ### Initcap()

# COMMAND ----------

df.select(initcap('Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### upper()

# COMMAND ----------

df.select(upper('Item_Type').alias('upper_Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### lower()

# COMMAND ----------

df.select(lower('Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Date Functions

# COMMAND ----------

# MAGIC %md
# MAGIC ### current_date()

# COMMAND ----------

df = df.withColumn('current_date', current_date())
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### date_add()

# COMMAND ----------

df = df.withColumn('week_after', date_add(current_date(), 7))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### date_sub()

# COMMAND ----------

df = df.withColumn('week_before', date_sub(current_date(), 7))
df.display()

# COMMAND ----------

df.withColumn('week_before', date_add('current_date', -7)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DATEDIFF

# COMMAND ----------

df = df.withColumn('date_diff', datediff('week_after', 'current_date',))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### date_format

# COMMAND ----------

df = df.withColumn('week_before', date_format('week_before', 'dd-MM-yyyy'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Handling Nulls

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dropping Nulls

# COMMAND ----------

df.dropna('all').display() # how = 'all' -> drop recors with null in every column

# COMMAND ----------

df.dropna(how = 'any').display() # how = 'any' -> drop records with null in any column

# COMMAND ----------

df.dropna(subset = ['Outlet_Size']).display() # only drop records with null in order type column

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filling Nulls

# COMMAND ----------

df.fillna('NotAvailable').display()

# COMMAND ----------

df.fillna('NotAvailable', subset = ['Outlet_Size']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## SPLIT and Indexing

# COMMAND ----------

df.withColumn('Outlet_Type', split('Outlet_Type', ' ')).display()

# COMMAND ----------

df.withColumn('Outlet_Type', split('Outlet_Type', ' ')[1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## EXPLODE
# MAGIC
# MAGIC **frequent in interviews**

# COMMAND ----------

df_explode = df.withColumn('Outlet_Type', split('Outlet_Type', ' '))
df_explode.display()

# COMMAND ----------

df_explode.withColumn('Outlet_Type', explode('Outlet_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## ARRAY_CONTAINS
# MAGIC
# MAGIC **frequent in interviews**

# COMMAND ----------

df_explode.withColumn('Type1_flag', array_contains('Outlet_Type', 'Type1')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## GROUP_BY

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1

# COMMAND ----------

df.groupBy('Item_Type').agg(sum('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.groupBy('Item_Type').agg(avg("Item_MRP")).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 3

# COMMAND ----------

df.groupBy('Item_Type', 'Outlet_Size').agg(sum('Item_MRP').alias('Total_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 4

# COMMAND ----------

df.groupBy('Item_Type', 'Outlet_Size').agg(sum('Item_MRP').alias('Total_MRP'), avg('Item_MRP').alias('Avg_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Advanced Transformation

# COMMAND ----------

# MAGIC %md
# MAGIC ## COLLECT_LIST
# MAGIC
# MAGIC alt to SQL group_concat

# COMMAND ----------

data = [('user1', 'book1'),
        ('user1', 'book2'),
        ('user2', 'book2'),
        ('user2', 'book4'),
        ('user3', 'book1')]
schema = 'user string, book string'

df_book = spark.createDataFrame(data, schema)
df_book.display()

# COMMAND ----------

df_book.groupBy('user').agg(collect_list('book')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## PIVOT

# COMMAND ----------

df.groupBy('Item_Type').pivot('Outlet_Size').agg(avg('Item_MRP')).display() # group by rows, pivot columns, agg metrics

# COMMAND ----------

# MAGIC %md
# MAGIC ## WHEN-OTHERWISE
# MAGIC
# MAGIC alt to SQL case-when

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 1

# COMMAND ----------

df = df.withColumn('veg_flag', when(col('Item_Type') == 'Meat', 'Non-Veg').otherwise('Veg'))
df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario 2

# COMMAND ----------

df.withColumn('veg_exp_flag', when((col('veg_flag') == 'Veg') & (col('Item_MRP') < 100), 'Veg_Inexpensive')\
                            .when((col('veg_flag') == 'Veg') & (col('Item_MRP') >= 100), 'Veg_Expensive')\
                            .otherwise('Non_Veg')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## JOINS
# MAGIC
# MAGIC freq interview questions

# COMMAND ----------

dataj1 = [('1', 'gaur', 'd01'),
          ('2', 'kit', 'd02'),
          ('3', 'sam', 'd03'),
          ('4', 'tim', 'd03'),
          ('5', 'aman', 'd05'),
          ('6', 'nad', 'd06')]
schemaj1 = 'emp_id string, emp_name string, dept_id string'
df1 = spark.createDataFrame(dataj1, schemaj1)

dataj2 = [('d01', 'HR'),
          ('d02', 'Marketing'),
          ('d03', 'Accounting'),
          ('d04', 'IT'),
          ('d05', 'Finance')]
schemaj2 = 'dept_id string, department string'
df2 = spark.createDataFrame(dataj2, schemaj2)

# COMMAND ----------

# MAGIC %md
# MAGIC ### INNER JOIN

# COMMAND ----------

df1.join(df2, df1['dept_id'] == df2['dept_id'], 'inner').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### LEFT JOIN

# COMMAND ----------

df1.join(df2, df1['dept_id'] == df2['dept_id'], 'left').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### RIGHT JOIN

# COMMAND ----------

df1.join(df2, df1['dept_id'] == df2['dept_id'], 'right').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### FULL JOIN

# COMMAND ----------

df1.join(df2, df1['dept_id'] == df2['dept_id'], 'full').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### ANTI JOIN
# MAGIC
# MAGIC getting rows not matched in another df

# COMMAND ----------

df1.join(df2, df1['dept_id'] == df2['dept_id'], 'anti').display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Window Functions

# COMMAND ----------

# MAGIC %md
# MAGIC ## ROW NUMBER()
# MAGIC
# MAGIC freq interview questions

# COMMAND ----------

from pyspark.sql.window import Window

# COMMAND ----------

df.withColumn('rowCol', row_number().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## RANK vs DENSE RANK

# COMMAND ----------

df.withColumn('rank', rank().over(Window.orderBy(col('Item_Identifier').desc())))\
    .withColumn('denseRank', dense_rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cumulative Sum

# COMMAND ----------

df.withColumn('cumsum', sum('Item_MRP').over(Window.orderBy('Item_Type'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC the above syntax gives back a total sum for each item type, which is not the cumsum we want -> we need a framing clause, let sum stop at the current row

# COMMAND ----------

df.withColumn('cumsum', sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding, Window.currentRow))).display() # from all the preceding rows to the current row

# COMMAND ----------

df.withColumn('totalsum', sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))).display() # total

# COMMAND ----------

# MAGIC %md
# MAGIC # User Defined Functions (UDF)
# MAGIC
# MAGIC always use the pyspark functions if there's one first for performance reasons, if no workaround is here, then use UDF

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 write python func

# COMMAND ----------

def my_func(x):
    return x*x

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 convert into pyspark func

# COMMAND ----------

my_udf = udf(my_func)

# COMMAND ----------

df.withColumn('mynewcol', my_udf('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC # Data Writing

# COMMAND ----------

df.toPandas().to_csv(f"{base}/data.csv", index=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Writing Modes
# MAGIC Actually the csv is still stored in parquet somehow

# COMMAND ----------

# MAGIC %md
# MAGIC ### Append

# COMMAND ----------

df.write.format('csv')\
    .mode('append').save(f"{base}/data")

# COMMAND ----------

df.write.format('csv')\
    .mode('append').option('path', f"{base}/data").save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Overwrite

# COMMAND ----------

df.write.format('csv')\
    .mode('overwrite').option('path', f"{base}/data").save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Error

# COMMAND ----------

df.write.format('csv')\
    .mode('error').option('path', f"{base}/data").save()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Ignore

# COMMAND ----------

df.write.format('csv')\
    .mode('ignore').option('path', f"{base}/data").save()

# COMMAND ----------

# MAGIC %md
# MAGIC # Parquet File Format
# MAGIC
# MAGIC Considering the storage is in a continuous manner:
# MAGIC
# MAGIC - row-based format is usually used for online transaction processing (OLTP) data
# MAGIC - column-based format is friendly for big data query

# COMMAND ----------

df.write.format('parquet')\
    .mode('overwrite').option('path', f"{base}/data").save()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Delta Lake / Delta format
# MAGIC
# MAGIC - Parquet format: metadata (header) is stored at the footer in the file
# MAGIC - Delta format: metadata is stored in a separate transaction log / delta log

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table

# COMMAND ----------

df.write.format('delta')\
    .mode('overwrite')\
    .saveAsTable('my_table')

# COMMAND ----------

# MAGIC %md
# MAGIC # Managed vs External Tables
# MAGIC
# MAGIC - managed: managed by databricks, when delete is executed the raw data will be deleted too
# MAGIC - external: managed by us, stored in our own locations, when delete is executed the raw data won't be deleted

# COMMAND ----------

# MAGIC %md
# MAGIC # SparkSQL
# MAGIC
# MAGIC no performance diff between pyspark api and sparkSQL

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Temp View
# MAGIC
# MAGIC create a view, and run SQL on it
# MAGIC
# MAGIC once the session ends, those temp views will disappear

# COMMAND ----------

df.createTempView('my_view')

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from my_view where Item_Fat_Content = 'Low Fat'

# COMMAND ----------

# MAGIC %md
# MAGIC ## Store SQL Result

# COMMAND ----------

df_sql = spark.sql("select * from my_view where Item_Fat_Content = 'Low Fat'")
df_sql.display()