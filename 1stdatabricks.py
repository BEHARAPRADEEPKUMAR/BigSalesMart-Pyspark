# Databricks notebook source
# MAGIC %md
# MAGIC ### Data Reading

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Data Reading from Json

# COMMAND ----------


df_json = spark.read.json("/Volumes/workspace/default/my_volume/drivers.json")



# COMMAND ----------

df_json.show()

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CATALOGS;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Schema Defnition

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
df.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DDL Schema

# COMMAND ----------

my_ddl_schema = """
    Item_Identifier STRING,
    Item_Weight STRING,   -- changed here
    Item_Fat_Content STRING,
    Item_Visibility DOUBLE,
    Item_Type STRING,
    Item_MRP DOUBLE,
    Outlet_Identifier STRING,
    Outlet_Establishment_Year INT,
    Outlet_Size STRING,
    Outlet_Location_Type STRING,
    Outlet_Type STRING,
    Item_Outlet_Sales DOUBLE
"""



# COMMAND ----------

df = spark.read.csv(
    "/FileStore/tables/BigMart_Sales.csv",
    header=True,
    schema=my_ddl_schema
)

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
df.display()


# COMMAND ----------

from pyspark.sql.functions import col

df = df.withColumn("Item_Weight", col("Item_Weight").cast("string"))

df.printSchema()
df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ###  StructType() Schema

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

my_struct_schema = StructType([
    StructField('Item_Identifier', StringType(), True),
    StructField('Item_Weight', StringType(), True), 
    StructField('Item_Fat_Content', StringType(), True),
    StructField('Item_Visibility', DoubleType(), True),
    StructField('Item_Type', StringType(), True),
    StructField('Item_MRP', DoubleType(), True),
    StructField('Outlet_Identifier', StringType(), True),
    StructField('Outlet_Establishment_Year', LongType(), True),
    StructField('Outlet_Size', StringType(), True),
    StructField('Outlet_Location_Type', StringType(), True),
    StructField('Outlet_Type', StringType(), True),
    StructField('Item_Outlet_Sales', DoubleType(), True)
])


# COMMAND ----------

from pyspark.sql.functions import col

df = spark.read.csv(
    "/FileStore/tables/BigMart_Sales.csv",
    header=True,
    schema=my_struct_schema
)

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
df.printSchema()


# COMMAND ----------

# MAGIC %md
# MAGIC ###  SELECT

# COMMAND ----------

df.display()

# COMMAND ----------

df.select('Item_Identifier','Item_Weight','Item_Fat_Content').display()
#df.select(col('Item_Identifier'),col('Item_Weight'),col('Item_Fat_Content')).display()  this also same

# COMMAND ----------

# MAGIC %md
# MAGIC ### ALIAS

# COMMAND ----------

#df.select(col('Item_Identifier').alias('Item_ID')).display()
df = spark.table("workspace.default.big_mart_sales")
from pyspark.sql.functions import col

display(
    df.select(col("Item_Identifier").alias("Item_ID"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### FILTER

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-1

# COMMAND ----------

df.filter(col('Item_Fat_Content')=='Regular').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-2

# COMMAND ----------

df.filter( (col("Item_Type") == "Soft Drinks") & (col("Item_Weight") < 10) ).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-3

# COMMAND ----------

df.filter((col('Outlet_Size').isNull()) &(col('Outlet_Location_Type').isin('Tier 1','Tier 2'))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### WithColumnRenamed

# COMMAND ----------

df.withColumnRenamed('Item_Weight','Item_Wt').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### withColumn

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-1

# COMMAND ----------

from pyspark.sql.functions import lit
df=df.withColumn('flag',lit('new'))


# COMMAND ----------

df.display()

# COMMAND ----------

df.withColumn('multiply',col('Item_Weight')*col('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###  Scenario-2

# COMMAND ----------

from pyspark.sql.functions import col, regexp_replace
display(df.withColumn("Item_Fat_Content", regexp_replace(col("Item_Fat_Content"), "Regular", "Reg")))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Type Casting

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StringType

# Create Spark session
spark = SparkSession.builder.appName("FixDF").getOrCreate()

# Read CSV into DataFrame
df = spark.read.csv(
    "/FileStore/tables/BigMart_Sales.csv",  # ✅ change to your actual path
    header=True,
    inferSchema=True
)

# COMMAND ----------

df = df.withColumn("Item_Weight", col("Item_Weight").cast(StringType()))


# COMMAND ----------

from pyspark.sql.functions import col
from pyspark.sql.types import StringType

# Load table instead of CSV
df = spark.table("workspace.default.big_mart_sales")

# Cast Item_Weight to string
df2 = df.withColumn("Item_Weight", col("Item_Weight").cast(StringType()))

# Verify schema
df2.printSchema()




# COMMAND ----------

# MAGIC %md
# MAGIC ### Sorting

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-1

# COMMAND ----------

from pyspark.sql.functions import col 
df = spark.table("workspace.default.big_mart_sales")

df.sort(col("Item_Weight").desc()).display()



# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-2

# COMMAND ----------

df.sort(col("Item_Visibility").asc()).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-3

# COMMAND ----------

df.sort(["Item_Weight","Item_Visibility"],ascending=[0,0]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-4

# COMMAND ----------

df.sort(["Item_Weight","Item_Visibility"],ascending=[0,1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Limit

# COMMAND ----------

df.limit(10).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Drop

# COMMAND ----------

# MAGIC %md
# MAGIC ### scenario-1

# COMMAND ----------

df.drop('Item_Visibility').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-2

# COMMAND ----------

df.drop('Item_Visibility','Item_Type').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Drop Duplicates

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
df.dropDuplicates().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-2

# COMMAND ----------

df.drop_duplicates(subset=['Item_Type']).display()

# COMMAND ----------

df.distinct().display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION and UNION BY NAME

# COMMAND ----------

# MAGIC %md
# MAGIC ### Preparing Dataframes

# COMMAND ----------

data1 = [('1','kad'),
        ('2','sid')]
schema1 = 'id STRING, name STRING' 

df1 = spark.createDataFrame(data1,schema1)

data2 = [('3','rahul'),
        ('4','jas')]
schema2 = 'id STRING, name STRING' 

df2 = spark.createDataFrame(data2,schema2)

# COMMAND ----------


df1.display()

# COMMAND ----------


df2.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------


data1 = [('kad','1',),
        ('sid','2',)]
schema1 = 'name STRING, id STRING' 

df1 = spark.createDataFrame(data1,schema1)

df1.display()

# COMMAND ----------

df1.union(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### UNION BY NAME

# COMMAND ----------

df1.unionByName(df2).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### STRING FUNCTIONS

# COMMAND ----------

# MAGIC %md
# MAGIC ### Initcap()

# COMMAND ----------

from pyspark.sql.functions import initcap, col,upper,lower

df = spark.table("workspace.default.big_mart_sales")

# df.select(initcap(col("Item_Type"))).display()
# df.select(upper('Item_Type').alias('upper_Item_Type')).display()
df.select(lower('Item_Type').alias('upper_Item_Type')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Date_Function

# COMMAND ----------

# MAGIC %md
# MAGIC ### Current_Date

# COMMAND ----------

from pyspark.sql.functions import current_date
df = df.withColumn('curr_date',current_date())

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Date_Add

# COMMAND ----------

from pyspark.sql.functions import *
df = df.withColumn('week_after',date_add('curr_date',7))

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Date_Sub()

# COMMAND ----------

df.withColumn('week_before',date_sub('curr_date',7)).display()

# COMMAND ----------

df.withColumn('week_before',date_add('curr_date',-7)).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### DateDIFF

# COMMAND ----------

from pyspark.sql.functions import date_add, datediff

df = df.withColumn('week_after', date_add('curr_date', 7))
df = df.withColumn('datediff', datediff('week_after', 'curr_date'))

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Date_Format

# COMMAND ----------

from pyspark.sql.functions import date_add

df = df.withColumn('week_after', date_add('curr_date', 7))
df = df.withColumn('datediff', datediff('week_after', 'curr_date'))

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### HANDLING NULLS

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dropping Nulls

# COMMAND ----------


df = spark.table("workspace.default.big_mart_sales")

df.dropna("all").display()

# COMMAND ----------

df.dropna("any").display()

# COMMAND ----------



# COMMAND ----------

df.dropna(subset=["Outlet_Size"]).display()

# COMMAND ----------

df.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filling Null Values

# COMMAND ----------

df.fillna('NotAvailable').display()

# COMMAND ----------

df.fillna('NotAvailable',subset=['Outlet_Size']).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### SPLIT AND INDEXING

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Split

# COMMAND ----------

from pyspark.sql.functions import split
df.withColumn('Outlet_Type',split('Outlet_Type',' ')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Indexing

# COMMAND ----------

df.withColumn('Outlet_Type',split('Outlet_Type',' ')[1]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ###EXPLODE

# COMMAND ----------


df_exp = df.withColumn('Outlet_Type',split('Outlet_Type',' ')).display()

# COMMAND ----------

from pyspark.sql.functions import explode   
df_exp = df.withColumn('Outlet_Type',split('Outlet_Type',' '))
df_exp.withColumn('Outlet_Type',explode('Outlet_Type')).display()

# COMMAND ----------

from pyspark.sql.functions import array_contains
df_exp.withColumn('Type1_flag',array_contains('Outlet_Type','Type1')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### GROUP_BY

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-1

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")

df.display()

# COMMAND ----------

from pyspark.sql.functions import sum, col

df.groupBy('Item_Type').agg(sum('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenrio-2

# COMMAND ----------

from pyspark.sql.functions import avg   
df.groupBy('Item_Type').agg(avg('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-3

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP')).alias('Item_MRP').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### scenario-4

# COMMAND ----------

df.groupBy('Item_Type','Outlet_Size').agg(sum('Item_MRP'),avg('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Collect List

# COMMAND ----------

data = [('user1','book1'),
        ('user1','book2'),
        ('user2','book2'),
        ('user2','book4'),
        ('user3','book1')]

schema = 'user string, book string'

df_book = spark.createDataFrame(data,schema)

df_book.display()

# COMMAND ----------

from pyspark.sql.functions import collect_list
df_book.groupBy('user').agg(collect_list('book')).display()

# COMMAND ----------

df.select('Item_Type','Outlet_Size','Item_MRP').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### PIVOT

# COMMAND ----------

from pyspark.sql.functions import avg
df = spark.table("workspace.default.big_mart_sales")
df.groupBy('Item_Type').pivot('Outlet_Size').agg(avg('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### When-Otherwise

# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-1

# COMMAND ----------

from pyspark.sql.functions import when, col
df = spark.table("workspace.default.big_mart_sales")
df = df.withColumn(
    'veg_flag',
    when(col('Item_Type') == 'Meat', 'Non_Veg').otherwise('Veg')
)

df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### Scenario-2

# COMMAND ----------

from pyspark.sql.functions import when, col
df.withColumn('veg_exp_flag',when(((col('veg_flag')=='Veg') & (col('Item_MRP')<100)),'Veg_Inexpensive')\
                            .when((col('veg_flag')=='Veg') & (col('Item_MRP')>100),'Veg_Expensive')\
                            .otherwise('Non_Veg')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### JOINS
# MAGIC

# COMMAND ----------

dataj1 = [('1','gaur','d01'),
          ('2','kit','d02'),
          ('3','sam','d03'),
          ('4','tim','d03'),
          ('5','aman','d05'),
          ('6','nad','d06')] 

schemaj1 = 'emp_id STRING, emp_name STRING, dept_id STRING' 

df1 = spark.createDataFrame(dataj1,schemaj1)

dataj2 = [('d01','HR'),
          ('d02','Marketing'),
          ('d03','Accounts'),
          ('d04','IT'),
          ('d05','Finance')]

schemaj2 = 'dept_id STRING, department STRING'

df2 = spark.createDataFrame(dataj2,schemaj2)

# COMMAND ----------

df1.display()

df2.display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Inner_Join

# COMMAND ----------

df1.join(df2, df1['dept_id']==df2['dept_id'],'inner').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Left_Join

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'left').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### RIGHT JOIN

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'right').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### ANTI JOIN

# COMMAND ----------

df1.join(df2,df1['dept_id']==df2['dept_id'],'anti').display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### WINDOW FUNCTIONS

# COMMAND ----------

# MAGIC %md
# MAGIC ### ROW_NUMBER()

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, col

# COMMAND ----------

windowSpec = Window.partitionBy("Outlet_Type").orderBy("Item_Identifier")

df = df.withColumn("rowCol", row_number().over(windowSpec))
df.display()


# COMMAND ----------

# MAGIC %md
# MAGIC ### RANK VS DENSE RANK

# COMMAND ----------

from pyspark.sql.functions import rank
df.withColumn('rank',rank().over(Window.orderBy('Item_Identifier'))).display()

# COMMAND ----------

df.withColumn('rank',rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

from pyspark.sql.functions import dense_rank
df.withColumn('rank',rank().over(Window.orderBy(col('Item_Identifier').desc())))\
    .withColumn('denseRank',dense_rank().over(Window.orderBy(col('Item_Identifier').desc()))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### Commulative Sum

# COMMAND ----------

from pyspark.sql.functions import sum
df.withColumn('cumsum',sum('Item_MRP').over(Window.orderBy('Item_Type'))).display()

# COMMAND ----------

df.withColumn('cumsum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding, Window.currentRow))).display()

# COMMAND ----------

df.withColumn('totalsum',sum('Item_MRP').over(Window.orderBy('Item_Type').rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing))).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### USER DEFINED FUNCTIONS (UDF)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step-1
# MAGIC

# COMMAND ----------

def my_func(x):
    return x*x

# COMMAND ----------

# MAGIC %md
# MAGIC ### Step-2

# COMMAND ----------

my_udf=udf(my_func)

# COMMAND ----------

# DBTITLE 1,hColumn
df.withColumn('mynewcol',my_udf('Item_MRP')).display()

# COMMAND ----------

# MAGIC %md
# MAGIC ### data Writing

# COMMAND ----------

# MAGIC %md
# MAGIC ### CSV
# MAGIC

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")

df.write \
  .format("delta") \
  .mode("overwrite") \
  .saveAsTable("workspace.default.big_mart_sales_delta")


# COMMAND ----------

# MAGIC %md
# MAGIC ### APPEND

# COMMAND ----------

# Append new data to the same Delta table
df.write \
  .format("delta") \
  .mode("append") \
  .saveAsTable("workspace.default.big_mart_sales_delta")


# COMMAND ----------

# MAGIC %md
# MAGIC ### OVERWRITE

# COMMAND ----------

# Replace all data in the Delta table
df.write \
  .format("delta") \
  .mode("overwrite") \
  .saveAsTable("workspace.default.big_mart_sales_overwrite")


# COMMAND ----------

# MAGIC %md
# MAGIC ### ERROR

# COMMAND ----------

# Try writing with error mode
df.write \
  .format("delta") \
  .mode("error") \
  .saveAsTable("workspace.default.big_mart_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC ### IGNORE

# COMMAND ----------

df.write \
  .format("delta") \
  .mode("ignore") \
  .saveAsTable("workspace.default.big_mart_sales")

# COMMAND ----------

# MAGIC %md
# MAGIC ### PARQUET

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")

# Save as Delta table (works in Unity Catalog)
df.write.format('delta') \
    .mode('overwrite') \
    .saveAsTable("workspace.default.my_table")

# Display the table
display(spark.table("workspace.default.my_table"))


# COMMAND ----------

# MAGIC %md
# MAGIC ### SPARK SQL

# COMMAND ----------

# MAGIC %md
# MAGIC ### createTempView

# COMMAND ----------

df = spark.table("workspace.default.big_mart_sales")
df.createTempView('my_view')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from my_view
# MAGIC select * from my_view where Item_Fat_Content = 'Low Fat'

# COMMAND ----------

df_sql = spark.sql("select * from my_view where Item_Fat_Content = 'Lf'")

# COMMAND ----------

df_sql.display()

# COMMAND ----------

