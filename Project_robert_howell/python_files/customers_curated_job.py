import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node accel_trusted
accel_trusted_node1779203228749 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accel_trusted_node1779203228749")

# Script generated for node cust_trusted
cust_trusted_node1779203212710 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="cust_trusted_node1779203212710")

# Script generated for node SQL Query
SqlQuery451 = '''
SELECT DISTINCT cust_trusted.*
FROM cust_trusted
JOIN accel_trusted
ON cust_trusted.email = accel_trusted.user

'''
SQLQuery_node1779203243339 = sparkSqlQuery(glueContext, query = SqlQuery451, mapping = {"cust_trusted":cust_trusted_node1779203212710, "accel_trusted":accel_trusted_node1779203228749}, transformation_ctx = "SQLQuery_node1779203243339")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1779203243339, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779203170084", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1779203378653 = glueContext.getSink(path="s3://rhproject/customer/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1779203378653")
AmazonS3_node1779203378653.setCatalogInfo(catalogDatabase="stedi",catalogTableName="customers_curated")
AmazonS3_node1779203378653.setFormat("json")
AmazonS3_node1779203378653.writeFrame(SQLQuery_node1779203243339)
job.commit()