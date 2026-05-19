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

# Script generated for node Accel_Landing
Accel_Landing_node1779202127646 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_landing", transformation_ctx="Accel_Landing_node1779202127646")

# Script generated for node customer_trusted
customer_trusted_node1779202112684 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="customer_trusted_node1779202112684")

# Script generated for node SQL Query
SqlQuery512 = '''
SELECT accel_landing.*
FROM accel_landing
JOIN cust_trusted
ON accel_landing.user = cust_trusted.email
'''
SQLQuery_node1779202147001 = sparkSqlQuery(glueContext, query = SqlQuery512, mapping = {"cust_trusted":customer_trusted_node1779202112684, "accel_landing":Accel_Landing_node1779202127646}, transformation_ctx = "SQLQuery_node1779202147001")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1779202147001, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779202003493", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1779202302281 = glueContext.getSink(path="s3://rhproject/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1779202302281")
AmazonS3_node1779202302281.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AmazonS3_node1779202302281.setFormat("json")
AmazonS3_node1779202302281.writeFrame(SQLQuery_node1779202147001)
job.commit()