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

# Script generated for node step_trainer_trusted
step_trainer_trusted_node1779204002290 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="step_trainer_trusted_node1779204002290")

# Script generated for node accelerometer_trusted
accelerometer_trusted_node1779204018378 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="accelerometer_trusted_node1779204018378")

# Script generated for node SQL Query
SqlQuery581 = '''
SELECT
    myDataSource.sensorreadingtime,
    myDataSource.serialnumber,
    myDataSource.distancefromobject,
    myDataSource1.user,
    myDataSource1.timestamp,
    myDataSource1.x,
    myDataSource1.y,
    myDataSource1.z
FROM myDataSource
JOIN myDataSource1
ON myDataSource.sensorreadingtime = myDataSource1.timestamp
'''
SQLQuery_node1779204039448 = sparkSqlQuery(glueContext, query = SqlQuery581, mapping = {"myDataSource":step_trainer_trusted_node1779204002290, "myDataSource1":accelerometer_trusted_node1779204018378}, transformation_ctx = "SQLQuery_node1779204039448")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1779204039448, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779203973375", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1779204074835 = glueContext.getSink(path="s3://rhproject/machine_learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1779204074835")
AmazonS3_node1779204074835.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
AmazonS3_node1779204074835.setFormat("json")
AmazonS3_node1779204074835.writeFrame(SQLQuery_node1779204039448)
job.commit()