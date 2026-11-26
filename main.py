from src.onBench import logger
from src.onBench.utils.snowflake_utils import get_snowpark_session

from src.onBench.pipeline.stage_01_data_ingestion import DataIngestionPipeline
from src.onBench.pipeline.stage_02_data_transformation import DataTransformationPipeline
from src.onBench.pipeline.stage_03_feature_store import FeatureStorePipeline


from src.onBench.deployment.deployment import deploy_pipeline

import logging
logging.getLogger("snowflake").setLevel(logging.WARNING)
logging.getLogger("snowflake.connector").setLevel(logging.WARNING)
logging.getLogger("snowflake.snowpark").setLevel(logging.WARNING)


session = get_snowpark_session()

'''
try:
   deploy_pipeline(session)
except Exception as e:
   logger.exception(e)
   raise e
'''


'''

STAGE_NAME = "Data Ingestion stage"
try:
   logger.info(f">>>>>> stage {STAGE_NAME} started <<<<<<") 
   data_ingestion = DataIngestionPipeline()
   data_ingestion.main(session)
   logger.info(f">>>>>> stage {STAGE_NAME} completed <<<<<<\n\nx==========x")
except Exception as e:
    logger.exception(e)
    raise e




STAGE_NAME = "Data Transformation stage"
try:
   logger.info(f">>>>>> stage {STAGE_NAME} started <<<<<<")
   obj = DataTransformationPipeline()
   obj.main(session)
   logger.info(f">>>>>> stage {STAGE_NAME} completed <<<<<<\n\nx==========x")
except Exception as e:
   logger.exception(e)
   raise e

'''


STAGE_NAME = "Feature Store stage"
try:
   logger.info(f">>>>>> stage {STAGE_NAME} started <<<<<<")
   obj = FeatureStorePipeline()
   obj.main(session)
   logger.info(f">>>>>> stage {STAGE_NAME} completed <<<<<<\n\nx==========x")
except Exception as e:
   logger.exception(e)
   raise e

