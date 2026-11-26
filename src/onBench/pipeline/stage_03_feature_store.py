from src.onBench.config.configuration import ConfigurationManager
from src.onBench.components.feature_store import FeatureStore
from src.onBench import logger

import snowflake.snowpark as sp
from src.onBench.utils.snowflake_utils import get_snowpark_session


STAGE_NAME = "Feature store stage"

class FeatureStorePipeline:
    def __init__(self, deployment = False):
        self.deployment = deployment
        pass

    def main(self, session):

        if self.deployment:
            config = ConfigurationManager(session)
        else:
            config = ConfigurationManager()

        feature_store_config = config.get_feature_store_config()
        global_config = config.get_global_config()
        feature_store = FeatureStore(
            config=feature_store_config,
            global_config=global_config
            )

        #df = feature_store._build_candidate_joborder_proximity_matches(session)
        #feature_store.write_table(df, feature_store.config.output_table)
        df = feature_store.compute_features_candidate_joborder(session)
        feature_store.write_table(df, feature_store.config.output_table)
        


def run_feature_store_pipeline(session: sp.Session) -> None:
    STAGE_NAME = "Feature Store stage"
    try:
        logger.info(f">>>>>> stage {STAGE_NAME} started <<<<<<") 
        feature_store = FeatureStorePipeline(deployment=True)
        feature_store.main(session)
        logger.info(f">>>>>> stage {STAGE_NAME} completed <<<<<<\n\nx==========x")
    except Exception as e:
        logger.exception(e)
        raise e   
