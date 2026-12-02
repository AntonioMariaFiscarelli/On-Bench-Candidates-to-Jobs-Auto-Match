from src.onBench import logger
from snowflake.snowpark.functions import col, when, lit, coalesce, call_function

from datetime import date, datetime

from src.onBench.entity.config_entity import FeatureStoreConfig, GlobalConfig


class FeatureStore:
    """
    This class is used to manage the feature store implementation.
    It provides methos for:
    """

    def __init__(
            self, 
            config: FeatureStoreConfig,
            global_config: GlobalConfig,
            ):
        self.config = config
        self.global_config = global_config
        self.curr_ts = datetime.now()


    def _embedding_similarity_expr(
            self,
            input_column_1: str,
            input_column_2: str
            ):
        """Builds the expression to compute cosine similarity between
        two embedding columns.

        Args:
            input_column_1 (string):
                Name of the first embedding column.

            input_column_2 (string):
                Name of the second embedding column.

        Returns:
            expr (Snowpark expression):
                Expression computing cosine similarity between the two
                embeddings.
        """

        expr = call_function(
            "VECTOR_COSINE_SIMILARITY",
            col(input_column_1),
            col(input_column_2)
        )

        return expr


    def _location_match_score_expr(
            self,
            column_pairs: list[tuple[str, str]],
            scores: list[float]
            ):
        """Builds the expression to compute a hierarchical location match score.

        The first matching pair determines the score. Null values never match.

        Args:
            column_pairs (list[tuple[str, str]]):
                Ordered list of column pairs to compare, from most specific to least specific.

                Example:
                [
                    ("cap", "cap_jo"),
                    ("city", "city_jo"),
                    ("province", "province_jo"),
                    ("region", "region_jo")
                ]

            scores (list[float]):
                Score associated with each column pair.

                Example:
                [1.0, 0.8, 0.4, 0.1]

        Returns:
            expr (Snowpark expression):
                Expression computing the location match score.
        """

        if len(column_pairs) != len(scores):
            raise ValueError(
                "column_pairs and scores must have the same length."
            )

        expr = lit(0.0)

        for (column_1, column_2), score in reversed(
            list(zip(column_pairs, scores))
        ):
            expr = when(
                col(column_1).is_not_null()
                & col(column_2).is_not_null()
                & (col(column_1) == col(column_2)),
                lit(score)
            ).otherwise(expr)

        return expr


    def _build_candidate_joborder_proximity_matches(
        self,
        session
    ):
        """
        Builds a geographic candidate-joborder matching table using the precomputed location distance lookup.

        ==============
        Output table will contain:
            - candidate_id_bh
            - joborder_id_bh
            - distance_main
            - distance_job_site

        Input datasets

        Candidate tables must contain:
            - candidate_id_bh
            - resolved_cap
            - resolved_city
            - job_site_cap
            - job_site_city
        Joborder tables must contain:
            - joborder_id_bh
            - resolved_cap
            - resolved_city
        LOCATION_DISTANCE table must contain:
            - from_cap
            - from_city
            - to_cap
            - to_city
            - distance_km

        
        ==============
        Candidate locations are represented by:
            - (resolved_cap, resolved_city):
                Candidate's main/current location.
            - (job_site_cap, job_site_city):
                Candidate's most recent job location.

        Joborder locations are represented by:
            - (resolved_cap, resolved_city):
                Joborder's main location.

        Geographic proximity is determined through the LOCATION_DISTANCE table, which already contains all location pairs within 100 km.

        LOCATION_DISTANCE supports the following location granularities:
            (cap, city)
                Exact location.
            (NULL, city)
                Generic location representing a city associated with multiple CAPs.
            (cap, NULL)
                Generic location representing a CAP shared by multiple municipalities.

        Since NULL is treated as a valid location component, all location comparisons are performed using null-safe equality.

        A candidate-joborder pair is considered a geographic match when at least one of the following conditions is satisfied:
            1. Candidate main location is within 100 km of the joborder location.
            2. Candidate last job location is within 100 km of the joborder location.

        The resulting table contains at most one row per (candidate_id_bh, joborder_id_bh) pair and exposes the distance
        associated with each matching criterion independently.


        Args:
            session (Session): Snowflake session.

        Returns:
            DataFrame: candidate-joborder match dataframe.  
        """

        """
        How to check whether it's working:

        select c.candidate_id_bh, c.resolved_cap, c.resolved_city, j.joborder_id_bh, j.resolved_cap, j.resolved_city, m.*
        from MPG_IT_ONBENCH_TEST_CANDIDATE_JOBORDER_MATCH m
        left join MPG_IT_ONBENCH_TEST_CANDIDATE_CLEANED c on c.candidate_id_bh = m.candidate_id_bh
        left join MPG_IT_ONBENCH_TEST_JOBORDER_CLEANED j on j.joborder_id_bh = m.joborder_id_bh
        where distance_main < 5 and distance_job_site < 5
        order by distance_main desc
        """


        config = self.config
        database = config.database
        schema = config.schema
        candidate_table = config.input_table_candidate
        joborder_table = config.input_table_joborder
        distance_table = config.italian_cities_distance_table

        candidate_df = session.table(
            f"{database}.{schema}.{candidate_table}"
        )

        joborder_df = session.table(
            f"{database}.{schema}.{joborder_table}"
        )

        location_distance_df = session.table(
            f"{database}.{schema}.{distance_table}"
        )


        # ==========================================================
        # Standardize candidate and joborder location columns
        # ==========================================================

        candidate_main_df = (
            candidate_df
            .select(
                "candidate_id_bh",
                "resolved_cap",
                "resolved_city",
            )
            .with_column_renamed("resolved_cap", "candidate_cap")
            .with_column_renamed("resolved_city", "candidate_city")
        )

        
        candidate_job_site_df = (
            candidate_df
            .select(
                "candidate_id_bh",
                "job_site_cap",
                "job_site_city",
            )
            .with_column_renamed("job_site_cap", "candidate_job_site_cap")
            .with_column_renamed("job_site_city", "candidate_job_site_city")
        )

        joborder_location_df = (
            joborder_df
            .select(
                "joborder_id_bh",
                "resolved_cap",
                "resolved_city",
                #*columns_joborder
            )
            .with_column_renamed("resolved_cap", "joborder_cap")
            .with_column_renamed("resolved_city", "joborder_city")
        )


        # ==========================================================
        # Candidate main location -> Joborder location matches
        # ==========================================================

        main_match_df = (
            candidate_main_df
            .join(
                location_distance_df,
                (
                    col("candidate_cap").eqNullSafe(col("from_cap"))
                )
                &
                (
                    col("candidate_city").eqNullSafe(col("from_city"))
                ),
                how="inner"
            )
            .join(
                joborder_location_df,
                (
                    col("joborder_cap").eqNullSafe(col("to_cap"))
                )
                &
                (
                    col("joborder_city").eqNullSafe(col("to_city"))
                ),
                how="inner"
            )
            .select(
                "candidate_id_bh",
                "joborder_id_bh",
                col("distance_km").alias("distance_main")
            )
        )

        # ==========================================================
        # Candidate job-site location -> Joborder location matches
        # ==========================================================

        job_site_match_df = (
            candidate_job_site_df
            .join(
                location_distance_df,
                (
                    col("candidate_job_site_cap").eqNullSafe(col("from_cap"))
                )
                &
                (
                    col("candidate_job_site_city").eqNullSafe(col("from_city"))
                ),
                how="inner"
            )
            .join(
                joborder_location_df,
                (
                    col("joborder_cap").eqNullSafe(col("to_cap"))
                )
                &
                (
                    col("joborder_city").eqNullSafe(col("to_city"))
                ),
                how="inner"
            )
            .select(
                "candidate_id_bh",
                "joborder_id_bh",
                col("distance_km").alias("distance_job_site")
            )
        )



        # ==========================================================
        # Merge main-location and job-site matches
        # ==========================================================
        result = (
            main_match_df
            .join(
                job_site_match_df,
                (
                    main_match_df.col("candidate_id_bh")
                    == job_site_match_df.col("candidate_id_bh")
                )
                &
                (
                    main_match_df.col("joborder_id_bh")
                    == job_site_match_df.col("joborder_id_bh")
                ),
                how="full",
            )
            .select(
                coalesce(
                    main_match_df.col("candidate_id_bh"),
                    job_site_match_df.col("candidate_id_bh")
                ).alias("candidate_id_bh"),
                coalesce(
                    main_match_df.col("joborder_id_bh"),
                    job_site_match_df.col("joborder_id_bh")
                ).alias("joborder_id_bh"),
                col("distance_main"),
                col("distance_job_site")
            )
        )


        return result


    def compute_features_candidate_joborder(
            self, 
            session
            ):
        """
        Computes and incrementally updates candidate-joborder matching features.

        The function generates candidate-joborder pairs based on geographic
        proximity and computes similarity features between candidate and
        joborder features.

        Candidate-joborder pairs are created when at least one of the following
        conditions is satisfied:
        - the candidate's main location is within the configured distance
        threshold from the joborder location
        - the candidate's latest job location is within the configured
        distance threshold from the joborder location

        The function uses candidate and joborder feature tables previously
        generated by the data transformation pipeline. These tables contain, 
        among others, embedding-based representations of skills, certifications 
        and job titles.

        On the first execution, all similarity features are computed.

        On subsequent executions, similarity features are recomputed only when:
        - the candidate-joborder pair is new
        - the underlying candidate feature was recomputed
        - the underlying joborder feature was recomputed

        Existing similarity features are reused whenever possible, reducing
        unnecessary computations.

        The input tables require the following columns.

        Candidate feature table:
            "candidate_id_bh",
            "resolved_cap",
            "resolved_city",
            "resolved_province",
            "resolved_region",
            "skills_emb",
            "certifications_emb",
            "job_first_emb",
            "job_intermediate_emb",
            "job_last_emb",
            "days_onbench_last",
            "days_onbench_perc",
            "absenteeism_rate",
            "proc_resolved_location",
            "proc_skills_emb",
            "proc_certifications_emb",
            "proc_job_first_emb",
            "proc_job_intermediate_emb",
            "proc_job_last_emb",

        Joborder feature table:
            "joborder_id_bh",
            "resolved_cap",
            "resolved_city",
            "resolved_province",
            "resolved_region",
            "skills_emb",
            "certifications_emb",
            "ruolo_lavorativo_standard_mpg_emb",
            "proc_resolved_location",
            "proc_skills_emb",
            "proc_certifications_emb",
            "proc_ruolo_lavorativo_standard_mpg_emb",

        Generated features include:
            - proximity_score
            - skills_similarity
            - certifications_similarity
            - job_first_similarity
            - job_intermediate_similarity
            - job_last_similarity

        The output dataset also contains:
            - candidate_id_bh
            - joborder_id_bh
            - distance_main
            - distance_site
            - days_onbench_last
            - days_onbench_perc
            - absenteeism_rate


        Args:
            session (Session):
                Active Snowpark session.

        Returns:
            DataFrame:
                Candidate-joborder feature store containing proximity
                matches, similarity features and processing flags.
        """

        database = self.config.database
        schema = self.config.schema
        input_table_candidate = self.config.input_table_candidate
        input_table_joborder = self.config.input_table_joborder
        output_table = self.config.output_table


        # --------------------------------------------------------------
        # Load candidate and joborder feature tables
        # --------------------------------------------------------------

        candidate_df = session.table(
            f"{database}.{schema}.{input_table_candidate}"
        )

        joborder_df = session.table(
            f"{database}.{schema}.{input_table_joborder}"
        )


        # --------------------------------------------------------------
        # Generate candidate-joborder pairs based on geographic proximity
        # --------------------------------------------------------------
        # A pair is generated only when at least one candidate location
        # is within the configured threshold distance from the joborder
        # location.
        # --------------------------------------------------------------

        df = self._build_candidate_joborder_proximity_matches(
            session
        )

        original_columns = df.columns


        # --------------------------------------------------------------
        # Define candidate and joborder attributes required by downstream features
        # --------------------------------------------------------------
        # Processing flags identify which candidate attributes were
        # regenerated since the previous execution.
        # --------------------------------------------------------------

        candidate_columns = [
            "candidate_id_bh",

            "resolved_cap",
            "resolved_city",
            "resolved_province",
            "resolved_region",

            "skills_emb",
            "certifications_emb",
            "job_first_emb",
            "job_intermediate_emb",
            "job_last_emb",

            "days_onbench_last",
            "days_onbench_perc",
            "absenteeism_rate",

            "proc_resolved_location",
            "proc_skills_emb",
            "proc_certifications_emb",
            "proc_job_first_emb",
            "proc_job_intermediate_emb",
            "proc_job_last_emb",
        ]

        joborder_columns = [
            "joborder_id_bh",

            "resolved_cap",
            "resolved_city",
            "resolved_province",
            "resolved_region",
            
            "skills_emb",
            "certifications_emb",
            "ruolo_lavorativo_standard_mpg_emb",

            "proc_resolved_location",
            "proc_skills_emb",
            "proc_certifications_emb",
            "proc_ruolo_lavorativo_standard_mpg_emb",
        ]

        df = (
            df
            .join(
                candidate_df.select(
                    *candidate_columns
                ),
                "candidate_id_bh"
            )
            .join(
                joborder_df.select(
                    *joborder_columns
                ),
                "joborder_id_bh",
                rsuffix="_jo"
            )
        )


        # --------------------------------------------------------------
        # Determine whether this is an initial load or an incremental run
        # --------------------------------------------------------------
        # If the output table already exists, previously computed
        # features can potentially be reused.
        #
        # Otherwise all features will be computed from scratch.
        # --------------------------------------------------------------

        table_exists = (
            session.sql(
                f"SHOW TABLES LIKE '{output_table}' IN SCHEMA {database}.{schema}"
            ).count() > 0
        )

        df_old = (
            session.table(
                f"{database}.{schema}.{output_table}"
            )
            if table_exists
            else None
        )


        # --------------------------------------------------------------
        # Configure feature generation logic
        # --------------------------------------------------------------
        # Each configuration entry defines:
        #
        #   output_column
        #       Feature generated in the final dataset.
        #   expr
        #       Snowpark expression used to compute the feature.
        #   process_condition
        #       Boolean condition identifying when the feature must be
        #       recomputed during incremental executions.
        #
        # Features without an expression correspond to passthrough
        # attributes already available in the candidate/joborder dataset.
        # --------------------------------------------------------------

        feature_configs = [
            {
                "output_column": "proximity_score",
                "expr": self._location_match_score_expr(
                    [
                        ("resolved_cap", "resolved_cap_jo"),
                        ("resolved_city", "resolved_city_jo"),
                        ("resolved_province", "resolved_province_jo"),
                        ("resolved_region", "resolved_region_jo")
                        ],
                    [1.0, 0.8, 0.4, 0.1]
                ),
                "process_condition": (
                    col("proc_resolved_location")
                )
            },
            {
                "output_column": "skills_similarity",
                "expr": self._embedding_similarity_expr(
                    "skills_emb",
                    "skills_emb_jo"
                ),
                "process_condition": (
                    col("proc_skills_emb")
                    |
                    col("proc_skills_emb_jo")
                )
            },
            {
                "output_column": "certifications_similarity",
                "expr": self._embedding_similarity_expr(
                    "certifications_emb",
                    "certifications_emb_jo"
                ),
                "process_condition": (
                    col("proc_certifications_emb")
                    |
                    col("proc_certifications_emb_jo")
                )
            },
            {
                "output_column": "job_first_similarity",
                "expr": self._embedding_similarity_expr(
                    "job_first_emb",
                    "ruolo_lavorativo_standard_mpg_emb"
                ),
                "process_condition": (
                    col("proc_job_first_emb")
                    |
                    col("proc_ruolo_lavorativo_standard_mpg_emb")
                )
            },
            {
                "output_column": "job_intermediate_similarity",
                "expr": self._embedding_similarity_expr(
                    "job_intermediate_emb",
                    "ruolo_lavorativo_standard_mpg_emb"
                ),
                "process_condition": (
                    col("proc_job_intermediate_emb")
                    |
                    col("proc_ruolo_lavorativo_standard_mpg_emb")
                )
            },
            {
                "output_column": "job_last_similarity",
                "expr": self._embedding_similarity_expr(
                    "job_last_emb",
                    "ruolo_lavorativo_standard_mpg_emb"
                ),
                "process_condition": (
                    col("proc_job_last_emb")
                    |
                    col("proc_ruolo_lavorativo_standard_mpg_emb")
                )
            },
            {
                "output_column": "days_onbench_last",
            },
            {
                "output_column": "days_onbench_perc",
            },
            {
                "output_column": "absenteeism_rate",
            }
        ]


        # --------------------------------------------------------------
        # Compute or reuse features
        # --------------------------------------------------------------
        # The logic differs between:
        #
        #   Initial execution
        #       Every computed feature is generated.
        #
        #   Incremental execution
        #       Existing values are reused whenever possible.
        #
        # A feature is recomputed only when:
        #   - the candidate-joborder pair is new
        #   - the related candidate feature changed
        #   - the related joborder feature changed
        #
        # This minimizes expensive embedding similarity calculations
        # while guaranteeing consistency with the latest source data.
        # --------------------------------------------------------------
            
        output_columns = []

        for config in feature_configs:

            output_column = config["output_column"]
            flag_colum = f"proc_{output_column}"
            expr = config["expr"]  if "expr" in config else None
            process_condition = config["process_condition"] if "process_condition" in config else None

            # ----------------------------------------------------------
            # Features having an expression require calculation.
            # Passthrough attributes are handled separately and simply
            # selected into the final dataset.
            # ----------------------------------------------------------

            if expr is not None:

                # ------------------------------------------------------
                # No historical feature store exists.
                # Every feature is computed and marked as processed.
                # ------------------------------------------------------

                if not table_exists:
                    df = (
                        df
                        .with_column(
                            "proc_" + output_column,
                            lit(True)
                        )
                        .with_column(
                            output_column,
                            expr
                        )
                    )

                # ------------------------------------------------------
                # Reuse existing feature values whenever neither the
                # candidate-side nor joborder-side inputs changed.
                # Recompute only the subset of rows affected by new
                # entities or updated source features.
                # ------------------------------------------------------

                else:
                    df = self._update_feature(
                        df,
                        df_old,
                        [
                            "candidate_id_bh",
                            "joborder_id_bh"
                        ],
                        None,
                        output_column,
                        expr,
                        process_condition
                    )

            # ----------------------------------------------------------
            # Keep track of all generated and passthrough attributes
            # that must be exposed by the final feature store.
            # ----------------------------------------------------------

            output_columns = output_columns + [output_column] #[flag_colum, output_column]
            

        # --------------------------------------------------------------
        # Build final feature store projection
        # --------------------------------------------------------------
        # Preserve original proximity-matching columns and append all
        # generated features.
        # --------------------------------------------------------------
        
        output_columns = list(
            dict.fromkeys(output_columns)
            )

        df = df.select(
            *original_columns,
            *output_columns,
        )

        return df
    

    def _update_feature(
            self,
            df_new,
            df_old,
            id_column,
            input_columns,
            input_column_feat,
            expr,
            process_condition=None
        ):

        """
        Incrementally updates a feature column by recomputing values only for
        rows whose source value is new or has changed.

        The function compares the current input dataframe with the previously
        processed output table using the specified identifier column.

        A row is marked for reprocessing when:
        - the row does not exist in the previous output table
        - the source column value has changed
        - a previously null value becomes non-null
        - a previously non-null value becomes null

        Rows whose source value has not changed reuse the previously computed
        feature value, avoiding unnecessary calls to Snowflake Cortex functions
        and reducing credit consumption.

        Change detection uses ``eqNullSafe`` so that null values are compared
        correctly.

        Processing logic:

        A      A_old    row_exists_old    Reprocess    Description
        ----------------------------------------------------------
        x      x        True              False        Existing row, unchanged value
        x      y        True              True         Existing row, changed value
        x      NULL     NULL              True         New row
        x      NULL     True              True         Existing row, NULL -> value
        NULL   x        True              True         Existing row, value -> NULL
        NULL   NULL     NULL              True         New row with NULL value
        NULL   NULL     True              False        Existing row, NULL unchanged

        Row_exists_old = True if the row exists in the previous output table.

        Case 1: Existing row, unchanged value

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            x      x        True              False

            Example:
                New value:        "Python, SQL"
                Previous value:   "Python, SQL"
            Result:
                Existing feature is reused.

        Case 2: Existing row, changed value

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            x      y        True              True

            Example:
                New value:        "Python, SQL, Snowflake"
                Previous value:   "Python, SQL"
            Result:
                Feature is recomputed.

        Case 3: New row

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            x      NULL     NULL              True

            Example:
                Candidate did not previously exist.
            Result:
                Feature is computed for the first time.

        Case 4: Existing row, previously null

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            x      NULL     True              True

            Example:
                New value:        "Python"
                Previous value:   NULL
            Result:
                Feature is recomputed.

        Case 5: Existing row, value becomes null

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            NULL   x        True              True

            Example:
                New value:        NULL
                Previous value:   "Python"
            Result:
                Feature is recomputed.

        Case 6: New row with null value

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            NULL   NULL     NULL              True

            Example:
                New candidate with no source data.
            Result:
                Feature is processed according to the feature expression.

        Case 7: Existing row, null remains null

            A      A_old    row_exists_old    Reprocess
            -------------------------------------------
            NULL   NULL     True              False

            Example:
                New value:        NULL
                Previous value:   NULL
            Result:
                Existing feature is reused.

        Implementation overview:

        1. Identify rows that are new or whose source value changed.
        2. Execute the feature expression only on those rows.
        3. Join newly computed features back to the full dataset.
        4. Reuse previously computed values for unchanged rows.
        5. Create a ``proc_<feature>`` flag indicating whether the feature
        was recomputed during the current execution.

        Alternative processing mode (process_condition):

        When ``process_condition`` is provided, change detection based on
        ``input_columns`` is skipped.

        In this mode, a row is marked for reprocessing when:
        - the row does not exist in the previous output table
        - ``process_condition`` evaluates to True

        This mode is useful when the decision to recompute a feature is driven
        by external processing flags rather than by comparing input column
        values.

        Typical use cases include candidate-joborder matching features where:
        - the source embeddings are stored in separate candidate and joborder tables
        - the match table stores only the computed similarity scores
        - recomputation is triggered by candidate or joborder feature-processing
        flags, avoiding the need to persist embedding columns in the match table

        Processing logic in this mode:

        row_exists_old    process_condition    Reprocess    Description
        --------------------------------------------------------------
        True              False                False        Existing row, no recomputation required
        True              True                 True         Existing row, recomputation requested
        NULL              False                True         New row
        NULL              True                 True         New row

        Implementation overview when ``process_condition`` is used:

        1. Identify rows that are new or satisfy ``process_condition``.
        2. Execute the feature expression only on those rows.
        3. Join newly computed features back to the full dataset.
        4. Reuse previously computed values for rows not selected for processing.
        5. Create a ``proc_<feature>`` flag indicating whether the feature
        was recomputed during the current execution.

        Args:
            df_new (DataFrame):
                Current source dataframe.

            df_old (DataFrame):
                Previously processed output dataframe.

            id_column (list[str]):
                Unique row identifier column(s) used to match records
                between the current and previous datasets.

            input_columns (list[str] | None):
                Source columns used to generate the feature and detect
                changes. Ignored when ``process_condition`` is provided.

            input_column_feat (str):
                Feature column to create or update.

            expr:
                Snowpark expression used to compute the feature value.

            process_condition:
                Optional Snowpark boolean expression controlling which
                rows should be recomputed. When provided, input-column
                comparison is skipped and rows are recomputed whenever
                this condition evaluates to True or the row is new.

        Returns:
            DataFrame:
                Dataframe containing all original rows with the updated
                feature column and processing flag.
        """

        # --------------------------------------------------------------
        # Explicit process condition mode
        # --------------------------------------------------------------

        if process_condition is not None:

            df_to_process = (
                df_new
                .join(
                    df_old
                    .select(*id_column)
                    .with_column(
                        "row_exists_old",
                        lit(True)
                    ),
                    id_column,
                    "left"
                )
                .filter(
                    col("row_exists_old").is_null()
                    |
                    process_condition
                )
                .drop("row_exists_old")
            )

        # --------------------------------------------------------------
        # Input comparison mode
        # --------------------------------------------------------------

        else:

            old_columns = id_column + input_columns

            df_compare = (
                df_new
                .join(
                    df_old
                    .select(*old_columns)
                    .with_column(
                        "row_exists_old",
                        lit(True)
                    ),
                    id_column,
                    "left",
                    rsuffix="_old"
                )
            )

            change_conditions = [
                ~col(c).eqNullSafe(col(c + "_old"))
                for c in input_columns
            ]

            any_column_changed = reduce(
                lambda x, y: x | y,
                change_conditions
            )

            df_to_process = (
                df_compare
                .filter(
                    col("row_exists_old").is_null()
                    |
                    any_column_changed
                )
            )

            old_cols_to_drop = [
                c + "_old"
                for c in input_columns
            ]

            df_to_process = (
                df_to_process
                .drop(*old_cols_to_drop)
                .drop("row_exists_old")
            )

        # --------------------------------------------------------------
        # Compute feature only for selected rows
        # --------------------------------------------------------------

        df_to_process = (
            df_to_process
            .with_column(
                input_column_feat,
                expr
            )
            .select(
                *id_column,
                input_column_feat
            )
        )

        # --------------------------------------------------------------
        # Merge newly computed values with previous values
        # --------------------------------------------------------------

        df_result = (
            df_new
            .join(
                df_to_process,
                id_column,
                "left"
            )
            .join(
                df_old.select(
                    *id_column,
                    input_column_feat
                ),
                id_column,
                "left",
                rsuffix="_old"
            )
            .with_column(
                "proc_" + input_column_feat,
                when(
                    col(input_column_feat).is_not_null(),
                    lit(True)
                ).otherwise(
                    lit(False)
                )
            )
            .with_column(
                input_column_feat,
                coalesce(
                    col(input_column_feat),
                    col(input_column_feat + "_old")
                )
            )
            .drop(
                input_column_feat + "_old"
            )
        )

        return df_result


    def write_table(
            self, 
            df, 
            table_name = "output_table",
            mode = "overwrite"
            ):
        """Write a dataframe to a Snowflake table.

        Args:
            df (DataFrame): Snowpark dataframe to write.
            table_name (str): Target Snowflake table name.
        """

        df.write.save_as_table(
            table_name, 
            mode=mode
            )
        
        logger.info(f"Table {table_name} successfully written")
  

