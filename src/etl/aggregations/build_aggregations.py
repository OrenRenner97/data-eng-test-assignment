"""
Aggregation builders for creating data marts.
Each function builds a specific aggregation grouped by reg_date and a dimension.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_base_aggregation(df: DataFrame, group_by_cols: list) -> DataFrame:
    """
    Universal aggregation function that builds impression_count and event_counts.
    
    Uses pivot for efficient event counting by tag type.
    
    Args:
        df: Joined dataframe with impressions and events
        group_by_cols: List of columns to group by (must include reg_date)
    
    Returns:
        Aggregated dataframe with impression_count and event counts per tag
    """
    # First, aggregate impressions count
    df_impressions = df.groupBy(*group_by_cols).agg(
        F.count("*").alias("impression_count")
    )
    
    # Then, aggregate events by tag using pivot for efficient handling
    # Filter out null tags (impressions without events)
    df_with_events = df.filter(F.col("tag").isNotNull())
    
    # Use pivot to create columns for each tag type
    # Pivot will handle the case when there are no events gracefully
    df_events_pivot = df_with_events.groupBy(*group_by_cols).pivot("tag").agg(
        F.count("*").alias("event_count")
    )
    
    # Rename pivot columns to have consistent naming
    # Get all columns except group_by_cols
    event_cols = [col for col in df_events_pivot.columns if col not in group_by_cols]
    rename_dict = {col: f"event_count_{col}" for col in event_cols}
    df_events_renamed = df_events_pivot
    for old_name, new_name in rename_dict.items():
        df_events_renamed = df_events_renamed.withColumnRenamed(old_name, new_name)
    
    # Join impressions and events aggregations
    df_agg = df_impressions.join(
        df_events_renamed,
        on=group_by_cols,
        how="left"
    )
    
    # Fill null event counts with 0
    event_count_cols = [col for col in df_agg.columns if col.startswith("event_count_")]
    for col in event_count_cols:
        df_agg = df_agg.withColumn(col, F.coalesce(F.col(col), F.lit(0)))
    
    return df_agg


def build_mm_dma_aggregation(df: DataFrame) -> DataFrame:
    """
    Build aggregation grouped by reg_date and mm_dma.
    
    Args:
        df: Joined dataframe with impressions and events
    
    Returns:
        Aggregated dataframe with impression_count and event counts
    """
    return build_base_aggregation(df, ["reg_date", "mm_dma"])


def build_site_id_aggregation(df: DataFrame) -> DataFrame:
    """
    Build aggregation grouped by reg_date and site_id.
    
    Args:
        df: Joined dataframe with impressions and events
    
    Returns:
        Aggregated dataframe with impression_count and event counts
    """
    return build_base_aggregation(df, ["reg_date", "site_id"])


def build_hardware_aggregation(df: DataFrame) -> DataFrame:
    """
    Build aggregation grouped by reg_date and hardware.
    
    Args:
        df: Joined dataframe with impressions and events
    
    Returns:
        Aggregated dataframe with impression_count and event counts
    """
    return build_base_aggregation(df, ["reg_date", "hardware"])

