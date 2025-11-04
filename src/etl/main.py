"""
Main entry point for the ETL pipeline.
Processes impressions and events data, creates aggregated data marts.
"""
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DateType

# Add parent directory to path for imports
sys.path.append(str(Path(__file__).parent))

from aggregations.build_aggregations import (
    build_mm_dma_aggregation,
    build_site_id_aggregation,
    build_hardware_aggregation
)


def create_spark_session(app_name: str = "DE Assignment ETL") -> SparkSession:
    """Create and configure Spark session."""
    spark = SparkSession.builder \
        .appName(app_name) \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.sources.partitionOverwriteMode", "static") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "1") \
        .config("spark.hadoop.mapred.output.committer.class", "org.apache.hadoop.mapred.FileOutputCommitter") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.cleanup-failures.ignored", "true") \
        .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .config("spark.hadoop.parquet.enable.summary-metadata", "false") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_impressions_data(spark: SparkSession, input_path: str):
    """Read impressions data from CSV file."""
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(input_path)
    
    return df


def read_events_data(spark: SparkSession, input_path: str):
    """Read events data from CSV file."""
    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv(input_path)
    
    return df


def transform_impressions(df_impressions):
    """Transform impressions dataframe: add reg_date column."""
    # Handle both string and timestamp by letting Spark infer date from the column
    df_transformed = df_impressions.withColumn(
        "reg_date",
        F.to_date(F.col("reg_time")).cast(DateType())
    )
    
    return df_transformed


def join_impressions_and_events(df_impressions, df_events):
    """Join impressions and events dataframes on uid."""
    # Left join to keep all impressions, even without events
    df_joined = df_impressions.join(
        df_events,
        on="uid",
        how="left"
    )
    
    return df_joined


def save_aggregation(df, output_path: str, partition_col: str = "reg_date"):
    """Save aggregated dataframe using temp local path, then copy to final output.

    This avoids rename/commit issues on bind-mounted volumes by first writing
    into a container-local path, and only then copying files to the bind mount.
    """
    import os
    import shutil
    import subprocess

    final_dirname = os.path.basename(output_path.rstrip("/"))
    temp_base = "/opt/spark/tmp_out"
    temp_output_path = os.path.join(temp_base, final_dirname)

    # Clean temp output if exists
    try:
        if os.path.exists(temp_output_path):
            shutil.rmtree(temp_output_path)
    except Exception:
        pass

    # Write to temp local path (executors will create subdirs)
    df.write \
        .mode("overwrite") \
        .partitionBy(partition_col) \
        .parquet(temp_output_path)

    # Ensure final directory exists
    os.makedirs(output_path, exist_ok=True)

    # Copy files preserving structure into final output
    # cp -a temp_output_path/. output_path/
    subprocess.check_call(["bash", "-lc", f"cp -a '{temp_output_path}/.' '{output_path}/'"])


def main(input_data_dir: str, output_dir: str, process_date: Optional[str] = None):
    """
    Main ETL pipeline function.
    
    Args:
        input_data_dir: Path to directory containing interview.X.csv and interview.y.csv
        output_dir: Path to directory where aggregated parquet files will be saved
    """
    print(f"Starting ETL pipeline at {datetime.now()}")
    
    # Initialize Spark session
    spark = create_spark_session()
    
    try:
        # Define input paths
        impressions_path = f"{input_data_dir}/interview.X.csv"
        events_path = f"{input_data_dir}/interview.y.csv"
        
        # Read data
        print("Reading impressions data...")
        df_impressions = read_impressions_data(spark, impressions_path)
        print(f"Impressions count: {df_impressions.count()}")
        
        print("Reading events data...")
        df_events = read_events_data(spark, events_path)
        print(f"Events count: {df_events.count()}")
        
        # Transform impressions: add reg_date
        print("Transforming impressions data...")
        df_impressions = transform_impressions(df_impressions)

        # Optional daily filtering for backfill/date-partitioned processing
        if process_date:
            print(f"Filtering impressions by process_date={process_date}...")
            df_impressions = df_impressions.filter(F.col("reg_date") == F.to_date(F.lit(process_date)))
        
        # Join impressions and events
        print("Joining impressions and events...")
        df_joined = join_impressions_and_events(df_impressions, df_events)
        print(f"Joined dataframe count: {df_joined.count()}")
        
        # Build aggregations
        print("Building aggregations...")
        
        # Aggregation 1: by reg_date and mm_dma
        print("Building aggregation by reg_date and mm_dma...")
        df_mm_dma = build_mm_dma_aggregation(df_joined)
        output_path_mm_dma = f"{output_dir}/mm_dma_aggregation"
        save_aggregation(df_mm_dma, output_path_mm_dma)
        print(f"Saved mm_dma aggregation to {output_path_mm_dma}")
        
        # Aggregation 2: by reg_date and site_id
        print("Building aggregation by reg_date and site_id...")
        df_site_id = build_site_id_aggregation(df_joined)
        output_path_site_id = f"{output_dir}/site_id_aggregation"
        save_aggregation(df_site_id, output_path_site_id)
        print(f"Saved site_id aggregation to {output_path_site_id}")
        
        # Aggregation 3: by reg_date and hardware
        print("Building aggregation by reg_date and hardware...")
        df_hardware = build_hardware_aggregation(df_joined)
        output_path_hardware = f"{output_dir}/hardware_aggregation"
        save_aggregation(df_hardware, output_path_hardware)
        print(f"Saved hardware aggregation to {output_path_hardware}")
        
        print(f"ETL pipeline completed successfully at {datetime.now()}")
        
    except Exception as e:
        print(f"Error in ETL pipeline: {str(e)}")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="ETL Pipeline for DE Assignment")
    parser.add_argument(
        "--input-dir",
        type=str,
        default="/data",
        help="Directory containing input CSV files"
    )
    parser.add_argument(
        "--output-dir",
        type=str,
        default="/output",
        help="Directory for output Parquet files"
    )
    parser.add_argument(
        "--process-date",
        type=str,
        default=None,
        help="Processing date (YYYY-MM-DD) to filter data for daily backfill"
    )
    
    args = parser.parse_args()
    
    main(args.input_dir, args.output_dir, args.process_date)

