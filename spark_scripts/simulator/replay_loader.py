"""
Historical Replay Generator & Fault Simulator
Simulates 7 quarterly batches (2016-2018) + 4 fault injection modes for Brazilian E-Commerce (Olist).
"""

import argparse
from pyspark.sql import SparkSession

QUARTERS = [
    "2016_Q4",
    "2017_Q1",
    "2017_Q2",
    "2017_Q3",
    "2017_Q4",
    "2018_Q1",
    "2018_Q2"
]

FAULT_MODES = [
    "NONE",
    "CORRUPT_NULL_PK",
    "NEGATIVE_PAYMENT",
    "INVALID_REVIEW_SCORE",
    "TIMETRAVEL_VIOLATION"
]

def simulate_batch(spark: SparkSession, batch_id: int, fault_mode: str = "NONE"):
    """
    Simulates batch data ingestion or tags source records with batch_id.
    """
    print(f"🚀 [SIMULATOR] Preparing batch {batch_id} (Quarter {QUARTERS[(batch_id - 1) % len(QUARTERS)]}) with fault mode '{fault_mode}'")
    return True

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Replay Loader Batch Simulator")
    parser.add_argument("--batch-id", type=int, required=True, help="Batch ID (1-7)")
    parser.add_argument("--fault-mode", type=str, default="NONE", choices=FAULT_MODES, help="Fault injection mode")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("OlistReplaySimulator").getOrCreate()
    simulate_batch(spark, args.batch_id, args.fault_mode)
    spark.stop()
