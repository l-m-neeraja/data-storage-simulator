"""Analytical query definitions for benchmarking."""

from pathlib import Path

NYC_TAXI_QUERIES = [
    {
        "id": "q1_full_scan",
        "name": "Full table scan - COUNT(*)",
        "sql": "SELECT COUNT(*) as cnt FROM data",
        "access_pattern": "full_scan",
    },
    {
        "id": "q2_filter_non_partitioned",
        "name": "Selective filter on non-partitioned column (PULocationID)",
        "sql": "SELECT COUNT(*) FROM data WHERE PULocationID = 42",
        "access_pattern": "filter_non_partitioned",
    },
    {
        "id": "q3_filter_partitioned",
        "name": "Selective filter on partitioned column (year/month)",
        "sql": """
        SELECT COUNT(*) FROM data
        WHERE year = 2022 AND month = 6
        """,
        "access_pattern": "filter_partitioned",
    },
    {
        "id": "q4_groupby_high_cardinality",
        "name": "GROUP BY high cardinality (PULocationID)",
        "sql": """
        SELECT PULocationID, COUNT(*) as trips, SUM(total_amount) as revenue
        FROM data GROUP BY PULocationID ORDER BY trips DESC LIMIT 10
        """,
        "access_pattern": "groupby_high_card",
    },
    {
        "id": "q5_groupby_low_cardinality",
        "name": "GROUP BY low cardinality (RatecodeID)",
        "sql": """
        SELECT RatecodeID, COUNT(*) as trips, AVG(total_amount) as avg_fare
        FROM data GROUP BY RatecodeID ORDER BY trips DESC
        """,
        "access_pattern": "groupby_low_card",
    },
]


def get_queries_for_partition_strategy(partition_strategy: str) -> list[dict]:
    """Return queries, adjusted for partition strategy."""
    queries = []
    for q in NYC_TAXI_QUERIES:
        if q["id"] == "q3_filter_partitioned":
            if partition_strategy == "ratecode_id":
                queries.append({
                    "id": "q3_filter_partitioned",
                    "name": "Selective filter on partitioned column (RatecodeID)",
                    "sql": "SELECT COUNT(*) FROM data WHERE RatecodeID = 1",
                    "access_pattern": "filter_partitioned",
                })
            elif partition_strategy == "year_month":
                queries.append({
                    "id": "q3_filter_partitioned",
                    "name": "Selective filter on partitioned column (year/month)",
                    "sql": "SELECT COUNT(*) FROM data WHERE year = 2022 AND month = 6",
                    "access_pattern": "filter_partitioned",
                })
            else:
                # unpartitioned: extract from datetime
                queries.append({
                    "id": "q3_filter_partitioned",
                    "name": "Selective filter on date (equivalent to partition)",
                    "sql": """SELECT COUNT(*) FROM data
                        WHERE EXTRACT(YEAR FROM tpep_pickup_datetime) = 2022
                        AND EXTRACT(MONTH FROM tpep_pickup_datetime) = 6""",
                    "access_pattern": "filter_partitioned",
                })
        else:
            queries.append(q)
    return queries
