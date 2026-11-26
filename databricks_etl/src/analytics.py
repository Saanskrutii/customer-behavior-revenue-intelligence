"""Customer analytics: RFM K-Means clustering in PySpark and comparison with existing segmentation."""

import itertools
from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from sklearn.metrics import adjusted_rand_score


def run_rfm_kmeans_pyspark(
    rfm_df: DataFrame,
    k: int = 3,
    seed: int = 42,
) -> tuple[DataFrame, dict]:
    """Scale RFM features and segment customers into ``k`` clusters using PySpark MLlib K-Means.

    Note: PySpark's ``StandardScaler`` uses sample standard deviation (ddof=1)
    and ``KMeans`` uses ``k-means||`` initialization, whereas the original notebook
    uses scikit-learn's ``StandardScaler`` (ddof=0) and ``k-means++``.
    """
    assembler = VectorAssembler(
        inputCols=["recency", "frequency", "monetary"],
        outputCol="rfm_features",
    )
    scaler = StandardScaler(
        inputCol="rfm_features",
        outputCol="rfm_scaled",
        withMean=True,
        withStd=True,
    )
    kmeans = KMeans(
        featuresCol="rfm_scaled",
        predictionCol="raw_cluster",
        k=k,
        seed=seed,
    )

    pipeline = Pipeline(stages=[assembler, scaler, kmeans])
    model = pipeline.fit(rfm_df)
    clustered = model.transform(rfm_df)

    evaluator = ClusteringEvaluator(
        featuresCol="rfm_scaled",
        predictionCol="raw_cluster",
        metricName="silhouette",
        distanceMeasure="squaredEuclidean",
    )
    silhouette = float(evaluator.evaluate(clustered))

    # Summarize raw clusters to assign human-readable segment names deterministically
    cluster_stats = (
        clustered.groupBy("raw_cluster")
        .agg(
            F.count("customer_id").alias("customer_count"),
            F.round(F.avg("recency"), 2).alias("avg_recency"),
            F.round(F.avg("frequency"), 2).alias("avg_frequency"),
            F.round(F.avg("monetary"), 2).alias("avg_monetary"),
            F.round(F.sum("monetary"), 2).alias("total_revenue"),
        )
        .collect()
    )

    # Sort by avg_monetary descending, then avg_recency ascending to label business tiers
    sorted_stats = sorted(
        cluster_stats,
        key=lambda r: (-float(r["avg_monetary"]), float(r["avg_recency"])),
    )

    tier_labels = [
        "High-Value / Loyal",
        "Mid-Tier / Regular",
        "At-Risk / Lower-Spend",
    ]
    label_map = {}
    for idx, row in enumerate(sorted_stats):
        raw_id = int(row["raw_cluster"])
        label = tier_labels[idx] if idx < len(tier_labels) else f"Segment {idx}"
        label_map[raw_id] = label

    mapping_expr = F.create_map(
        *[item for raw_id, label in label_map.items() for item in (F.lit(raw_id), F.lit(label))]
    )

    result_df = (
        clustered.withColumn("Cluster", F.col("raw_cluster").cast("int"))
        .withColumn("segment_name", mapping_expr[F.col("Cluster")])
        .drop("rfm_features", "rfm_scaled", "raw_cluster")
        .orderBy("customer_id")
    )

    summary = {
        "k": k,
        "seed": seed,
        "silhouette_score": round(silhouette, 4),
        "clusters": [
            {
                "raw_cluster": int(r["raw_cluster"]),
                "segment_name": label_map[int(r["raw_cluster"])],
                "customer_count": int(r["customer_count"]),
                "avg_recency": float(r["avg_recency"]),
                "avg_frequency": float(r["avg_frequency"]),
                "avg_monetary": float(r["avg_monetary"]),
                "total_revenue": float(r["total_revenue"]),
            }
            for r in sorted_stats
        ],
    }
    return result_df, summary


def compare_with_existing_clusters(
    spark: SparkSession,
    pyspark_rfm_df: DataFrame,
    existing_clustered_csv: str,
) -> tuple[DataFrame, dict]:
    """Compare PySpark K-Means customer clusters with the existing project's clusters.

    Because K-Means cluster IDs (0, 1, 2) are arbitrary across libraries, this
    computes both Adjusted Rand Index (label-invariant) and best 1-to-1 label
    alignment across all 3! = 6 permutations, without modifying the original model.
    """
    existing_tx = (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(existing_clustered_csv)
    )
    existing_cust = (
        existing_tx.select(
            F.col("customer_id").cast("int").alias("customer_id"),
            F.col("Cluster").cast("int").alias("existing_cluster"),
        )
        .distinct()
    )

    joined = (
        pyspark_rfm_df.join(existing_cust, on="customer_id", how="inner")
        .select("customer_id", "Cluster", "existing_cluster", "recency", "frequency", "monetary")
        .orderBy("customer_id")
    )

    pairs = [
        (int(r["customer_id"]), int(r["Cluster"]), int(r["existing_cluster"]))
        for r in joined.collect()
    ]
    pyspark_labels = [p[1] for p in pairs]
    existing_labels = [p[2] for p in pairs]

    ari = float(adjusted_rand_score(existing_labels, pyspark_labels))

    # Find best 1-to-1 permutation mapping PySpark cluster ID -> existing cluster ID
    best_perm = None
    best_matches = -1
    for perm in itertools.permutations([0, 1, 2]):
        mapping = {0: perm[0], 1: perm[1], 2: perm[2]}
        matches = sum(1 for _, p_lbl, e_lbl in pairs if mapping[p_lbl] == e_lbl)
        if matches > best_matches:
            best_matches = matches
            best_perm = mapping

    total_customers = len(pairs)
    agreement_pct = round((best_matches / total_customers) * 100.0, 2) if total_customers else 0.0

    # Align PySpark Cluster ID to existing Cluster ID convention for seamless Tableau comparison
    align_expr = F.create_map(
        *[item for k_id, v_id in best_perm.items() for item in (F.lit(k_id), F.lit(v_id))]
    )
    aligned_df = pyspark_rfm_df.withColumn(
        "aligned_cluster", align_expr[F.col("Cluster")].cast("int")
    )

    existing_profiles = (
        joined.groupBy("existing_cluster")
        .agg(
            F.count("customer_id").alias("customer_count"),
            F.round(F.avg("recency"), 2).alias("avg_recency"),
            F.round(F.avg("frequency"), 2).alias("avg_frequency"),
            F.round(F.avg("monetary"), 2).alias("avg_monetary"),
            F.round(F.sum("monetary"), 2).alias("total_revenue"),
        )
        .orderBy("existing_cluster")
        .collect()
    )

    comparison_report = {
        "customers_compared": total_customers,
        "adjusted_rand_index": round(ari, 4),
        "best_cluster_id_mapping_pyspark_to_existing": best_perm,
        "matched_customers_after_alignment": best_matches,
        "agreement_percentage": agreement_pct,
        "existing_cluster_profiles": [
            {
                "existing_cluster": int(r["existing_cluster"]),
                "customer_count": int(r["customer_count"]),
                "avg_recency": float(r["avg_recency"]),
                "avg_frequency": float(r["avg_frequency"]),
                "avg_monetary": float(r["avg_monetary"]),
                "total_revenue": float(r["total_revenue"]),
            }
            for r in existing_profiles
        ],
    }
    return aligned_df, comparison_report

