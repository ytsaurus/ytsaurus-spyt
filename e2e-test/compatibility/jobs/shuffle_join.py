import sys

import spyt  # noqa: F401
from pyspark.sql import SparkSession


def main(first_path, second_path, output_path):
    spark = SparkSession.builder.getOrCreate()
    try:
        spark_env = spark.sparkContext._jvm.org.apache.spark.SparkEnv.get()
        shuffle_manager = spark_env.shuffleManager().getClass().getName()
        assert shuffle_manager == "org.apache.spark.shuffle.ytsaurus.YTsaurusShuffleManager"

        first = spark.read.yt(first_path).repartition(24)
        second = spark.read.yt(second_path).repartition(24)
        result = second.join(first, second.id == first.id * 2, "left").select(
            second.id, second.value, first.id.alias("joined_id"), first.value.alias("joined_value")
        )
        result.write.yt(output_path)
    finally:
        spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:])
