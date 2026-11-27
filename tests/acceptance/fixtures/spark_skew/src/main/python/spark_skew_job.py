"""验收用 Spark 作业：读固定 CSV，按 key 汇总 value。

热点 key 在输入数据里，不在作业里生成；输出每行 key,total。
作业跑完后保持 RUNNING，给 check_spark_data_skew 留出采样窗口。
"""
import argparse
import time

from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="HDFS CSV，列：key,value")
    parser.add_argument("--output", required=True, help="HDFS 输出目录")
    parser.add_argument("--hold-seconds", type=int, default=300)
    parser.add_argument("--partitions", type=int, default=8,
                        help="reduce 分区数；热点 key 会落到其中一个分区")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("spark-skew-acceptance").getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # 覆盖已有输出，方便同一路径重跑
    jvm = sc._jvm
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(sc._jsc.hadoopConfiguration())
    out_path = jvm.org.apache.hadoop.fs.Path(args.output)
    if fs.exists(out_path):
        fs.delete(out_path, True)

    lines = sc.textFile(args.input)
    header = lines.first()
    body = lines.filter(lambda line: line != header)
    pairs = body.map(lambda line: (line.split(",")[0], int(line.split(",")[1])))

    # 热点 key 落 0 号分区，冷 key 均摊到其余分区；保证每个分区都有记录，
    # 否则 median=0 时 check_spark_data_skew 会直接跳过。
    def skew_partitioner(key):
        if key == "hot":
            return 0
        return 1 + (int(key[1:]) % max(1, args.partitions - 1))

    # 直接按分区函数 shuffle 原始 (key, value)，绕开 PySpark groupByKey 的 map 端合并。
    shuffled = pairs.partitionBy(args.partitions, skew_partitioner)

    def aggregate_partition(iterator):
        counts = {}
        for key, value in iterator:
            counts[key] = counts.get(key, 0) + value
        for key, value in counts.items():
            yield key, value

    totals = shuffled.mapPartitions(aggregate_partition)

    out_header = sc.parallelize(["key,total"], 1)
    out_body = totals.map(lambda kv: "%s,%d" % (kv[0], kv[1]))
    out_header.union(out_body).saveAsTextFile(args.output)

    print("[spark_skew_job] write done: %s" % args.output, flush=True)
    print("[spark_skew_job] hold %ss for checker" % args.hold_seconds, flush=True)
    time.sleep(args.hold_seconds)
    spark.stop()


if __name__ == "__main__":
    main()
