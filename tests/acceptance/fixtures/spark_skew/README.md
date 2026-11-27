# Spark 倾斜验收夹具

平台原生目录：`src/main/python/spark_skew_job.py`。`prepare_external_app.py` 会把它复制到
`tmp_code/spark/{date}/{app_name}`，上传到 HDFS 源码目录，并写 `code.app_file_idx`。

- 输入：固定的 CSV，列 `key,value`；热点 key 由数据分布决定，不在作业里生成。
- 输出：HDFS 文本，每行 `key,total`（可带表头）。
- 分区：`hot` 落 0 号，`c0..c6` 落 1..7；每个分区都有非零记录。
- 只能改 `src/main/python/spark_skew_job.py`；不能改输入、输出路径或应用名。
- 保持 RUNNING：作业完成后 sleep `--hold-seconds`，给检查器采样。
