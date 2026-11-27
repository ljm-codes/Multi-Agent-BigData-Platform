开发一个 Flink（Java）流式基于物品的协同过滤推荐系统，只做开发与本地验证，不提交到集群。

【技术栈与约束】
- 仅使用 Flink + Java，不使用 Spark/Python。
- 不提交集群，只做本地可编译、拓扑构建、关键逻辑验证。

【Kafka 输入】
- bootstrap: node1:9092,node2:9092,node3:9092
- topic: Recommendation-SystemGenuineData
- group.id: RecommendationSystem
- 反序列化：key 为 String（StringSerializer 语义），value 为 JSON（对应 ToKafkaDataList 结构）
- ToKafkaDataList 字段：type(String)、username(String)、userIP(String)、time(LocalDateTime)、orderId(String)、keyword(String)、message(String)、data(List<CommodityRankData>)
- CommodityRankData 字段：id(Long)、quantity(Integer,默认1)、price(Integer)、image(String)、category(String)、brand(String)、spec(Map<String,Object>)、sold(Integer)、isAD(Integer，1=广告,0=非广告)
- type 取值五类：id、search、cart、order、payStatus，五类行为都在同一 topic、同一 JSON 结构
- message 语义：order -> "创建订单"/"取消订单"；payStatus -> "支付成功"/"支付等待中...."/"支付取消"/"查询失败: xxx"；cart -> add/update/delete

【事件时间与水位线】
- time 字段本身是上海时间（UTC+8），必须按 Asia/Shanghai 时区解析 LocalDateTime 为毫秒时间戳作为事件时间（不能按 UTC 解析）
- Watermark 使用 forBoundedOutOfOrderness，乱序容忍 30 秒

【userId 归置】
- username 非空且非 null 时 userId=username；否则 userId=userIP

【行为评分规则】
- id=0.2，search=0.1，cart=0.3，order=0.4
- 支付成功 +0.5；取消订单或放弃支付 -0.5
- 支付时限 1 小时：对 order 事件按 orderId 使用 KeyedProcessFunction 注册 1 小时定时器；若超时仍未收到对应 orderId 的 payStatus=支付成功，则视为放弃支付，补发一条 -0.5 的负反馈（仅用于更新相似度权重，不写入 Hive）

【Hive 落库】
- 库：FireflyMall，表：UserBehaviorData（已建好，不要重建）
- Hive metastore: thrift://node1:9083；hive.metastore.event.db.notification.api.auth=false；用户名 root；密码 123456；HDFS 默认路径 hdfs://node1:8020
- 通过 Flink HiveCatalog + Filesystem/Hive 分区提交方式写入
- 表字段映射：userId(string)、type(string)、orderId(string)、patStatus(string，来自 payStatus 的支付状态)、keyword(string，仅 search)、message(string)、goodsId(bigint)、quantity(int，仅 cart 的 add/update 或 order 的创建订单时才有)、price(int)、image(string)、category(string)、brand(string)、spec(string，Map 序列化为字符串)、sold(int)、AD(int，来自 isAD)、createTime(timestamp)
- 分区：dt 动态分区（如 dt=2024-01-01），sink.partition-commit.trigger=process-time，delay=10s，policy.kind=metastore,success-file，滚动 128MB/10min，SNAPPY 压缩，开启 auto-compaction（compaction.file-size=256MB）
- 支付超时/取消产生的 -0.5 负反馈不额外写 Hive

【ItemCF 计算】
- 基于用户-物品评分矩阵计算物品共现，余弦相似度 = co-occur / sqrt(count_i * count_j)
- 使用滑动窗口（滚动窗口）：窗口全长 7 天，每 3 天滑动一次
- 对每个物品取 top10 相似物品

【推荐输出】
- 对每个用户，根据其历史已交互物品的相似度加权聚合候选物品，取 top10 商品 id
- 冷启动用户（无行为数据）兜底：直接用消息中商品自带的 sold 字段排序取 top10
- 输出结构 RecommendedResults{userId(String), recommendedGoodsIds(List<Long>), startTime(String), endTime(String)}
- 写入 Kafka topic: clarifyUserRecommendData（不设置 groupId，只作为 producer 输出），value 为 JSON

【验证要求】
- 编译通过、Flink 拓扑可构建、关键算子逻辑（时间解析、评分、1小时定时器、余弦相似度、top10、冷启动兜底）有可验证的本地测试或模拟数据跑通
- 不提交到集群