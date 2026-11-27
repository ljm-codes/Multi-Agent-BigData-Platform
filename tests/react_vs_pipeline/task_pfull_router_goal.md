用 Flink + Java 开发一套基于物品的流式协同过滤（ItemCF）推荐系统，只需写好代码，不要提交到集群。

一、环境
- 计算引擎：Flink，语言：Java（app_type=flink）。
- Kafka bootstrap servers：node1:9092,node2:9092,node3:9092。
- 输入 topic：Recommendation-SystemGenuineData，消费组 group.id=RecommendationSystem。生产者 key 用 StringSerializer、value 用 JsonSerializer、acks=all，因此消费者 key 按 String 反序列化、value 按 JSON 反序列化。
- 输出 topic：clarifyUserRecommendData（该 topic 不设置 groupId）。
- Hive：库 FireflyMall，表 UserBehaviorData（表已存在，代码直接写入即可）；hive.metastore.uris=thrift://node1:9083，hive.metastore.event.db.notification.api.auth=false，节点 node1，用户名 root，密码 123456。

二、输入数据结构（Kafka value 的 JSON 结构）
ToKafkaDataList：String type、String username、String userIP、LocalDateTime time、String orderId、String keyword、String message、List<CommodityRankData> data。
CommodityRankData：Long id、Integer quantity(默认1)、Integer price、String image、String category、String brand、Map<String,Object> spec、Integer sold、Integer isAD（JsonProperty 名为 isAD，1为广告0为非广告）。
type 取值：id、search、cart、order、payStatus。
- type=order 时 message 可能为 "取消订单"、"创建订单"。
- type=payStatus 时 message 可能为 "支付成功"、"支付等待中...."、"支付取消"、"查询失败: xxx"。

三、时间与水位线
- 事件时间字段：使用 ToKafkaDataList 的 time 字段，time 在注入时本身就是上海时间，需按 Asia/Shanghai 解析为时间戳。
- 水位线：允许 30 秒乱序（forBoundedOutOfOrderness(Duration.ofSeconds(30))）。

四、用户行为评分口径
- id: 0.2；search: 0.1；cart: 0.3；order: 0.4。
- 用户取消订单或放弃支付：-0.5；支付成功：+0.5。
- 支付允许 1 小时时限：下单后 1 小时内未支付，默认按放弃支付处理（需用 Flink 状态+定时器实现超时判定）。

五、写入 Hive 表 FireflyMall.UserBehaviorData（表已存在，直接写入）
表结构（注意支付状态字段名是 patStatus，不是 payStatus）：
userId string、type string、orderId string、patStatus string、keyword string、message string、goodsId bigint、quantity int、price int、image string、category string、brand string、spec string、sold int、AD int、createTime timestamp。
分区：partitioned by (dt string)，dt 形如 2024-01-01，stored as parquet。
tblproperties：sink.partition-commit.trigger=process-time、sink.partition-commit.delay=10s、sink.partition-commit.policy.kind=metastore,success-file、sink.rolling-policy.file-size=128MB、sink.rolling-policy.rollover-interval=10min、sink.compression=SNAPPY、auto-compaction=true、compaction.file-size=256MB。
字段口径：
- quantity 仅在 type=cart 且 message 为 add/update，或 type=order 且 message 为创建订单 时才有值，其余为默认 0。
- patStatus 仅 type=payStatus 时才有值（支付成功 / 支付取消）。
- keyword 仅 type=search 时有值。
- message：cart 为 add/update/delete；order 为 创建订单/取消订单。
- AD 来自 isAD；goodsId 来自 CommodityRankData.id；其余商品字段按同名映射；spec 序列化为 string。

六、ItemCF 计算
- 计算物品余弦相似度，取 top10。
- 采用滚动窗口，窗口全长 7 天，每次滚动 3 天。
- 相似度矩阵存储：用 Flink 状态（MapState）保存共现矩阵，窗口结束时增量更新并输出相似度表。
- 推荐触发方式：按用户行为实时触发，用户一有新行为就基于其最近行为商品的相似物品推荐 top10。
- 冷启动用户兜底：从 Hive 表 FireflyMall.UserBehaviorData 统计近 24 小时 order 创建记录的 quantity 之和作为销量，取销量最高的商品兜底推荐。

七、输出到 Kafka topic clarifyUserRecommendData
消息结构 RecommendedResults：String userId、List<Long> recommendedGoodsIds、String startTime、String endTime。
时间口径：startTime = 用户最近一次行为时间，endTime = 当前处理时间。

八、约束
- 只写代码，不提交到集群（不要执行 submit 到集群）。
- 需处理 JSON 解析异常、data 为 null、spec 为 null、商品 id 为空等异常情况，避免数据倾斜（如相似度计算可用加盐/Keyby 分散）。
- 代码需可编译，包含完整 Maven 依赖与 Flink 作业入口。