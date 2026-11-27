请根据以下任务列表，开发代码：用 Flink + Java 开发一套基于物品的流式协同过滤（ItemCF）推荐系统，只需写好代码，不要提交到集群。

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
- type=orde
验收标准：1. 代码可编译，包含 JSON 反序列化 ToKafkaDataList/CommodityRankData、行为评分、Hive 分区写入、ItemCF 相似度、实时推荐、冷启动兜底、Kafka 输出；2. 评分权重 id0.2/search0.1/cart0.3/order0.4，取消订单或放弃支付-0.5、支付成功+0.5、1小时未支付视为放弃支付；3. 窗口7天滚动3天，余弦相似度取top10；4. 水位线容忍30秒乱序，事件时间取 time 字段(上海时间)转时间戳；5. 输出 RecommendedResults{userId, recommendedGoodsIds, startTime(最近行为时间), endTime(当前处理时间)} 到 clarifyUserRecommendData；6. 不提交到集群。

【修复任务】
项目已存在：itemcf_recommendation（workspace 2b75cb8f-4ddf-4f5f-bc73-f27d8a3858a3，日期 2026-11-24）。
不要调用 initialize_project，不要重建目录；先 list_project_files / 读现有代码。

当前 `mvn test` 编译错误：
UserProfile.java:45 找不到方法 trim()（javac: 找不到符号: 方法 trim()）。

请修复这个编译错误，补全/运行现有测试，完成 CVA 验证；不要提交集群。
