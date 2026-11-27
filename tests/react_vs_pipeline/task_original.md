请你听好我的要求，现在请你用一个flink+java写一个基于物品的流式协同过滤，数据从kafka传入，对应的端口为“ node1:9092,node2:9092,node3:9092”我们这边的生产者那边对于key采用的是StringSerializer，对于值采用的是JsonSerializer，并且设置了acks=all级别。kafka那边传入的数据为：
public class ToKafkaDataList {
    private String type = "";
    private String username = "";
    private String userIP = "";
    private LocalDateTime time = LocalDateTime.now();
    private String orderId = "";
    private String keyword = "";
    private String message = "";
    private List<CommodityRankData> data = null;
}
public class CommodityRankData {
    private Long id;
    private Integer quantity = 1;
    private Integer price;
    private String image;
    private String category;
    private String brand;
    private Map<String, Object> spec;
    private Integer sold;
    @JsonProperty("isAD")
    private Integer isAD; // 是否为广告商品，1为是，0为否
}
其中type为order时，message可能为 "取消订单" "创建订单"；type为 payStatus时，message可能为 “支付成功” “支付等待中....” “支付取消” “查询失败: xxx”
最后将结果输出到kafka中，kafka对应的结构为：
public class RecommendedResults {
    private String userId;
    private List<Long> recommendedGoodsIds;
    private String startTime;
    private String endTime;
}
同时将传入的kafka信息进行处理，放入hive中
create table if not exists UserBehaviorData
(
    userId     string    default '' comment '用户ID',
    `type`     string    default '' comment '用户行为类型', 		——> id、search、cart、order、payStatus
    orderId    string    default '' comment '订单ID',			——> 出现order 与  payStatus才会有
    patStatus  string    default '' comment '支付状态',		——> (payStatus -> 支付成功 v 支付取消)
    keyword    string    default '' comment '搜索关键词',		——> search才有
    message    string    default '' comment '消息',			——> (cart -> add v update v delete) (order -> 创建订单 v 取消订单)
    goodsId    bigint    default 0L comment '商品ID',	
    quantity   int       default 0 comment '商品数量',			——> type为cart且message为add、update；或者type为order且message为创建订单 时才会有
    price      int       default 0 comment '商品价格(分)',
    image      string    default '' comment '商品图片URL',
    category   string    default '' comment '商品分类',
    brand      string    default '' comment '商品品牌',
    spec       string    default '' comment '商品规格',
    sold       int       default 0 comment '商品销售量',
    AD         int       default 0 comment '是否为广告商品，1为是，0为否',
    createTime timestamp default current_timestamp comment '创建时间'
) comment '用户行为数据'
    partitioned by (dt string comment '日期,如 dt= 2024-01-01 ')
    stored as parquet
    tblproperties (
        -- 开启动态分区(基于处理时间提交分区)
        "sink.partition-commit.trigger" = "process-time",
        -- 提交分区延迟10秒
        "sink.partition-commit.delay" = "10s",
        -- 提交分区时, 同时更新 Hive 元数据并生成 _SUCCESS 文件
        "sink.partition-commit.policy.kind" = "metastore,success-file",
        -- 文件滚动策略：基于文件大小和时间
        "sink.rolling-policy.file-size" = "128MB",
        "sink.rolling-policy.rollover-interval" = "10min",
        -- 压缩方式：Parquet 常用 Snappy 压缩
        "sink.compression" = "SNAPPY",
        --  开启文件合并
        "auto-compaction" = 'true',
        'compaction.file-size' = '256MB'
        );
你只需写好那个flink+java的基于物品的协同过滤系统即可，我们这边已经写好对于的生产者并且建好了hive表了。如果你了解的话，那么可以执行该任务了。（各自的评分为：id: 0.2; search: 0.1; cart: 0.3; order: 0.4，若用户取消了订单或者放弃支付，那么-0.5，支付成功+0.5）（与此同时支付允许1个小时的时限，即如果1个小时后没有进行支付，那么默认为放弃支付处理）
kafka的 输出 topic为clarifyUserRecommendData（这个不设置组ID） 输入的主题为Recommendation-SystemGenuineData组ID为RecommendationSystem；
计算对应的余弦相似度，取top10，采用滚动窗口，全长7天，每次滚动3天；
对于冷启动用户就按你所说的取24h销量的进行兜底；
hive就是在FireflyMall库中，对于节点为node1，用户名为root，密码为123456，对应的hive.metastore.uris为thrift://node1:9083，hive.metastore.event.db.notification.api.auth为false。
最后不要提交到集群。

---

我忘了，但是我放了对应的配置应该上面有，与此同时对于水位线，请用 30 秒的容忍时间，用 time 转为时间戳，注意time本身就是上海时间段的