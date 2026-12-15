package com.huit.clickstream;

import org.apache.storm.Config;
import org.apache.storm.LocalCluster;
import org.apache.storm.StormSubmitter;
import org.apache.storm.kafka.spout.FirstPollOffsetStrategy;
import org.apache.storm.kafka.spout.KafkaSpout;
import org.apache.storm.kafka.spout.KafkaSpoutConfig;
import org.apache.storm.topology.TopologyBuilder;
import org.apache.storm.tuple.Fields;

/**
 * ClickstreamTopology v2 (Phương án 1 — Streaming ML Scoring).
 *
 * Kiến trúc:
 *
 *   KafkaSpout (clickstream_events, 3 partitions)
 *        │ shuffleGrouping
 *        ▼
 *   ParsingBolt ×4           — chuẩn hóa, lọc poison pill, đếm dead-letter
 *        │ fieldsGrouping(user_id)   ← đảm bảo trạng thái theo user nằm 1 task
 *        ▼
 *   FeatureBolt ×4           — dựng vector đặc trưng giỏ hàng (stateful, checkpoint Redis)
 *        │ fieldsGrouping(user_id)
 *        ▼
 *   ScoringBolt ×4           — suy luận LogReg p(abandon) từ artifact JSON (micro-giây)
 *        │ fieldsGrouping(user_id)
 *        ▼
 *   DecisionBolt ×4          — EV = p×cart_value×margin − cost; shadow/active; A/B holdout; dedup
 *        │ shuffleGrouping (chỉ tuple đã quyết định can thiệp)
 *        ▼
 *   NotificationBolt ×2      — publish voucher_alerts (Redis) + ghi audit
 *
 * Chế độ chạy:
 *   - Không tham số  : LocalCluster (máy dev — demo).
 *   - Có tham số tên : submit lên cụm thật (Docker Nimbus).
 *
 * Cấu hình quan trọng đặt trong topology conf (đổi không cần build lại):
 *   decision.mode               shadow | active
 *   decision.holdout_ratio      0.10 (10% khách làm nhóm đối chứng A/B)
 *   decision.require_above_threshold  true
 *   model.path                  đường dẫn artifact scoring_model.json
 */
public class ClickstreamTopology {
    public static void main(String[] args) throws Exception {
        boolean isClusterMode = (args != null && args.length > 0);
        String kafkaBootstrap = envOr("KAFKA_BROKERS", isClusterMode ? "kafka:29092" : "localhost:9092");
        String kafkaTopic = envOr("KAFKA_TOPIC", "clickstream_events");
        String redisHost = envOr("REDIS_HOST", isClusterMode ? "redis" : "localhost");
        int redisPort = Integer.parseInt(envOr("REDIS_PORT", "6379"));
        String redisPassword = envOr("REDIS_PASSWORD", "");

        // Chế độ quyết định & ngưỡng cấu hình (không hardcode)
        String decisionMode = envOr("DECISION_MODE", "active");
        String holdout = envOr("DECISION_HOLDOUT", "0.20");
        String maxEffectiveThreshold = envOr("DECISION_MAX_EFFECTIVE_THRESHOLD", "0.40");
        String cooldownSec = envOr("DECISION_COOLDOWN_SEC", "600");
        String minIdleSec = envOr("DECISION_MIN_IDLE_SEC", "15.0");
        String modelPath = envOr("MODEL_PATH", isClusterMode ? "/models/scoring_model.json" : "models/scoring_model.json");

        KafkaSpoutConfig<String, String> spoutConfig = KafkaSpoutConfig
                .builder(kafkaBootstrap, kafkaTopic)
                .setProp("group.id", "storm_speed_layer_group_v3")
                .setFirstPollOffsetStrategy(FirstPollOffsetStrategy.LATEST)
                .build();

        TopologyBuilder builder = new TopologyBuilder();

        builder.setSpout("kafka-spout", new KafkaSpout<>(spoutConfig), 2);

        builder.setBolt("parsing-bolt", new ParsingBolt(), 4)
                .shuffleGrouping("kafka-spout");

        builder.setBolt("feature-bolt", new FeatureBolt(), 4)
                .fieldsGrouping("parsing-bolt", new Fields("user_id"));

        builder.setBolt("scoring-bolt", new ScoringBolt(), 4)
                .fieldsGrouping("feature-bolt", new Fields("user_id"));

        builder.setBolt("decision-bolt", new DecisionBolt(), 4)
                .fieldsGrouping("scoring-bolt", new Fields("user_id"));

        builder.setBolt("notification-bolt", new NotificationBolt(), 2)
                .shuffleGrouping("decision-bolt");

        Config config = new Config();
        config.put("redis.host", redisHost);
        config.put("redis.port", redisPort);
        if (!redisPassword.isEmpty()) {
            config.put("redis.password", redisPassword);
        }
        config.put("decision.mode", decisionMode);
        config.put("decision.holdout_ratio", Double.parseDouble(holdout));
        config.put("decision.max_effective_threshold", Double.parseDouble(maxEffectiveThreshold));
        config.put("decision.cooldown_sec", Long.parseLong(cooldownSec));
        config.put("decision.min_idle_sec", Double.parseDouble(minIdleSec));
        config.put("decision.require_above_threshold", "true");
        config.put("model.path", modelPath);
        config.put("storm.metricstore.class", "org.apache.storm.metricstore.NoOpMetricStore");
        config.setNumWorkers(2);

        System.out.println("[TOPOLOGY] mode=" + (isClusterMode ? "Cluster" : "LocalCluster")
                + " kafka=" + kafkaBootstrap + " redis=" + redisHost + ":" + redisPort
                + " decision.mode=" + decisionMode + " holdout=" + holdout
                + " maxThreshold=" + maxEffectiveThreshold + " model.path=" + modelPath);

        if (isClusterMode) {
            StormSubmitter.submitTopology(args[0], config, builder.createTopology());
        } else {
            java.util.Map<String, Object> daemonConf = new java.util.HashMap<>();
            daemonConf.put("storm.metricstore.class", "org.apache.storm.metricstore.NoOpMetricStore");
            LocalCluster cluster = new LocalCluster.Builder().withDaemonConf(daemonConf).build();
            cluster.submitTopology("clickstream-speed-topology-v2", config, builder.createTopology());
            System.out.println("Storm LocalCluster (v2) đang chạy...");
            Thread.sleep(3600000);
            cluster.shutdown();
        }
    }

    private static String envOr(String name, String def) {
        String v = System.getenv(name);
        return (v == null || v.isEmpty()) ? def : v;
    }
}