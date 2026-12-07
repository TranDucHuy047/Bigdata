package com.huit.clickstream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.base.BaseRichBolt;
import org.apache.storm.tuple.Fields;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

import java.io.File;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * ScoringBolt v3 (Hybrid GBDT/LogReg In-Process + Zero-Downtime Hot-Reload + Thread-Safe Volatility)
 *
 * Cải tiến:
 *   1. Đặt volatile cho `model` và `lastFileModified`; chỉ cập nhật `lastFileModified` SAU KHI parse & kiểm định JSON thành công.
 *   2. Dùng JedisPool tái sử dụng kết nối với JedisPoolConfig chuẩn mực và giải phóng ở `cleanup()`, dùng Pipeline cập nhật counter/latency.
 *   3. Hỗ trợ cắt biên đặc trưng `[featureMins, featureMaxs]` và hiệu chuẩn xác suất Platt Calibration đồng bộ với `ml/train_model.py`.
 *   4. Ghi log cảnh báo/lỗi rõ ràng qua SLF4J Logger thay vì nuốt ngoại lệ.
 */
public class ScoringBolt extends BaseRichBolt {
    private static final Logger LOG = LoggerFactory.getLogger(ScoringBolt.class);

    private OutputCollector collector;
    private transient ObjectMapper mapper;
    private transient volatile LoadedModel model;
    private transient JedisPool jedisPool;
    private String modelPathConfig;
    private volatile long lastFileModified = 0L;
    private volatile long lastReloadCheckMs = 0L;
    private int taskId = 0;

    public static class DecisionTreeNode implements Serializable {
        public int[] feature;
        public double[] threshold;
        public int[] left;
        public int[] right;
        public double[] value;

        public double evaluate(double[] zFeatures) {
            if (feature == null || feature.length == 0 || value == null) return 0.0;
            int node = 0;
            int guard = 0;
            while (node >= 0 && node < feature.length && guard < 64) {
                int fIdx = feature[node];
                if (fIdx < 0) {
                    return value[node];
                }
                double fVal = (fIdx < zFeatures.length) ? zFeatures[fIdx] : 0.0;
                if (fVal <= threshold[node]) {
                    node = left[node];
                } else {
                    node = right[node];
                }
                guard++;
            }
            return (node >= 0 && node < value.length) ? value[node] : 0.0;
        }
    }

    public static class LoadedModel implements Serializable {
        public String version = "unloaded_fallback";
        public String algorithm = "Hybrid-GBDT-LogReg";
        public String[] featureNames;
        public double[] means;
        public double[] stds;
        public double[] featureMins;
        public double[] featureMaxs;
        public double[] coef;
        public double intercept = 0.0;
        public double threshold = 0.65;
        public double marginRate = 0.25;
        public double voucherCostVnd = 50000;
        public double treeBlendWeight = 0.45;
        public double gbdtInitLogOdds = 0.0;
        public double gbdtLearningRate = 0.12;
        public boolean calibrationEnabled = false;
        public double calibrationScale = 1.0;
        public double calibrationShift = 0.0;
        public List<DecisionTreeNode> trees = new ArrayList<>();

        public static double sigmoid(double z) {
            double clippedZ = Math.max(-30.0, Math.min(30.0, z));
            return 1.0 / (1.0 + Math.exp(-clippedZ));
        }

        public static double logit(double p) {
            double clippedP = Math.max(1e-6, Math.min(1.0 - 1e-6, p));
            return Math.log(clippedP / (1.0 - clippedP));
        }

        public double predictProbability(double[] rawFeatures) {
            if (rawFeatures == null || coef == null || rawFeatures.length != coef.length) {
                return 0.5;
            }
            double[] zFeatures = new double[rawFeatures.length];
            double zLinear = intercept;
            for (int i = 0; i < rawFeatures.length; i++) {
                double val = rawFeatures[i];
                if (Double.isNaN(val) || Double.isInfinite(val)) {
                    val = (means != null) ? means[i] : 0.0;
                }
                // Cắt biên đặc trưng về [min, max] tập train để chống bùng nổ điểm số ngoại lai
                if (featureMins != null && i < featureMins.length && !Double.isNaN(featureMins[i])) {
                    val = Math.max(featureMins[i], val);
                }
                if (featureMaxs != null && i < featureMaxs.length && !Double.isNaN(featureMaxs[i])) {
                    val = Math.min(featureMaxs[i], val);
                }

                double std = (stds != null && stds[i] > 1e-6) ? stds[i] : 1.0;
                double mean = (means != null) ? means[i] : 0.0;
                double zVal = (val - mean) / std;
                zFeatures[i] = zVal;
                zLinear += coef[i] * zVal;
            }
            double pLinear = sigmoid(zLinear);

            double pRaw = pLinear;
            if (trees != null && !trees.isEmpty()) {
                double treeSum = gbdtInitLogOdds;
                for (DecisionTreeNode t : trees) {
                    treeSum += gbdtLearningRate * t.evaluate(zFeatures);
                }
                double pTree = sigmoid(treeSum);
                pRaw = (1.0 - treeBlendWeight) * pLinear + treeBlendWeight * pTree;
            }

            if (calibrationEnabled) {
                return sigmoid(calibrationScale * logit(pRaw) + calibrationShift);
            }
            return pRaw;
        }
    }

    static JedisPool createConfiguredJedisPool(Map<String, Object> topoConf) {
        String redisHost = String.valueOf(topoConf.getOrDefault("redis.host", "localhost"));
        int redisPort = 6379;
        if (topoConf.containsKey("redis.port")) {
            redisPort = ((Number) topoConf.get("redis.port")).intValue();
        }
        String redisPassword = String.valueOf(topoConf.getOrDefault("redis.password", ""));

        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(16);
        poolConfig.setMaxIdle(8);
        poolConfig.setMinIdle(2);
        poolConfig.setTestOnBorrow(false);

        if (redisPassword != null && !redisPassword.trim().isEmpty()) {
            return new JedisPool(poolConfig, redisHost, redisPort, 2000, redisPassword.trim());
        }
        return new JedisPool(poolConfig, redisHost, redisPort, 2000);
    }

    void setTestDependencies(JedisPool pool, ObjectMapper objectMapper, String modelPath) {
        this.jedisPool = pool;
        this.mapper = (objectMapper != null) ? objectMapper : new ObjectMapper();
        this.modelPathConfig = modelPath;
    }

    long getLastFileModified() {
        return lastFileModified;
    }

    LoadedModel getCurrentModel() {
        return model;
    }

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        this.mapper = new ObjectMapper();
        this.taskId = (context != null) ? context.getThisTaskId() : 0;
        if (this.jedisPool == null) {
            this.jedisPool = createConfiguredJedisPool(topoConf);
        }
        this.modelPathConfig = String.valueOf(topoConf.getOrDefault("model.path", "models/scoring_model.json"));
        LoadedModel initial = loadModel(modelPathConfig);
        this.model = (initial != null) ? initial : new LoadedModel();
        LOG.info("[SCORING READY] Task {} loaded model: {} [{} trees={}, threshold={}, calibrated={}]",
                taskId, model.version, model.algorithm, model.trees.size(), model.threshold, model.calibrationEnabled);
    }

    /**
     * Nạp và kiểm định JSON model từ đĩa. Trả về null nếu file lỗi/không tồn tại.
     * QUAN TRỌNG: Chỉ cập nhật `lastFileModified` SAU KHI toàn bộ JSON được parse và validate thành công.
     */
    LoadedModel loadModel(String path) {
        if (path == null || path.trim().isEmpty()) {
            return null;
        }
        File f = new File(path);
        if (!f.exists() || !f.isFile() || f.length() == 0L) {
            LOG.warn("[SCORING WARN] File mô hình không tồn tại hoặc rỗng: {}", path);
            return null;
        }

        long candidateModified = f.lastModified();
        try {
            if (this.mapper == null) {
                this.mapper = new ObjectMapper();
            }
            JsonNode root = mapper.readTree(f);
            if (root == null || !root.isObject()) {
                LOG.error("[SCORING ERROR] JSON gốc của model không hợp lệ tại {}", path);
                return null;
            }

            JsonNode names = root.path("feature_names");
            JsonNode means = root.path("means");
            JsonNode stds = root.path("stds");
            JsonNode coef = root.path("coef");
            int n = names.size();
            if (n <= 0 || means.size() != n || stds.size() != n || coef.size() != n) {
                LOG.error("[SCORING ERROR] Sai kích thước vector đặc trưng trong model {}: names={}, means={}, stds={}, coef={}",
                        path, n, means.size(), stds.size(), coef.size());
                return null;
            }

            LoadedModel m = new LoadedModel();
            m.version = root.path("version").asText("logreg-v2");
            m.algorithm = root.path("algorithm").asText("Hybrid-GBDT-LogReg");
            m.threshold = root.path("threshold").asDouble(0.65);
            m.marginRate = root.path("margin_rate").asDouble(0.25);
            m.voucherCostVnd = root.path("voucher_cost_vnd").asDouble(50000);
            m.intercept = root.path("intercept").asDouble(0.0);
            m.treeBlendWeight = root.path("tree_blend_weight").asDouble(0.45);
            m.gbdtInitLogOdds = root.path("gbdt_init_log_odds").asDouble(0.0);
            m.gbdtLearningRate = root.path("gbdt_learning_rate").asDouble(0.12);

            JsonNode calNode = root.path("calibration");
            if (calNode.isObject()) {
                m.calibrationEnabled = calNode.path("enabled").asBoolean(false);
                m.calibrationScale = calNode.path("scale").asDouble(1.0);
                m.calibrationShift = calNode.path("shift").asDouble(0.0);
            }

            m.featureNames = new String[n];
            m.means = new double[n];
            m.stds = new double[n];
            m.coef = new double[n];
            for (int i = 0; i < n; i++) {
                m.featureNames[i] = names.get(i).asText();
                m.means[i] = means.get(i).asDouble();
                m.stds[i] = stds.get(i).asDouble();
                m.coef[i] = coef.get(i).asDouble();
            }

            JsonNode minsNode = root.path("feature_mins");
            JsonNode maxsNode = root.path("feature_maxs");
            if (minsNode.isArray() && minsNode.size() == n && maxsNode.isArray() && maxsNode.size() == n) {
                m.featureMins = new double[n];
                m.featureMaxs = new double[n];
                for (int i = 0; i < n; i++) {
                    m.featureMins[i] = minsNode.get(i).asDouble();
                    m.featureMaxs[i] = maxsNode.get(i).asDouble();
                }
            }

            JsonNode treesNode = root.path("trees");
            if (treesNode != null && treesNode.isArray()) {
                for (JsonNode tNode : treesNode) {
                    JsonNode fArr = tNode.path("feature");
                    JsonNode thArr = tNode.path("threshold");
                    JsonNode lArr = tNode.path("left");
                    JsonNode rArr = tNode.path("right");
                    JsonNode vArr = tNode.path("value");
                    int len = fArr.size();
                    if (len <= 0 || thArr.size() != len || lArr.size() != len || rArr.size() != len || vArr.size() != len) {
                        LOG.error("[SCORING ERROR] Cấu trúc cây GBDT không đồng nhất trong model {}", path);
                        return null;
                    }
                    DecisionTreeNode dt = new DecisionTreeNode();
                    dt.feature = new int[len];
                    dt.threshold = new double[len];
                    dt.left = new int[len];
                    dt.right = new int[len];
                    dt.value = new double[len];
                    for (int k = 0; k < len; k++) {
                        dt.feature[k] = fArr.get(k).asInt();
                        dt.threshold[k] = thArr.get(k).asDouble();
                        dt.left[k] = lArr.get(k).asInt();
                        dt.right[k] = rArr.get(k).asInt();
                        dt.value[k] = vArr.get(k).asDouble();
                    }
                    m.trees.add(dt);
                }
            }

            // Chỉ đánh dấu timestamp file sau khi toàn bộ parse & validate thành công
            this.lastFileModified = candidateModified;
            return m;
        } catch (Exception e) {
            LOG.error("[SCORING ERROR] Nạp model {} thất bại (giữ nguyên model cũ): {}", path, e.getMessage());
            return null;
        }
    }

    /**
     * Kiểm tra tín hiệu Hot-Reload định kỳ mỗi 2.5 giây (Zero-Downtime Model Reload khi PSI Drift > 0.10).
     */
    synchronized boolean checkHotReloadIfNeeded(boolean forceCheck) {
        long now = System.currentTimeMillis();
        if (!forceCheck && (now - lastReloadCheckMs < 2500L)) {
            return false;
        }
        lastReloadCheckMs = now;

        if (modelPathConfig == null || modelPathConfig.trim().isEmpty()) {
            return false;
        }
        File f = new File(modelPathConfig);
        if (!f.exists() || f.lastModified() <= lastFileModified) {
            return false;
        }

        String oldVer = (this.model != null) ? this.model.version : "none";
        LoadedModel newModel = loadModel(modelPathConfig);
        if (newModel == null || newModel.coef == null || newModel.coef.length == 0) {
            LOG.warn("[HOT-RELOAD SKIPPED] File model {} mới thay đổi nhưng parse thất bại, tiếp tục giữ {}", modelPathConfig, oldVer);
            return false;
        }

        this.model = newModel;
        LOG.info("🔥 [HOT-RELOAD SUCCESS] Task {} nâng cấp model RAM: {} -> {} (Trees={})",
                taskId, oldVer, newModel.version, newModel.trees.size());

        if (jedisPool != null) {
            try (Jedis jedis = jedisPool.getResource()) {
                Map<String, Object> reloadEvt = new HashMap<>();
                reloadEvt.put("task_id", taskId);
                reloadEvt.put("old_version", oldVer);
                reloadEvt.put("new_version", newModel.version);
                reloadEvt.put("algorithm", newModel.algorithm);
                reloadEvt.put("trees_count", newModel.trees.size());
                reloadEvt.put("reloaded_at", System.currentTimeMillis() / 1000);
                String json = mapper.writeValueAsString(reloadEvt);
                Pipeline pipe = jedis.pipelined();
                pipe.set("active_model_version", newModel.version);
                pipe.lpush("model_reload_history", json);
                pipe.ltrim("model_reload_history", 0, 29);
                pipe.publish("model_reload_stream", json);
                pipe.sync();
            } catch (Exception e) {
                LOG.warn("[HOT-RELOAD REDIS WARN] Không thể ghi lịch sử hot-reload lên Redis: {}", e.getMessage());
            }
        }
        return true;
    }

    @Override
    public void execute(Tuple input) {
        checkHotReloadIfNeeded(false);

        long tStartNs = System.nanoTime();
        String userId = input.getStringByField("user_id");
        String sessionId = input.getStringByField("session_id");
        int cartValue = input.getIntegerByField("cart_value");
        int itemCount = input.getIntegerByField("item_count");
        double idleS = input.getDoubleByField("idle_s");
        String lastProductId = input.getStringByField("last_product_id");
        int lastPriceVnd = input.getIntegerByField("last_price_vnd");
        String trigger = input.getStringByField("trigger");
        String vecJson = input.getStringByField("feature_vector_json");

        LoadedModel currentModel = this.model;
        boolean modelLoaded = (currentModel != null && currentModel.coef != null && currentModel.coef.length > 0);
        double p = 0.0;

        if (cartValue > 0) {
            if (modelLoaded) {
                try {
                    double[] features = mapper.readValue(vecJson, double[].class);
                    p = currentModel.predictProbability(features);
                } catch (Exception e) {
                    LOG.warn("[SCORING PARSE WARN] user={} session={} lỗi đọc feature_vector_json, dùng fallback idle: {}",
                            userId, sessionId, e.getMessage());
                    p = Math.min(1.0, idleS / 120.0);
                }
            } else {
                p = Math.min(1.0, idleS / 120.0);
            }
        }

        long inferUs = Math.max(1L, (System.nanoTime() - tStartNs) / 1000L);
        if (jedisPool != null) {
            try (Jedis jedis = jedisPool.getResource()) {
                Pipeline pipe = jedis.pipelined();
                pipe.hincrBy("pipeline_stage_counters", "scored_events", 1);
                pipe.set("scoring_latency_last_us", String.valueOf(inferUs));
                pipe.sync();
            } catch (Exception e) {
                LOG.warn("[SCORING REDIS WARN] Không thể cập nhật metrics Redis cho user={}: {}", userId, e.getMessage());
            }
        }

        collector.emit(input, new Values(
                userId, sessionId, cartValue, itemCount, idleS,
                lastProductId, lastPriceVnd, p,
                modelLoaded ? currentModel.version : "fallback_rule",
                modelLoaded ? currentModel.threshold : 0.65,
                modelLoaded ? currentModel.marginRate : 0.25,
                modelLoaded ? currentModel.voucherCostVnd : 50000.0,
                trigger
        ));

        collector.ack(input);
    }

    @Override
    public void cleanup() {
        if (jedisPool != null && !jedisPool.isClosed()) {
            jedisPool.close();
        }
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields(
                "user_id", "session_id", "cart_value", "item_count", "idle_s",
                "last_product_id", "last_price_vnd", "p_abandon", "model_id",
                "threshold", "margin_rate", "voucher_cost_vnd", "trigger"
        ));
    }
}
