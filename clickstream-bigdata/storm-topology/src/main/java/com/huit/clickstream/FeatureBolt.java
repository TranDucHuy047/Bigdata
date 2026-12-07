package com.huit.clickstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.storm.Config;
import org.apache.storm.Constants;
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

import java.io.Serializable;
import java.util.*;

/**
 * FeatureBolt v4 (Lambda Architecture + Spatial 3D + Contextual Bandit Weighted Reward)
 *
 * Nhiệm vụ:
 *   1. Quản lý trạng thái phiên giỏ hàng (CartState) có khả năng chịu lỗi qua Redis checkpoint.
 *   2. Kết hợp Batch View (hist_orders, hist_sessions từ Data Lakehouse) với Realtime View (20 đặc trưng streaming)
 *      và đồng bộ ngữ cảnh phiên (`bandit_session_ctx:<userId>|<sessionId>`) sang `DecisionBolt`.
 *   3. Cơ chế kích hoạt kép: Event-driven + Tick-driven (3s).
 *   4. Khử Uplift Bias khi cập nhật phần thưởng Checkout (`processCheckoutBanditReward`):
 *      - Đọc `ActiveArmRecord` (`arm_code`, `context_bucket`, `p_abandon`) từ `bandit_active_arm:<userId>|<sessionId>`.
 *      - Tính phần thưởng có trọng số dựa trên xác suất rời bỏ `p_abandon` tại thời điểm can thiệp:
 *          * Nếu `p_abandon <= 0.20` (khách vốn có xu hướng tự mua rất cao >= 80%): chỉ thưởng tối thiểu `0.05`
 *            để tránh thổi phồng công trạng cho các đơn mua tự nhiên (Organic Buyers).
 *          * Nếu `0.20 < p_abandon < 0.80`: thưởng tăng tuyến tính theo độ khó cứu đơn:
 *            `reward = 0.05 + 0.95 * ((p_abandon - 0.20) / (0.80 - 0.20))`
 *          * Nếu `p_abandon >= 0.80` (ca bỏ giỏ rất cao): tính trọn vẹn `1.00`.
 *      - Cập nhật đồng thời cả `bandit_ctx_alpha` (theo cặp `armCode::contextBucket`) lẫn các Redis Hash tổng hợp
 *        (`bandit_arms_alpha`, `bandit_arms_conversions`, `bandit_arms_revenue_vnd`) cho Dashboard.
 */
public class FeatureBolt extends BaseRichBolt {
    private static final Logger LOG = LoggerFactory.getLogger(FeatureBolt.class);

    private OutputCollector collector;
    private Map<String, CartState> carts;
    private transient JedisPool jedisPool;
    private transient ObjectMapper mapper;
    private String checkpointKey;

    private static final long TICK_INTERVAL_SEC = 3;
    private static final long MIN_IDLE_TO_SCORE_SEC = 3;
    private static final long CART_TTL_SEC = 1800;

    public static final double REWARD_MIN_P = 0.20;
    public static final double REWARD_FULL_P = 0.80;
    public static final double REWARD_FLOOR = 0.05;

    public static class CartState implements Serializable {
        public String userId;
        public String sessionId;
        public LinkedHashMap<String, Integer> items = new LinkedHashMap<>();
        public int nView = 0;
        public int nSearch = 0;
        public int nAdd = 0;
        public int nRemove = 0;
        public int nViewAfterAdd = 0;
        public int nSpatial3D = 0;
        public long firstEventTs = 0;
        public long lastEventTs = 0;
        public long lastActivityWallMs = 0;
        public long dwellSumMs = 0;
        public int dwellCount = 0;
        public String device = "desktop";
        public String referrer = "direct";
        public int isReturning = 0;
        public int histOrders = 0;
        public int histSessions = 0;
        public String lastProductId = "";
        public int lastPriceVnd = 0;
        public boolean checkedOut = false;

        public int cartValue() {
            int s = 0;
            for (Integer p : items.values()) s += p;
            return s;
        }
    }

    /**
     * Tính phần thưởng Bandit có trọng số dựa trên xác suất rời bỏ `p_abandon` tại thời điểm phát voucher:
     *   - p <= 0.20 -> 0.05 (giảm thổi phồng công trạng ở khách hàng tự mua)
     *   - 0.20 < p < 0.80 -> 0.05 + 0.95 * (p - 0.20) / 0.60
     *   - p >= 0.80 -> 1.00 (cứu được ca có nguy cơ bỏ giỏ rất cao)
     */
    public static double computeWeightedBanditReward(double pAbandonAtIntervention) {
        if (Double.isNaN(pAbandonAtIntervention) || Double.isInfinite(pAbandonAtIntervention)) {
            return 0.50;
        }
        double p = Math.min(1.0, Math.max(0.0, pAbandonAtIntervention));
        double reward;
        if (p <= REWARD_MIN_P) {
            reward = REWARD_FLOOR;
        } else if (p >= REWARD_FULL_P) {
            reward = 1.0;
        } else {
            reward = REWARD_FLOOR + (1.0 - REWARD_FLOOR) * ((p - REWARD_MIN_P) / (REWARD_FULL_P - REWARD_MIN_P));
        }
        return Math.round(reward * 10000.0) / 10000.0;
    }

    void setTestDependencies(JedisPool pool, ObjectMapper objectMapper) {
        this.jedisPool = pool;
        this.mapper = (objectMapper != null) ? objectMapper : new ObjectMapper();
    }

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        this.carts = new HashMap<>();
        this.mapper = new ObjectMapper();
        if (this.jedisPool == null) {
            this.jedisPool = ScoringBolt.createConfiguredJedisPool(topoConf != null ? topoConf : Collections.emptyMap());
        }
        int tid = (context != null) ? context.getThisTaskId() : 0;
        this.checkpointKey = "storm_feature_checkpoint_task_" + tid;

        try (Jedis jedis = jedisPool.getResource()) {
            Map<String, String> saved = jedis.hgetAll(checkpointKey);
            for (Map.Entry<String, String> e : saved.entrySet()) {
                try {
                    CartState s = mapper.readValue(e.getValue(), CartState.class);
                    carts.put(e.getKey(), s);
                } catch (Exception ignore) {
                }
            }
            if (!saved.isEmpty()) {
                LOG.info("[RECOVERY] FeatureBolt task {} đã khôi phục {} giỏ từ Redis.", tid, saved.size());
            }
        } catch (Exception e) {
            LOG.warn("[RECOVERY WARN] FeatureBolt: {}", e.getMessage());
        }
    }

    @Override
    public Map<String, Object> getComponentConfiguration() {
        Config conf = new Config();
        conf.put(Config.TOPOLOGY_TICK_TUPLE_FREQ_SECS, TICK_INTERVAL_SEC);
        return conf;
    }

    private boolean isTick(Tuple t) {
        return Constants.SYSTEM_COMPONENT_ID.equals(t.getSourceComponent())
                && Constants.SYSTEM_TICK_STREAM_ID.equals(t.getSourceStreamId());
    }

    private void saveCheckpoint(String key, CartState s) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hset(checkpointKey, key, mapper.writeValueAsString(s));
            jedis.expire(checkpointKey, CART_TTL_SEC);
        } catch (Exception e) {
            LOG.warn("[CHECKPOINT WARN] Lỗi lưu checkpoint key={}: {}", key, e.getMessage());
        }
    }

    private void removeCheckpoint(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hdel(checkpointKey, key);
        } catch (Exception e) {
            LOG.warn("[CHECKPOINT WARN] Lỗi xóa checkpoint key={}: {}", key, e.getMessage());
        }
    }

    private void loadUserHistory(String userId, CartState s) {
        try (Jedis jedis = jedisPool.getResource()) {
            String profileKey = "user_profile:" + userId;
            Map<String, String> prof = jedis.hgetAll(profileKey);
            if (prof != null && !prof.isEmpty()) {
                if (prof.containsKey("hist_orders")) s.histOrders = Integer.parseInt(prof.get("hist_orders"));
                if (prof.containsKey("hist_sessions")) s.histSessions = Integer.parseInt(prof.get("hist_sessions"));
            }
        } catch (Exception e) {
            LOG.warn("[HISTORY WARN] Không đọc được lịch sử user={}: {}", userId, e.getMessage());
        }
    }

    private void syncSessionContextToRedis(Jedis jedis, CartState s, int cartVal, double idleS) {
        double histConvRate = ((double) s.histOrders + 1.0) / ((double) s.histSessions + 3.0);
        boolean isMobile = "mobile".equalsIgnoreCase(s.device);
        DecisionBolt.SessionContext ctx = new DecisionBolt.SessionContext(
                cartVal, histConvRate, s.isReturning, isMobile, idleS
        );
        jedis.setex("bandit_session_ctx:" + s.userId + "|" + s.sessionId, CART_TTL_SEC, ctx.encode());
    }

    /**
     * Đọc `bandit_active_arm:<cartKey>`, tính phần thưởng trọng số theo `p_abandon`
     * và cập nhật cả `bandit_ctx_alpha` lẫn các bộ đếm tổng trên Redis.
     */
    double processCheckoutBanditReward(Jedis jedis, String userId, String cartKey, int orderRevenueVnd) {
        String activeArmKey = "bandit_active_arm:" + cartKey;
        String activeVal = jedis.get(activeArmKey);
        if (activeVal == null || activeVal.trim().isEmpty()) {
            return 0.0;
        }

        DecisionBolt.ActiveArmRecord rec = parseActiveArmRecord(activeVal);
        if (rec == null || rec.arm_code == null || rec.arm_code.trim().isEmpty()) {
            return 0.0;
        }

        double weightedReward = computeWeightedBanditReward(rec.p_abandon);

        if (rec.context_bucket != null && !rec.context_bucket.trim().isEmpty()) {
            String armCtxKey = DecisionBolt.buildArmContextKey(rec.arm_code, rec.context_bucket);
            jedis.hincrByFloat(DecisionBolt.REDIS_CTX_ALPHA_KEY, armCtxKey, weightedReward);
        }

        // Vẫn duy trì đồng bộ các Hash tổng hợp cho Dashboard benchmark_charts.html
        jedis.hincrByFloat(DecisionBolt.REDIS_GLOBAL_ALPHA_KEY, rec.arm_code, weightedReward);
        jedis.hincrBy("bandit_arms_conversions", rec.arm_code, 1L);
        jedis.hincrBy("bandit_arms_revenue_vnd", rec.arm_code, Math.max(0L, orderRevenueVnd));
        jedis.del(activeArmKey);

        LOG.info("[BANDIT REWARD] user={} arm={} ctx={} p_abandon={} -> weighted_reward={}",
                userId, rec.arm_code, rec.context_bucket, rec.p_abandon, weightedReward);
        return weightedReward;
    }

    private DecisionBolt.ActiveArmRecord parseActiveArmRecord(String raw) {
        String trimmed = raw.trim();
        if (trimmed.startsWith("{")) {
            try {
                if (this.mapper == null) {
                    this.mapper = new ObjectMapper();
                }
                return mapper.readValue(trimmed, DecisionBolt.ActiveArmRecord.class);
            } catch (Exception e) {
                LOG.warn("[BANDIT ACTIVE ARM PARSE WARN] Không đọc được JSON ActiveArmRecord ({}): {}", trimmed, e.getMessage());
            }
        }
        // Tương thích ngược nếu Redis còn lưu mã arm thuần (ví dụ "GIAM50K")
        return new DecisionBolt.ActiveArmRecord(trimmed, "", 0.50, 0L);
    }

    private void emitFeatures(CartState s, String trigger) {
        int cartVal = s.cartValue();
        long nowWall = System.currentTimeMillis();
        double idleS = Math.max(0.0, (s.lastActivityWallMs > 0) ? (nowWall - s.lastActivityWallMs) / 1000.0 : 0.0);
        double sessionAgeS = Math.max(0.0, (s.firstEventTs > 0) ? (nowWall / 1000.0 - s.firstEventTs) : 0.0);
        double dwellAvgS = s.dwellCount > 0 ? (s.dwellSumMs / 1000.0) / s.dwellCount : 0.0;

        Calendar cal = Calendar.getInstance(TimeZone.getTimeZone("Asia/Ho_Chi_Minh"));
        double localHour = cal.get(Calendar.HOUR_OF_DAY) + cal.get(Calendar.MINUTE) / 60.0;

        double[] featureVec = FeatureSpec.extractFeatures(
                cartVal, s.items.size(), s.nAdd, s.nRemove, s.nView, s.nSearch,
                s.nViewAfterAdd, idleS, sessionAgeS, dwellAvgS, localHour,
                s.device, s.isReturning, s.referrer, s.histOrders, s.histSessions
        );

        String vecJson = "[]";
        try {
            vecJson = mapper.writeValueAsString(featureVec);
        } catch (Exception e) {
            LOG.warn("[FEATURE SERIALIZE WARN] {}", e.getMessage());
        }

        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hincrBy("pipeline_stage_counters", "feature_vectors_emitted", 1);
            syncSessionContextToRedis(jedis, s, cartVal, idleS);
        } catch (Exception e) {
            LOG.warn("[FEATURE REDIS WARN] Không thể đồng bộ context/counter cho user={}: {}", s.userId, e.getMessage());
        }

        collector.emit(new Values(
                s.userId, s.sessionId, cartVal, s.items.size(),
                idleS, s.lastProductId, s.lastPriceVnd, trigger,
                vecJson, nowWall
        ));
    }

    @Override
    public void execute(Tuple input) {
        if (isTick(input)) {
            long nowWall = System.currentTimeMillis();
            Iterator<Map.Entry<String, CartState>> it = carts.entrySet().iterator();
            while (it.hasNext()) {
                Map.Entry<String, CartState> entry = it.next();
                CartState s = entry.getValue();

                if (s.checkedOut || (nowWall - s.lastActivityWallMs > CART_TTL_SEC * 1000L)) {
                    it.remove();
                    removeCheckpoint(entry.getKey());
                    continue;
                }

                double idleS = (nowWall - s.lastActivityWallMs) / 1000.0;
                if (!s.items.isEmpty() && idleS >= MIN_IDLE_TO_SCORE_SEC) {
                    emitFeatures(s, "tick_idle");
                }
            }
            collector.ack(input);
            return;
        }

        String userId = input.getStringByField("user_id");
        String sessionId = input.getStringByField("session_id");
        String action = input.getStringByField("action");
        String productId = input.getStringByField("product_id");
        int priceVnd = input.getIntegerByField("price_vnd");
        long timestamp = input.getLongByField("timestamp");
        String device = input.getStringByField("device");
        String referrer = input.getStringByField("referrer");
        long dwellMs = input.getLongByField("dwell_ms");
        int isReturning = input.getIntegerByField("is_returning");

        String cartKey = userId + "|" + sessionId;
        CartState s = carts.get(cartKey);
        if (s == null) {
            s = new CartState();
            s.userId = userId;
            s.sessionId = sessionId;
            s.firstEventTs = timestamp;
            loadUserHistory(userId, s);
            carts.put(cartKey, s);
        }

        s.lastEventTs = Math.max(s.lastEventTs, timestamp);
        s.lastActivityWallMs = System.currentTimeMillis();
        s.device = device;
        s.referrer = referrer;
        s.isReturning = isReturning;
        if (dwellMs > 0) {
            s.dwellSumMs += dwellMs;
            s.dwellCount++;
        }

        switch (action) {
            case "view":
                s.nView++;
                if (s.nAdd > 0) s.nViewAfterAdd++;
                break;
            case "3d_rotate":
            case "3d_zoom_in":
            case "3d_hotspot_click":
            case "rgb_customizer_toggle":
            case "switch_sound_test":
            case "keycap_color_change":
                s.nSpatial3D++;
                s.nView++;
                if (s.nAdd > 0) {
                    s.nViewAfterAdd += 2;
                }
                break;
            case "search":
                s.nSearch++;
                break;
            case "add_to_cart":
                s.items.put(productId, priceVnd);
                s.nAdd++;
                s.nViewAfterAdd = 0;
                s.lastProductId = productId;
                s.lastPriceVnd = priceVnd;
                break;
            case "remove_cart":
                s.items.remove(productId);
                s.nRemove++;
                break;
            case "checkout":
                int finalCartVal = s.cartValue();
                s.checkedOut = true;
                try (Jedis jedis = jedisPool.getResource()) {
                    jedis.hincrBy("user_profile:" + userId, "hist_orders", 1);
                    jedis.hincrBy("user_profile:" + userId, "hist_sessions", 1);
                    processCheckoutBanditReward(jedis, userId, cartKey, Math.max(priceVnd, finalCartVal));
                } catch (Exception e) {
                    LOG.warn("[CHECKOUT REWARD WARN] Không thể cập nhật Redis checkout cho user={}: {}", userId, e.getMessage());
                }
                break;
            default:
                break;
        }

        if (s.checkedOut) {
            carts.remove(cartKey);
            removeCheckpoint(cartKey);
            collector.emit(new Values(userId, sessionId, 0, 0, 0.0, productId, priceVnd, "checkout", "[]", System.currentTimeMillis()));
        } else if (!s.items.isEmpty()) {
            saveCheckpoint(cartKey, s);
            emitFeatures(s, "event_" + action);
        } else {
            saveCheckpoint(cartKey, s);
        }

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
                "user_id", "session_id", "cart_value", "item_count",
                "idle_s", "last_product_id", "last_price_vnd", "trigger",
                "feature_vector_json", "feature_ts_ms"
        ));
    }
}
