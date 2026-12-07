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
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.io.Serializable;
import java.util.*;

/**
 * FeatureBolt v3 (Lambda Architecture + Spatial 3D Telemetry) — Trạm trích xuất & làm mới vector đặc trưng.
 *
 * Nhiệm vụ:
 *   1. Quản lý trạng thái phiên giỏ hàng (CartState) có khả năng chịu lỗi qua Redis checkpoint.
 *   2. Kết hợp Batch View (hist_orders, hist_sessions từ Data Lakehouse đồng bộ lên Redis)
 *      với Realtime View (20 đặc trưng streaming + tương tác không gian 3D).
 *   3. Cơ chế kích hoạt kép (Dual Trigger):
 *      - Event-driven: Ngay khi phát sinh sự kiện mua sắm hoặc tương tác 3D.
 *      - Tick-driven: Mỗi 3 giây kiểm tra các giỏ hàng đang im lặng (idle >= 3s) để chấm điểm liên tục.
 *   4. Khi khách hàng Checkout thành công sau khi nhận Voucher, tự động cập nhật phần thưởng (Reward)
 *      cho cánh tay Contextual Bandit tương ứng trong Redis.
 */
public class FeatureBolt extends BaseRichBolt {
    private OutputCollector collector;
    private Map<String, CartState> carts;
    private transient JedisPool jedisPool;
    private transient ObjectMapper mapper;
    private String checkpointKey;

    private static final long TICK_INTERVAL_SEC = 3;
    private static final long MIN_IDLE_TO_SCORE_SEC = 3;
    private static final long CART_TTL_SEC = 1800;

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

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        this.carts = new HashMap<>();
        this.mapper = new ObjectMapper();
        String redisHost = (String) topoConf.getOrDefault("redis.host", "localhost");
        this.jedisPool = new JedisPool(redisHost, 6379);
        this.checkpointKey = "storm_feature_checkpoint_task_" + context.getThisTaskId();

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
                System.out.println("[RECOVERY] FeatureBolt task " + context.getThisTaskId() + " đã khôi phục " + saved.size() + " giỏ từ Redis.");
            }
        } catch (Exception e) {
            System.err.println("[RECOVERY WARN] FeatureBolt: " + e.getMessage());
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
        } catch (Exception ignored) {
        }
    }

    private void removeCheckpoint(String key) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hdel(checkpointKey, key);
        } catch (Exception ignored) {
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
        } catch (Exception ignored) {
        }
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
        } catch (Exception ignored) {
        }

        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hincrBy("pipeline_stage_counters", "feature_vectors_emitted", 1);
        } catch (Exception ignored) {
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
                // Tương tác không gian 3D phản ánh mức độ quan tâm sâu (High Intent)
                // Nếu khách đã có giỏ hàng mà vẫn xoay ngắm / thử switch 3D -> đang phân vân quyết định!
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
                    // Cập nhật phần thưởng (Reward) cho Contextual Bandit nếu phiên này có nhận voucher
                    String activeArmKey = "bandit_active_arm:" + cartKey;
                    String armCode = jedis.get(activeArmKey);
                    if (armCode != null && !armCode.isEmpty()) {
                        jedis.hincrBy("bandit_arms_alpha", armCode, 1);
                        jedis.hincrBy("bandit_arms_conversions", armCode, 1);
                        jedis.hincrBy("bandit_arms_revenue_vnd", armCode, Math.max(priceVnd, finalCartVal));
                        jedis.del(activeArmKey);
                    }
                } catch (Exception ignored) {}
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
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields(
                "user_id", "session_id", "cart_value", "item_count",
                "idle_s", "last_product_id", "last_price_vnd", "trigger",
                "feature_vector_json", "feature_ts_ms"
        ));
    }
}
