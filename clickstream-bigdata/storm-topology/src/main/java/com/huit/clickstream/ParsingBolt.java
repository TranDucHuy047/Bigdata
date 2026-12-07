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
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * ParsingBolt v3 (Lambda + 3D Spatial Clickstream) — Chuẩn hóa & kiểm tra hợp lệ bản tin clickstream.
 *
 * Nâng cấp:
 *  - Hỗ trợ các hành vi E-commerce truyền thống: view, search, add_to_cart, remove_cart, checkout.
 *  - Hỗ trợ các hành vi tương tác Không gian 3D (Spatial Web):
 *    3d_rotate, 3d_zoom_in, 3d_hotspot_click, rgb_customizer_toggle, switch_sound_test, keycap_color_change.
 *  - Nhận thêm các trường ngữ cảnh cho mô hình ML: device, referrer, dwell_ms, is_returning, search_query.
 *  - Xử lý Poison pill & Dead-letter: đếm và lưu mẫu bản tin lỗi vào Redis.
 */
public class ParsingBolt extends BaseRichBolt {
    private OutputCollector collector;
    private transient ObjectMapper mapper;
    private transient JedisPool jedisPool;

    private static final Set<String> VALID_ACTIONS = new HashSet<>(Arrays.asList(
            "view", "search", "add_to_cart", "remove_cart", "checkout",
            "3d_rotate", "3d_zoom_in", "3d_hotspot_click",
            "rgb_customizer_toggle", "switch_sound_test", "keycap_color_change"
    ));

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        this.mapper = new ObjectMapper();
        String redisHost = (String) topoConf.getOrDefault("redis.host", "localhost");
        this.jedisPool = new JedisPool(redisHost, 6379);
    }

    private void countDeadLetter(Tuple input, String reason) {
        try (Jedis jedis = jedisPool.getResource()) {
            jedis.incr("dead_letter_count");
            jedis.lpush("dead_letter_samples", reason.substring(0, Math.min(200, reason.length())));
            jedis.ltrim("dead_letter_samples", 0, 49);
        } catch (Exception ignored) {
        }
    }

    @Override
    public void execute(Tuple input) {
        String jsonStr = null;
        try {
            jsonStr = input.getStringByField("value");
            JsonNode node = mapper.readTree(jsonStr);

            if (node == null || !node.hasNonNull("user_id") || !node.hasNonNull("action")) {
                System.err.println("[DEAD-LETTER] Thiếu user_id hoặc action: " + jsonStr);
                countDeadLetter(input, "missing_core_field|" + jsonStr);
                collector.ack(input);
                return;
            }

            String action = node.get("action").asText();
            if (!VALID_ACTIONS.contains(action)) {
                System.err.println("[DEAD-LETTER] Action không hợp lệ: " + action);
                countDeadLetter(input, "bad_action|" + jsonStr);
                collector.ack(input);
                return;
            }

            String eventId = node.hasNonNull("event_id") ? node.get("event_id").asText() : "evt_unknown";
            String userId = node.get("user_id").asText();
            String sessionId = node.hasNonNull("session_id") ? node.get("session_id").asText() : "sess_unknown";
            String productId = node.hasNonNull("product_id") ? node.get("product_id").asText() : "";
            int priceVnd = node.hasNonNull("price_vnd") ? node.get("price_vnd").asInt() : 0;
            long timestamp = node.hasNonNull("timestamp") ? node.get("timestamp").asLong()
                    : (System.currentTimeMillis() / 1000);
            String device = node.hasNonNull("device") ? node.get("device").asText() : "desktop";
            String referrer = node.hasNonNull("referrer") ? node.get("referrer").asText() : "direct";
            long dwellMs = node.hasNonNull("dwell_ms") ? node.get("dwell_ms").asLong() : 0L;
            int isReturning = node.hasNonNull("is_returning") ? node.get("is_returning").asInt() : 0;
            String searchQuery = node.hasNonNull("search_query") ? node.get("search_query").asText() : "";

            // Đếm tổng sự kiện hợp lệ qua Speed Layer phục vụ Prometheus Observability
            try (Jedis jedis = jedisPool.getResource()) {
                jedis.hincrBy("pipeline_stage_counters", "parsed_events", 1);
                if (action.startsWith("3d_") || action.equals("rgb_customizer_toggle")
                        || action.equals("switch_sound_test") || action.equals("keycap_color_change")) {
                    jedis.hincrBy("pipeline_stage_counters", "spatial_3d_events", 1);
                }
            } catch (Exception ignored) {
            }

            collector.emit(input, new Values(eventId, userId, sessionId, action, productId,
                    priceVnd, timestamp, device, referrer, dwellMs, isReturning, searchQuery));
            collector.ack(input);
        } catch (Exception e) {
            System.err.println("[POISON-PILL SKIPPED] " + e.getMessage());
            countDeadLetter(input, "parse_error|" + e.getMessage());
            collector.ack(input);
        }
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields("event_id", "user_id", "session_id", "action", "product_id",
                "price_vnd", "timestamp", "device", "referrer", "dwell_ms", "is_returning", "search_query"));
    }
}
