package com.huit.clickstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.task.TopologyContext;
import org.apache.storm.topology.OutputFieldsDeclarer;
import org.apache.storm.topology.base.BaseRichBolt;
import org.apache.storm.tuple.Tuple;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.util.HashMap;
import java.util.Map;

/**
 * NotificationBolt v3 — Phát cảnh báo Voucher 3D Golden Ticket + Lưu vết đối soát.
 */
public class NotificationBolt extends BaseRichBolt {
    private OutputCollector collector;
    private transient JedisPool jedisPool;
    private transient ObjectMapper mapper;

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        String redisHost = (String) topoConf.getOrDefault("redis.host", "localhost");
        this.jedisPool = new JedisPool(redisHost, 6379);
        this.mapper = new ObjectMapper();
    }

    @Override
    public void execute(Tuple input) {
        String userId = input.getStringByField("user_id");
        String sessionId = input.getStringByField("session_id");
        String productId = input.getStringByField("product_id");
        int priceVnd = input.getIntegerByField("price_vnd");
        int cartValue = input.getIntegerByField("cart_value");
        String voucherCode = input.getStringByField("voucher_code");
        double p = input.getDoubleByField("p_abandon");
        String modelId = input.getStringByField("model_id");
        double ev = input.getDoubleByField("ev_vnd");
        String reason = input.getStringByField("reason");

        try (Jedis jedis = jedisPool.getResource()) {
            double roundedP = Math.round(p * 10000.0) / 10000.0;
            long roundedEv = Math.round(ev);

            Map<String, Object> payload = new HashMap<>();
            payload.put("user_id", userId);
            payload.put("session_id", sessionId);
            payload.put("product_id", productId);
            payload.put("price_vnd", priceVnd);
            payload.put("cart_value", cartValue);
            payload.put("voucher_code", voucherCode);
            payload.put("p_abandon", roundedP);
            payload.put("prob_abandon", roundedP);
            payload.put("ev_vnd", roundedEv);
            payload.put("expected_value", roundedEv);
            payload.put("model_id", modelId);
            payload.put("reason", reason);
            payload.put("ab_group", "Treatment (Contextual Bandit)");
            payload.put("triggered_at", System.currentTimeMillis() / 1000);

            String json = mapper.writeValueAsString(payload);

            jedis.hset("realtime_abandoned_carts", userId, json);
            jedis.hincrBy("voucher_counter", voucherCode, 1);
            jedis.hincrBy("pipeline_stage_counters", "vouchers_issued", 1);
            if (productId != null && !productId.isEmpty()) {
                jedis.hincrBy("realtime_product_abandon_count", productId, 1);
            }

            jedis.lpush("voucher_audit", json);
            jedis.ltrim("voucher_audit", 0, 1999);

            jedis.publish("voucher_alerts", json);
            jedis.publish("voucher_channel", json);
        } catch (Exception e) {
            e.printStackTrace();
        }

        collector.ack(input);
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
    }
}
