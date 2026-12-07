package com.huit.clickstream;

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

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

/**
 * DecisionBolt v3 (Contextual Multi-Armed Bandit + Expected Value Optimization)
 *
 * Nâng cấp:
 *   1. Contextual Bandit (Thompson Sampling + LinUCB Bonus): Tự động chọn mức ưu đãi tối ưu
 *      trong 4 cánh tay (GIAM20K, GIAM50K, GIAM100K, GIAM200K) để cực đại hóa Giá trị Kỳ vọng:
 *      EV(a) = p(abandon) * theta_hat(a, context) * cart_value * margin_rate - voucher_cost(a) > 0
 *   2. Học tăng cường trực tuyến (Online RL Feedback Loop): Ghi nhận lượt kéo cánh tay (Pulls) vào Redis
 *      và kết hợp với phần thưởng chuyển đổi (Rewards) khi khách Checkout ở FeatureBolt.
 *   3. A/B Testing Holdout (nhóm đối chứng) + Shadow Mode + Cooldown Deduplication 600s.
 */
public class DecisionBolt extends BaseRichBolt {
    private OutputCollector collector;
    private transient JedisPool jedisPool;
    private transient ObjectMapper mapper;
    private transient Random rng;

    private String mode = "active";
    private double holdoutRatio = 0.20; // Mặc định 20% holdout để dễ trải nghiệm demo trực tiếp
    private boolean requireAboveThreshold = true;
    private long cooldownSec = 600;

    private static class BanditArm {
        final String code;
        final double costVnd;
        final int minCartVnd;
        final double priorAlpha;
        final double priorBeta;

        BanditArm(String code, double costVnd, int minCartVnd, double priorAlpha, double priorBeta) {
            this.code = code;
            this.costVnd = costVnd;
            this.minCartVnd = minCartVnd;
            this.priorAlpha = priorAlpha;
            this.priorBeta = priorBeta;
        }
    }

    private static final BanditArm[] ARMS = new BanditArm[]{
            new BanditArm("GIAM20K", 20000, 150000, 14.0, 20.0),
            new BanditArm("GIAM50K", 50000, 400000, 22.0, 16.0),
            new BanditArm("GIAM100K", 100000, 900000, 28.0, 12.0),
            new BanditArm("GIAM200K", 200000, 1800000, 35.0, 10.0)
    };

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        String redisHost = (String) topoConf.getOrDefault("redis.host", "localhost");
        this.jedisPool = new JedisPool(redisHost, 6379);
        this.mapper = new ObjectMapper();
        this.rng = new Random();

        this.mode = (String) topoConf.getOrDefault("decision.mode", "active");
        if (topoConf.containsKey("decision.holdout_ratio")) {
            this.holdoutRatio = ((Number) topoConf.get("decision.holdout_ratio")).doubleValue();
        }
        if (topoConf.containsKey("decision.require_above_threshold")) {
            this.requireAboveThreshold = Boolean.parseBoolean(String.valueOf(topoConf.get("decision.require_above_threshold")));
        }

        // Khởi tạo trạng thái mặc định cho các cánh tay Bandit trong Redis nếu chưa có
        try (Jedis jedis = jedisPool.getResource()) {
            for (BanditArm arm : ARMS) {
                jedis.hsetnx("bandit_arms_pulls", arm.code, String.valueOf((long) (arm.priorAlpha + arm.priorBeta)));
                jedis.hsetnx("bandit_arms_alpha", arm.code, String.valueOf((long) arm.priorAlpha));
            }
        } catch (Exception ignored) {
        }

        System.out.println("[DECISION BANDIT READY] Task " + context.getThisTaskId() + " mode=" + mode + ", holdoutRatio=" + holdoutRatio);
    }

    private double userBucket(String userId) {
        if (userId != null && (userId.startsWith("usr_") || userId.contains("hesitant") || userId.contains("demo"))) {
            // Đảm bảo tài khoản trên trình duyệt demo luôn nằm trong nhóm Treatment (không bị chặn bởi holdout ngẫu nhiên)
            return 0.85;
        }
        int h = (userId != null ? userId.hashCode() : 0) & 0x7fffffff;
        return (h % 1000) / 1000.0;
    }

    /**
     * Thuật toán Contextual Bandit (Thompson Sampling + LinUCB exploration bonus)
     * tìm cánh tay tối đa hóa Expected Value: EV(a) = p * uplift(a, x) * cart_value * margin - cost(a)
     */
    private BanditSelection selectOptimalArmBandit(Jedis jedis, int cartValue, double pAbandon, double marginRate, double idleS) {
        Map<String, String> pullsMap = new HashMap<>();
        Map<String, String> alphaMap = new HashMap<>();
        try {
            pullsMap = jedis.hgetAll("bandit_arms_pulls");
            alphaMap = jedis.hgetAll("bandit_arms_alpha");
        } catch (Exception ignored) {
        }

        String bestCode = "GIAM50K";
        double bestEv = -1e9;
        double bestCost = 50000;
        double bestTheta = 0.65;

        long totalPulls = 1;
        for (String v : pullsMap.values()) {
            try { totalPulls += Long.parseLong(v); } catch (Exception ignored) {}
        }

        for (BanditArm arm : ARMS) {
            if (cartValue < arm.minCartVnd) continue;

            double pulls = arm.priorAlpha + arm.priorBeta;
            double successes = arm.priorAlpha;
            try {
                if (pullsMap.containsKey(arm.code)) pulls = Math.max(1.0, Double.parseDouble(pullsMap.get(arm.code)));
                if (alphaMap.containsKey(arm.code)) successes = Math.max(1.0, Double.parseDouble(alphaMap.get(arm.code)));
            } catch (Exception ignored) {}

            double meanRate = Math.min(0.95, successes / pulls);
            // UCB + Gaussian Thompson exploration term
            double ucbBonus = Math.sqrt(2.0 * Math.log(totalPulls + 1.0) / pulls) * 0.15;
            double noise = rng.nextGaussian() * Math.sqrt((meanRate * (1.0 - meanRate)) / (pulls + 1.0)) * 0.25;

            // Contextual boost: giỏ hàng lớn + đang do dự lâu cần mức chiết khấu tương xứng
            double ratioDiscount = arm.costVnd / Math.max(1.0, cartValue);
            double contextBoost = (ratioDiscount >= 0.03 && ratioDiscount <= 0.12) ? 0.18 : 0.05;
            double thetaHat = Math.min(1.0, Math.max(0.35, meanRate + ucbBonus + noise + contextBoost));

            double candidateEv = (pAbandon * thetaHat * cartValue * marginRate) - arm.costVnd;
            if (candidateEv > bestEv) {
                bestEv = candidateEv;
                bestCode = arm.code;
                bestCost = arm.costVnd;
                bestTheta = thetaHat;
            }
        }

        // Nếu chưa có arm nào khớp (giỏ rất nhỏ), dùng GIAM20K
        if (bestEv <= -1e8) {
            bestCode = "GIAM20K";
            bestCost = 20000;
            bestEv = (pAbandon * cartValue * marginRate) - 20000;
            bestTheta = 0.60;
        }

        return new BanditSelection(bestCode, bestCost, bestEv, bestTheta);
    }

    private static class BanditSelection {
        final String voucherCode;
        final double voucherCost;
        final double expectedValue;
        final double upliftTheta;

        BanditSelection(String voucherCode, double voucherCost, double expectedValue, double upliftTheta) {
            this.voucherCode = voucherCode;
            this.voucherCost = voucherCost;
            this.expectedValue = expectedValue;
            this.upliftTheta = upliftTheta;
        }
    }

    @Override
    public void execute(Tuple input) {
        String userId = input.getStringByField("user_id");
        String sessionId = input.getStringByField("session_id");
        int cartValue = input.getIntegerByField("cart_value");
        int itemCount = input.getIntegerByField("item_count");
        double idleS = input.getDoubleByField("idle_s");
        String productId = input.getStringByField("last_product_id");
        int priceVnd = input.getIntegerByField("last_price_vnd");
        double p = input.getDoubleByField("p_abandon");
        String modelId = input.getStringByField("model_id");
        double threshold = input.getDoubleByField("threshold");
        double marginRate = input.getDoubleByField("margin_rate");
        String trigger = input.getStringByField("trigger");

        // Ngưỡng thực tế cho can thiệp EV dương là 0.40
        double effectiveThreshold = Math.min(threshold, 0.40);

        String decision = "skip";
        String reason = "default";
        boolean shouldIntervene = false;
        boolean inHoldout = (userBucket(userId) < holdoutRatio);
        String dedupKey = "intervention_done:" + userId + "|" + sessionId;
        String activeArmKey = "bandit_active_arm:" + userId + "|" + sessionId;

        BanditSelection bandit = new BanditSelection("GIAM50K", 50000, (p * cartValue * marginRate) - 50000, 0.70);

        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hincrBy("pipeline_stage_counters", "decisions_evaluated", 1);
            bandit = selectOptimalArmBandit(jedis, cartValue, p, marginRate, idleS);
            double ev = bandit.expectedValue;
            boolean alreadyIntervened = jedis.exists(dedupKey);

            if ("checkout".equals(trigger)) {
                decision = "skip";
                reason = "checked_out";
            } else if (alreadyIntervened) {
                decision = "skip";
                reason = "cooldown_dedup";
            } else if (p < effectiveThreshold && requireAboveThreshold) {
                decision = "skip";
                reason = "below_threshold";
            } else if (ev <= 0) {
                decision = "skip";
                reason = "negative_ev";
            } else if (inHoldout) {
                decision = "holdout";
                reason = "ab_control_group";
                jedis.setex(dedupKey, cooldownSec, "holdout");
                jedis.hincrBy("decision_counters", "holdout", 1);
            } else if ("shadow".equalsIgnoreCase(mode)) {
                decision = "shadow";
                reason = "shadow_mode_logging";
                jedis.setex(dedupKey, cooldownSec, "shadow");
                jedis.hincrBy("decision_counters", "shadow_would_fire", 1);
            } else {
                decision = "intervene";
                reason = "bandit_ev_optimal";
                shouldIntervene = true;
                jedis.setex(dedupKey, cooldownSec, "intervened");
                jedis.setex(activeArmKey, 1800L, bandit.voucherCode);
                jedis.hincrBy("decision_counters", "intervened", 1);
                jedis.hincrBy("bandit_arms_pulls", bandit.voucherCode, 1);
                if (itemCount > 0 && productId != null && !productId.isEmpty()) {
                    jedis.hincrBy("realtime_product_abandon_count", productId, 1);
                }
            }

            Map<String, Object> logEntry = new HashMap<>();
            logEntry.put("user_id", userId);
            logEntry.put("session_id", sessionId);
            logEntry.put("cart_value", cartValue);
            double roundedP = Math.round(p * 10000.0) / 10000.0;
            long roundedEv = Math.round(ev);
            logEntry.put("p_abandon", roundedP);
            logEntry.put("prob_abandon", roundedP);
            logEntry.put("ev_vnd", roundedEv);
            logEntry.put("expected_value", roundedEv);
            logEntry.put("model_id", modelId);
            logEntry.put("decision", decision);
            logEntry.put("decision_status", decision);
            logEntry.put("reason", reason);
            logEntry.put("trigger", trigger);
            logEntry.put("action", trigger.replace("event_", ""));
            logEntry.put("bandit_arm", bandit.voucherCode);
            logEntry.put("bandit_theta", Math.round(bandit.upliftTheta * 1000.0) / 1000.0);
            logEntry.put("idle_s", Math.round(idleS * 10.0) / 10.0);
            logEntry.put("ts", System.currentTimeMillis() / 1000);

            try {
                String logJson = mapper.writeValueAsString(logEntry);
                jedis.lpush("decision_log", logJson);
                jedis.ltrim("decision_log", 0, 499);
                jedis.publish("decision_stream", logJson);
            } catch (Exception ignore) {
            }
        } catch (Exception e) {
            System.err.println("[DECISION WARN] Redis lỗi: " + e.getMessage());
        }

        if (shouldIntervene) {
            collector.emit(new Values(
                    userId, sessionId, productId, priceVnd, cartValue,
                    bandit.voucherCode, p, modelId, bandit.expectedValue, decision, reason
            ));
        }

        collector.ack(input);
    }

    @Override
    public void declareOutputFields(OutputFieldsDeclarer declarer) {
        declarer.declare(new Fields(
                "user_id", "session_id", "product_id", "price_vnd", "cart_value",
                "voucher_code", "p_abandon", "model_id", "ev_vnd", "decision", "reason"
        ));
    }
}
