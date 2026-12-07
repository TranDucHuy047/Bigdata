package com.huit.clickstream;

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
import redis.clients.jedis.params.SetParams;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

/**
 * DecisionBolt v3 (Contextual Multi-Armed Bandit + Expected Value Optimization + Atomic Redis Lock)
 *
 * Cải tiến:
 *   1. Dùng lệnh nguyên tử `SET dedupKey value NX EX cooldownSec` thay cho `exists + setex` để loại bỏ race condition phát trùng voucher.
 *   2. Gọi `collector.fail(input)` khi thao tác Redis thiết yếu lỗi thay vì nuốt lỗi rồi vẫn ack.
 *   3. Đồng bộ công thức EV ở nhánh fallback (bổ sung hệ số `thetaSample`: EV = p * thetaSample * cart_value * margin - cost).
 *   4. Đưa ngưỡng trần `maxEffectiveThreshold` (mặc định 0.40) và `cooldownSec` thành tham số cấu hình trong `topoConf`.
 */
public class DecisionBolt extends BaseRichBolt {
    private static final Logger LOG = LoggerFactory.getLogger(DecisionBolt.class);

    private OutputCollector collector;
    private transient JedisPool jedisPool;
    private transient ObjectMapper mapper;
    private transient Random rng;

    private String mode = "active";
    private double holdoutRatio = 0.20;
    private double maxEffectiveThreshold = 0.40;
    private boolean requireAboveThreshold = true;
    private long cooldownSec = 600;

    static class BanditArm {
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

    static final BanditArm[] ARMS = new BanditArm[]{
            new BanditArm("GIAM20K", 20000, 150000, 14.0, 20.0),
            new BanditArm("GIAM50K", 50000, 400000, 22.0, 16.0),
            new BanditArm("GIAM100K", 100000, 900000, 28.0, 12.0),
            new BanditArm("GIAM200K", 200000, 1800000, 35.0, 10.0)
    };

    public static class BanditSelection {
        public final String voucherCode;
        public final double voucherCost;
        public final double expectedValue;
        public final double upliftTheta;

        public BanditSelection(String voucherCode, double voucherCost, double expectedValue, double upliftTheta) {
            this.voucherCode = voucherCode;
            this.voucherCost = voucherCost;
            this.expectedValue = expectedValue;
            this.upliftTheta = upliftTheta;
        }
    }

    public static double computeExpectedValue(double pAbandon, double thetaSample, double cartValue, double marginRate, double voucherCost) {
        return (pAbandon * thetaSample * cartValue * marginRate) - voucherCost;
    }

    void setTestDependencies(JedisPool pool, Random customRng, ObjectMapper objectMapper) {
        this.jedisPool = pool;
        this.rng = (customRng != null) ? customRng : new Random(42L);
        this.mapper = (objectMapper != null) ? objectMapper : new ObjectMapper();
    }

    double getMaxEffectiveThreshold() {
        return maxEffectiveThreshold;
    }

    long getCooldownSec() {
        return cooldownSec;
    }

    @Override
    public void prepare(Map<String, Object> topoConf, TopologyContext context, OutputCollector collector) {
        this.collector = collector;
        if (this.jedisPool == null) {
            this.jedisPool = ScoringBolt.createConfiguredJedisPool(topoConf);
        }
        if (this.mapper == null) {
            this.mapper = new ObjectMapper();
        }
        if (this.rng == null) {
            this.rng = new Random();
        }

        this.mode = String.valueOf(topoConf.getOrDefault("decision.mode", "active"));
        if (topoConf.containsKey("decision.holdout_ratio")) {
            this.holdoutRatio = Double.parseDouble(String.valueOf(topoConf.get("decision.holdout_ratio")));
        }
        if (topoConf.containsKey("decision.max_effective_threshold")) {
            this.maxEffectiveThreshold = Double.parseDouble(String.valueOf(topoConf.get("decision.max_effective_threshold")));
        }
        if (topoConf.containsKey("decision.cooldown_sec")) {
            this.cooldownSec = Long.parseLong(String.valueOf(topoConf.get("decision.cooldown_sec")));
        }
        if (topoConf.containsKey("decision.require_above_threshold")) {
            this.requireAboveThreshold = Boolean.parseBoolean(String.valueOf(topoConf.get("decision.require_above_threshold")));
        }

        try (Jedis jedis = jedisPool.getResource()) {
            for (BanditArm arm : ARMS) {
                jedis.hsetnx("bandit_arms_pulls", arm.code, String.valueOf((long) (arm.priorAlpha + arm.priorBeta)));
                jedis.hsetnx("bandit_arms_alpha", arm.code, String.valueOf((long) arm.priorAlpha));
            }
        } catch (Exception e) {
            LOG.warn("[DECISION INIT WARN] Không thể khởi tạo prior Bandit lên Redis lúc prepare: {}", e.getMessage());
        }

        int tid = (context != null) ? context.getThisTaskId() : 0;
        LOG.info("[DECISION BANDIT READY] Task {} mode={}, holdoutRatio={}, maxEffectiveThreshold={}, cooldownSec={}",
                tid, mode, holdoutRatio, maxEffectiveThreshold, cooldownSec);
    }

    private double userBucket(String userId) {
        if (userId != null && (userId.startsWith("usr_") || userId.contains("hesitant") || userId.contains("demo"))) {
            return 0.85;
        }
        int h = (userId != null ? userId.hashCode() : 0) & 0x7fffffff;
        return (h % 1000) / 1000.0;
    }

    private double sampleArmTheta(BanditArm arm, Map<String, String> pullsMap, Map<String, String> alphaMap, long totalPulls, int cartValue) {
        double pulls = arm.priorAlpha + arm.priorBeta;
        double successes = arm.priorAlpha;
        try {
            if (pullsMap != null && pullsMap.containsKey(arm.code)) {
                pulls = Math.max(1.0, Double.parseDouble(pullsMap.get(arm.code)));
            }
            if (alphaMap != null && alphaMap.containsKey(arm.code)) {
                successes = Math.max(1.0, Double.parseDouble(alphaMap.get(arm.code)));
            }
        } catch (Exception e) {
            LOG.warn("[BANDIT PARSE WARN] Dữ liệu Redis cho arm {} không hợp lệ: {}", arm.code, e.getMessage());
        }

        double meanRate = Math.min(0.95, successes / pulls);
        double ucbBonus = Math.sqrt(2.0 * Math.log(totalPulls + 1.0) / pulls) * 0.15;
        double noise = (rng != null)
                ? rng.nextGaussian() * Math.sqrt((meanRate * (1.0 - meanRate)) / (pulls + 1.0)) * 0.25
                : 0.0;

        double ratioDiscount = arm.costVnd / Math.max(1.0, cartValue);
        double contextBoost = (ratioDiscount >= 0.03 && ratioDiscount <= 0.12) ? 0.18 : 0.05;
        return Math.min(1.0, Math.max(0.35, meanRate + ucbBonus + noise + contextBoost));
    }

    BanditSelection evaluateBanditArms(Map<String, String> pullsMap, Map<String, String> alphaMap,
                                         int cartValue, double pAbandon, double marginRate, double idleS) {
        String bestCode = null;
        double bestEv = -Double.MAX_VALUE;
        double bestCost = 20000;
        double bestTheta = 0.65;

        long totalPulls = 1;
        if (pullsMap != null) {
            for (String v : pullsMap.values()) {
                try {
                    totalPulls += Long.parseLong(v);
                } catch (Exception ignored) {
                }
            }
        }

        for (BanditArm arm : ARMS) {
            if (cartValue < arm.minCartVnd) continue;

            double thetaSample = sampleArmTheta(arm, pullsMap, alphaMap, totalPulls, cartValue);
            double candidateEv = computeExpectedValue(pAbandon, thetaSample, cartValue, marginRate, arm.costVnd);
            if (candidateEv > bestEv) {
                bestEv = candidateEv;
                bestCode = arm.code;
                bestCost = arm.costVnd;
                bestTheta = thetaSample;
            }
        }

        // Nhánh fallback khi giỏ hàng nhỏ hơn ngưỡng tối thiểu của mọi cánh tay: vẫn áp dụng đầy đủ thetaSample
        if (bestCode == null) {
            BanditArm fallbackArm = ARMS[0];
            double thetaSample = sampleArmTheta(fallbackArm, pullsMap, alphaMap, totalPulls, cartValue);
            bestCode = fallbackArm.code;
            bestCost = fallbackArm.costVnd;
            bestTheta = thetaSample;
            bestEv = computeExpectedValue(pAbandon, thetaSample, cartValue, marginRate, fallbackArm.costVnd);
        }

        return new BanditSelection(bestCode, bestCost, bestEv, bestTheta);
    }

    private BanditSelection selectOptimalArmBandit(Jedis jedis, int cartValue, double pAbandon, double marginRate, double idleS) {
        Map<String, String> pullsMap = jedis.hgetAll("bandit_arms_pulls");
        Map<String, String> alphaMap = jedis.hgetAll("bandit_arms_alpha");
        return evaluateBanditArms(pullsMap, alphaMap, cartValue, pAbandon, marginRate, idleS);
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

        double effectiveThreshold = Math.min(threshold, this.maxEffectiveThreshold);

        String decision = "skip";
        String reason = "default";
        boolean shouldIntervene = false;
        boolean inHoldout = (userBucket(userId) < holdoutRatio);
        String dedupKey = "intervention_done:" + userId + "|" + sessionId;
        String activeArmKey = "bandit_active_arm:" + userId + "|" + sessionId;

        BanditSelection bandit;

        try (Jedis jedis = jedisPool.getResource()) {
            jedis.hincrBy("pipeline_stage_counters", "decisions_evaluated", 1);
            bandit = selectOptimalArmBandit(jedis, cartValue, p, marginRate, idleS);
            double ev = bandit.expectedValue;

            if ("checkout".equals(trigger)) {
                decision = "skip";
                reason = "checked_out";
            } else if (p < effectiveThreshold && requireAboveThreshold) {
                decision = "skip";
                reason = "below_threshold";
            } else if (ev <= 0) {
                decision = "skip";
                reason = "negative_ev";
            } else {
                String candidateStatus = inHoldout ? "holdout" : ("shadow".equalsIgnoreCase(mode) ? "shadow" : "intervened");
                // Lệnh nguyên tử SET NX EX thay thế cặp exists + setex để chống race condition phát trùng voucher
                String lockResult = jedis.set(dedupKey, candidateStatus, SetParams.setParams().nx().ex(cooldownSec));

                if (!"OK".equals(lockResult)) {
                    decision = "skip";
                    reason = "cooldown_dedup";
                } else if (inHoldout) {
                    decision = "holdout";
                    reason = "ab_control_group";
                    jedis.hincrBy("decision_counters", "holdout", 1);
                } else if ("shadow".equalsIgnoreCase(mode)) {
                    decision = "shadow";
                    reason = "shadow_mode_logging";
                    jedis.hincrBy("decision_counters", "shadow_would_fire", 1);
                } else {
                    decision = "intervene";
                    reason = "bandit_ev_optimal";
                    shouldIntervene = true;
                    jedis.setex(activeArmKey, 1800L, bandit.voucherCode);
                    jedis.hincrBy("decision_counters", "intervened", 1);
                    jedis.hincrBy("bandit_arms_pulls", bandit.voucherCode, 1);
                    if (itemCount > 0 && productId != null && !productId.isEmpty()) {
                        jedis.hincrBy("realtime_product_abandon_count", productId, 1);
                    }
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
            logEntry.put("action", trigger != null ? trigger.replace("event_", "") : "");
            logEntry.put("bandit_arm", bandit.voucherCode);
            logEntry.put("bandit_theta", Math.round(bandit.upliftTheta * 1000.0) / 1000.0);
            logEntry.put("idle_s", Math.round(idleS * 10.0) / 10.0);
            logEntry.put("ts", System.currentTimeMillis() / 1000);

            try {
                String logJson = mapper.writeValueAsString(logEntry);
                jedis.lpush("decision_log", logJson);
                jedis.ltrim("decision_log", 0, 499);
                jedis.publish("decision_stream", logJson);
            } catch (Exception logEx) {
                LOG.warn("[DECISION LOG WARN] Lỗi ghi decision_log cho user={}: {}", userId, logEx.getMessage());
            }
        } catch (Exception e) {
            LOG.error("[DECISION REDIS ERROR] Thất bại khi xử lý tuple user={} session={}, gọi collector.fail(): {}",
                    userId, sessionId, e.getMessage());
            collector.reportError(e);
            collector.fail(input);
            return;
        }

        if (shouldIntervene) {
            collector.emit(input, new Values(
                    userId, sessionId, productId, priceVnd, cartValue,
                    bandit.voucherCode, p, modelId, bandit.expectedValue, decision, reason
            ));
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
                "user_id", "session_id", "product_id", "price_vnd", "cart_value",
                "voucher_code", "p_abandon", "model_id", "ev_vnd", "decision", "reason"
        ));
    }
}
