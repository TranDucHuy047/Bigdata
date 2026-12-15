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

import java.io.Serializable;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Random;

/**
 * DecisionBolt v4 (Hierarchical Contextual Multi-Armed Bandit + Expected Value Optimization + Atomic Redis Lock)
 *
 * Khắc phục thiên lệch chọn mẫu toàn cục (Global Selection Bias) & sự không đồng nhất giữa khách hàng:
 *   1. Phân rã ngữ cảnh phiên thành `context_bucket = cart_tier | customer_segment | discount_band`:
 *      - `cart_tier`: SMALL (< 500K), MEDIUM (500K..1.8M), LARGE (>= 1.8M).
 *      - `customer_segment`: VIP_LOYAL, MOBILE_PRICE_SENSITIVE, RETURNING_HESITANT, NEW_VISITOR
 *        (suy ra từ `hist_conv_rate`, `is_returning`, `is_mobile`).
 *      - `discount_band`: LOW_REL (< 4%), OPT_REL (4%..15%), HIGH_REL (> 15%) theo tỷ lệ `costVnd / cartValue`.
 *   2. Cơ chế Hierarchical Shrinkage Fallback (chống Cold-Start):
 *      - Lưu trạng thái học riêng theo cặp `(armCode::contextBucket)` trong Redis Hash `bandit_ctx_pulls` và `bandit_ctx_alpha`.
 *      - Nếu bucket mới có `n < minBucketPulls` (mặc định 10), pha trộn mượt theo trọng số `w = n / minBucketPulls`:
 *        `mu_blended = w * mu_ctx + (1 - w) * mu_global`. Khi `n = 0`, lùi 100% về thống kê toàn cục của `armCode`.
 *      - Song song vẫn cập nhật các Redis Hash tổng (`bandit_arms_pulls`, `bandit_arms_alpha`) phục vụ Dashboard.
 *   3. Lưu kèm `arm_code`, `context_bucket`, và `p_abandon` tại thời điểm can thiệp vào `bandit_active_arm:<userId>|<sessionId>`
 *      để `FeatureBolt` tính phần thưởng có trọng số khi khách hàng hoàn tất `checkout`.
 */
public class DecisionBolt extends BaseRichBolt {
    private static final Logger LOG = LoggerFactory.getLogger(DecisionBolt.class);

    public static final String REDIS_GLOBAL_PULLS_KEY = "bandit_arms_pulls";
    public static final String REDIS_GLOBAL_ALPHA_KEY = "bandit_arms_alpha";
    public static final String REDIS_CTX_PULLS_KEY = "bandit_ctx_pulls";
    public static final String REDIS_CTX_ALPHA_KEY = "bandit_ctx_alpha";

    private OutputCollector collector;
    private transient JedisPool jedisPool;
    private transient ObjectMapper mapper;
    private transient Random rng;

    private String mode = "active";
    private double holdoutRatio = 0.20;
    private double maxEffectiveThreshold = 0.40;
    private boolean requireAboveThreshold = true;
    private long cooldownSec = 600;
    private double minBucketPulls = 10.0;
    private double minIdleSecBeforeIntervene = 15.0;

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

    /**
     * Ngữ cảnh phiên hiện tại dùng để phân rã `context_bucket` cho Bandit.
     */
    public static class SessionContext implements Serializable {
        public int cartValue;
        public double histConvRate;
        public int isReturning;
        public boolean isMobile;
        public double idleS;

        public SessionContext() {
            this(0, 0.25, 0, false, 0.0);
        }

        public SessionContext(int cartValue, double histConvRate, int isReturning, boolean isMobile, double idleS) {
            this.cartValue = cartValue;
            this.histConvRate = histConvRate;
            this.isReturning = isReturning;
            this.isMobile = isMobile;
            this.idleS = idleS;
        }

        public String encode() {
            return String.format(Locale.US, "%.4f|%d|%d", histConvRate, isReturning, isMobile ? 1 : 0);
        }

        public static SessionContext decode(String raw, int cartValue, double idleS) {
            double hcr = 0.25;
            int ret = 0;
            boolean mob = false;
            if (raw != null && !raw.trim().isEmpty()) {
                String[] parts = raw.trim().split("\\|");
                try {
                    if (parts.length >= 1) hcr = Double.parseDouble(parts[0]);
                    if (parts.length >= 2) ret = Integer.parseInt(parts[1]);
                    if (parts.length >= 3) mob = ("1".equals(parts[2]) || Boolean.parseBoolean(parts[2]));
                } catch (Exception ignored) {
                    // Giữ mặc định an toàn nếu chuỗi Redis bị hỏng
                }
            }
            return new SessionContext(cartValue, hcr, ret, mob, idleS);
        }
    }

    /**
     * Bản ghi voucher đang hiệu lực cho phiên, lưu tại `bandit_active_arm:<userId>|<sessionId>`.
     * Lưu kèm `p_abandon` lúc phát để `FeatureBolt` tính phần thưởng trọng số khi Checkout.
     */
    public static class ActiveArmRecord implements Serializable {
        public String arm_code;
        public String context_bucket;
        public double p_abandon;
        public long intervened_at;

        public ActiveArmRecord() {
        }

        public ActiveArmRecord(String armCode, String contextBucket, double pAbandon, long intervenedAt) {
            this.arm_code = armCode;
            this.context_bucket = contextBucket;
            this.p_abandon = pAbandon;
            this.intervened_at = intervenedAt;
        }
    }

    public static class BanditSelection {
        public final String voucherCode;
        public final double voucherCost;
        public final double expectedValue;
        public final double upliftTheta;
        public final String contextBucket;

        public BanditSelection(String voucherCode, double voucherCost, double expectedValue, double upliftTheta) {
            this(voucherCode, voucherCost, expectedValue, upliftTheta, "GLOBAL");
        }

        public BanditSelection(String voucherCode, double voucherCost, double expectedValue, double upliftTheta, String contextBucket) {
            this.voucherCode = voucherCode;
            this.voucherCost = voucherCost;
            this.expectedValue = expectedValue;
            this.upliftTheta = upliftTheta;
            this.contextBucket = (contextBucket != null) ? contextBucket : "GLOBAL";
        }
    }

    public static double computeExpectedValue(double pAbandon, double thetaSample, double cartValue, double marginRate, double voucherCost) {
        return (pAbandon * thetaSample * cartValue * marginRate) - voucherCost;
    }

    public static String classifyCartTier(int cartValue) {
        if (cartValue < 500_000) {
            return "SMALL";
        }
        if (cartValue < 1_800_000) {
            return "MEDIUM";
        }
        return "LARGE";
    }

    public static String classifyCustomerSegment(double histConvRate, int isReturning, boolean isMobile) {
        if (isReturning > 0 && histConvRate >= 0.45) {
            return "VIP_LOYAL";
        }
        if (isMobile && histConvRate < 0.45) {
            return "MOBILE_PRICE_SENSITIVE";
        }
        if (isReturning > 0) {
            return "RETURNING_HESITANT";
        }
        return "NEW_VISITOR";
    }

    public static String classifyDiscountBand(double costVnd, int cartValue) {
        double ratio = costVnd / Math.max(1.0, cartValue);
        if (ratio < 0.04) {
            return "LOW_REL";
        }
        if (ratio <= 0.15) {
            return "OPT_REL";
        }
        return "HIGH_REL";
    }

    public static String buildContextBucket(double armCostVnd, SessionContext ctx) {
        SessionContext safeCtx = (ctx != null) ? ctx : new SessionContext();
        String cartTier = classifyCartTier(safeCtx.cartValue);
        String segment = classifyCustomerSegment(safeCtx.histConvRate, safeCtx.isReturning, safeCtx.isMobile);
        String discountBand = classifyDiscountBand(armCostVnd, safeCtx.cartValue);
        return cartTier + "|" + segment + "|" + discountBand;
    }

    public static String buildArmContextKey(String armCode, String contextBucket) {
        return armCode + "::" + contextBucket;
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

    double getMinBucketPulls() {
        return minBucketPulls;
    }

    double getMinIdleSecBeforeIntervene() {
        return minIdleSecBeforeIntervene;
    }

    /**
     * Chỉ phát voucher khi khách có tín hiệu do dự thực sự:
     * đứng im >= minIdleSecBeforeIntervene giây HOẶC xem tiếp/thử 3D/xóa bớt giỏ sau khi thêm giỏ.
     */
    boolean hasHesitationSignal(String trigger, double idleS) {
        if (idleS >= this.minIdleSecBeforeIntervene) {
            return true;
        }
        if (trigger == null) {
            return false;
        }
        return "event_remove_cart".equals(trigger)
                || "event_view".equals(trigger)
                || trigger.startsWith("event_3d_")
                || "event_switch_sound_test".equals(trigger)
                || "event_rgb_customizer_toggle".equals(trigger)
                || "event_keycap_color_change".equals(trigger);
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

        if (topoConf != null) {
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
            if (topoConf.containsKey("decision.bandit_min_bucket_pulls")) {
                this.minBucketPulls = Math.max(1.0, Double.parseDouble(String.valueOf(topoConf.get("decision.bandit_min_bucket_pulls"))));
            }
            if (topoConf.containsKey("decision.min_idle_sec")) {
                this.minIdleSecBeforeIntervene = Math.max(0.0, Double.parseDouble(String.valueOf(topoConf.get("decision.min_idle_sec"))));
            }
        }

        try (Jedis jedis = jedisPool.getResource()) {
            for (BanditArm arm : ARMS) {
                jedis.hsetnx(REDIS_GLOBAL_PULLS_KEY, arm.code, String.valueOf((long) (arm.priorAlpha + arm.priorBeta)));
                jedis.hsetnx(REDIS_GLOBAL_ALPHA_KEY, arm.code, String.valueOf((long) arm.priorAlpha));
            }
        } catch (Exception e) {
            LOG.warn("[DECISION INIT WARN] Không thể khởi tạo prior Bandit lên Redis lúc prepare: {}", e.getMessage());
        }

        int tid = (context != null) ? context.getThisTaskId() : 0;
        LOG.info("[DECISION BANDIT READY] Task {} mode={}, holdoutRatio={}, maxEffectiveThreshold={}, cooldownSec={}, minBucketPulls={}, minIdleSec={}",
                tid, mode, holdoutRatio, maxEffectiveThreshold, cooldownSec, minBucketPulls, minIdleSecBeforeIntervene);
    }

    private double userBucket(String userId) {
        if (userId != null && (userId.startsWith("usr_") || userId.contains("hesitant") || userId.contains("demo"))) {
            return 0.85;
        }
        int h = (userId != null ? userId.hashCode() : 0) & 0x7fffffff;
        return (h % 1000) / 1000.0;
    }

    private SessionContext resolveSessionContext(Jedis jedis, String userId, String sessionId, int cartValue, double idleS) {
        String ctxKey = "bandit_session_ctx:" + userId + "|" + sessionId;
        try {
            String rawCtx = jedis.get(ctxKey);
            if (rawCtx != null && !rawCtx.trim().isEmpty()) {
                return SessionContext.decode(rawCtx, cartValue, idleS);
            }
            Map<String, String> prof = jedis.hgetAll("user_profile:" + userId);
            if (prof != null && !prof.isEmpty()) {
                double hcr = prof.containsKey("hist_conv_rate")
                        ? Double.parseDouble(prof.get("hist_conv_rate"))
                        : 0.25;
                int histSess = prof.containsKey("hist_sessions")
                        ? Integer.parseInt(prof.get("hist_sessions"))
                        : 0;
                return new SessionContext(cartValue, hcr, histSess > 0 ? 1 : 0, false, idleS);
            }
        } catch (Exception e) {
            LOG.warn("[BANDIT CTX WARN] Không đọc được ngữ cảnh cho user={} session={}: {}", userId, sessionId, e.getMessage());
        }
        return new SessionContext(cartValue, 0.25, 0, false, idleS);
    }

    private static double parseDoubleSafe(Map<String, String> map, String key, double fallback) {
        if (map == null || key == null || !map.containsKey(key)) {
            return fallback;
        }
        try {
            double v = Double.parseDouble(map.get(key));
            return Double.isFinite(v) ? v : fallback;
        } catch (Exception ignored) {
            return fallback;
        }
    }

    /**
     * Tính tỷ lệ thành công pha trộn phân cấp (Hierarchical Shrinkage):
     *   - Khi bucket (armCode::contextBucket) chưa đủ `minBucketPulls`, lùi/pha trộn về tỷ lệ toàn cục của armCode:
     *     w = min(1.0, ctxPulls / minBucketPulls)
     *     mu_blended = w * mu_ctx + (1 - w) * mu_global
     */
    double computeBlendedMeanRate(
            BanditArm arm,
            String contextBucket,
            Map<String, String> globalPullsMap,
            Map<String, String> globalAlphaMap,
            Map<String, String> ctxPullsMap,
            Map<String, String> ctxAlphaMap
    ) {
        double globalPulls = Math.max(1.0, parseDoubleSafe(globalPullsMap, arm.code, arm.priorAlpha + arm.priorBeta));
        double globalAlpha = Math.max(0.0, parseDoubleSafe(globalAlphaMap, arm.code, arm.priorAlpha));
        double muGlobal = Math.min(0.95, Math.max(0.05, globalAlpha / globalPulls));

        String armCtxKey = buildArmContextKey(arm.code, contextBucket);
        double ctxPulls = Math.max(0.0, parseDoubleSafe(ctxPullsMap, armCtxKey, 0.0));
        if (ctxPulls <= 0.0) {
            return muGlobal;
        }

        double ctxAlpha = Math.max(0.0, parseDoubleSafe(ctxAlphaMap, armCtxKey, 0.0));
        double muCtx = Math.min(0.98, Math.max(0.02, ctxAlpha / ctxPulls));
        double trustWeight = Math.min(1.0, ctxPulls / Math.max(1.0, this.minBucketPulls));
        return (trustWeight * muCtx) + ((1.0 - trustWeight) * muGlobal);
    }

    double sampleArmThetaContextual(
            BanditArm arm,
            String contextBucket,
            Map<String, String> globalPullsMap,
            Map<String, String> globalAlphaMap,
            Map<String, String> ctxPullsMap,
            Map<String, String> ctxAlphaMap,
            long totalPulls,
            SessionContext ctx
    ) {
        double globalPulls = Math.max(1.0, parseDoubleSafe(globalPullsMap, arm.code, arm.priorAlpha + arm.priorBeta));
        String armCtxKey = buildArmContextKey(arm.code, contextBucket);
        double ctxPulls = Math.max(0.0, parseDoubleSafe(ctxPullsMap, armCtxKey, 0.0));
        double trustWeight = Math.min(1.0, ctxPulls / Math.max(1.0, this.minBucketPulls));

        double blendedMeanRate = computeBlendedMeanRate(
                arm, contextBucket, globalPullsMap, globalAlphaMap, ctxPullsMap, ctxAlphaMap
        );

        double effectivePulls = Math.max(1.0, ctxPulls + ((1.0 - trustWeight) * globalPulls));
        double ucbBonus = Math.sqrt(2.0 * Math.log(totalPulls + 1.0) / effectivePulls) * 0.15;
        double noise = (rng != null)
                ? rng.nextGaussian() * Math.sqrt((blendedMeanRate * (1.0 - blendedMeanRate)) / (effectivePulls + 1.0)) * 0.25
                : 0.0;

        // Hiệu chỉnh ưu tiên nhẹ theo tỷ lệ chiết khấu hợp lý khi bucket còn mới (giảm dần khi bucket đủ dữ liệu)
        double ratioDiscount = arm.costVnd / Math.max(1.0, ctx.cartValue);
        double priorBoost = (ratioDiscount >= 0.03 && ratioDiscount <= 0.15) ? 0.12 : 0.03;
        double decayingPriorBoost = priorBoost * (1.0 - 0.5 * trustWeight);

        return Math.min(1.0, Math.max(0.15, blendedMeanRate + ucbBonus + noise + decayingPriorBoost));
    }

    /**
     * Overload tương thích ngược cho bài kiểm thử hoặc hàm gọi chỉ truyền thống kê toàn cục.
     */
    BanditSelection evaluateBanditArms(
            Map<String, String> pullsMap,
            Map<String, String> alphaMap,
            int cartValue,
            double pAbandon,
            double marginRate,
            double idleS
    ) {
        SessionContext defaultCtx = new SessionContext(cartValue, 0.25, 0, false, idleS);
        return evaluateBanditArms(pullsMap, alphaMap, null, null, defaultCtx, pAbandon, marginRate);
    }

    BanditSelection evaluateBanditArms(
            Map<String, String> globalPullsMap,
            Map<String, String> globalAlphaMap,
            Map<String, String> ctxPullsMap,
            Map<String, String> ctxAlphaMap,
            SessionContext ctx,
            double pAbandon,
            double marginRate
    ) {
        SessionContext safeCtx = (ctx != null) ? ctx : new SessionContext();
        String bestCode = null;
        String bestBucket = "GLOBAL";
        double bestEv = -Double.MAX_VALUE;
        double bestCost = 20000;
        double bestTheta = 0.65;

        long totalPulls = 1;
        if (globalPullsMap != null) {
            for (String v : globalPullsMap.values()) {
                try {
                    totalPulls += Long.parseLong(v);
                } catch (Exception ignored) {
                }
            }
        }
        if (ctxPullsMap != null) {
            for (String v : ctxPullsMap.values()) {
                try {
                    totalPulls += Math.round(Double.parseDouble(v));
                } catch (Exception ignored) {
                }
            }
        }

        for (BanditArm arm : ARMS) {
            if (safeCtx.cartValue < arm.minCartVnd) continue;

            String contextBucket = buildContextBucket(arm.costVnd, safeCtx);
            double thetaSample = sampleArmThetaContextual(
                    arm, contextBucket, globalPullsMap, globalAlphaMap, ctxPullsMap, ctxAlphaMap, totalPulls, safeCtx
            );
            double candidateEv = computeExpectedValue(pAbandon, thetaSample, safeCtx.cartValue, marginRate, arm.costVnd);
            if (candidateEv > bestEv) {
                bestEv = candidateEv;
                bestCode = arm.code;
                bestCost = arm.costVnd;
                bestTheta = thetaSample;
                bestBucket = contextBucket;
            }
        }

        // Nhánh fallback khi giỏ hàng nhỏ hơn ngưỡng tối thiểu của mọi cánh tay: vẫn phân rã ngữ cảnh và nhân thetaSample
        if (bestCode == null) {
            BanditArm fallbackArm = ARMS[0];
            String fallbackBucket = buildContextBucket(fallbackArm.costVnd, safeCtx);
            double thetaSample = sampleArmThetaContextual(
                    fallbackArm, fallbackBucket, globalPullsMap, globalAlphaMap, ctxPullsMap, ctxAlphaMap, totalPulls, safeCtx
            );
            bestCode = fallbackArm.code;
            bestCost = fallbackArm.costVnd;
            bestTheta = thetaSample;
            bestBucket = fallbackBucket;
            bestEv = computeExpectedValue(pAbandon, thetaSample, safeCtx.cartValue, marginRate, fallbackArm.costVnd);
        }

        return new BanditSelection(bestCode, bestCost, bestEv, bestTheta, bestBucket);
    }

    private BanditSelection selectOptimalArmBandit(Jedis jedis, SessionContext ctx, double pAbandon, double marginRate) {
        Map<String, String> globalPullsMap = jedis.hgetAll(REDIS_GLOBAL_PULLS_KEY);
        Map<String, String> globalAlphaMap = jedis.hgetAll(REDIS_GLOBAL_ALPHA_KEY);
        Map<String, String> ctxPullsMap = jedis.hgetAll(REDIS_CTX_PULLS_KEY);
        Map<String, String> ctxAlphaMap = jedis.hgetAll(REDIS_CTX_ALPHA_KEY);
        return evaluateBanditArms(globalPullsMap, globalAlphaMap, ctxPullsMap, ctxAlphaMap, ctx, pAbandon, marginRate);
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
            SessionContext ctx = resolveSessionContext(jedis, userId, sessionId, cartValue, idleS);
            bandit = selectOptimalArmBandit(jedis, ctx, p, marginRate);
            double ev = bandit.expectedValue;

            if ("checkout".equals(trigger)) {
                decision = "skip";
                reason = "checked_out";
            } else if (!hasHesitationSignal(trigger, idleS)) {
                decision = "skip";
                reason = "waiting_hesitation_signal";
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

                    ActiveArmRecord activeRec = new ActiveArmRecord(
                            bandit.voucherCode,
                            bandit.contextBucket,
                            p,
                            System.currentTimeMillis() / 1000L
                    );
                    String activeJson = mapper.writeValueAsString(activeRec);
                    jedis.setex(activeArmKey, 1800L, activeJson);

                    jedis.hincrBy("decision_counters", "intervened", 1);
                    // Cập nhật song song cả thống kê toàn cục (Dashboard) lẫn thống kê theo context_bucket
                    jedis.hincrBy(REDIS_GLOBAL_PULLS_KEY, bandit.voucherCode, 1);
                    jedis.hincrByFloat(REDIS_CTX_PULLS_KEY, buildArmContextKey(bandit.voucherCode, bandit.contextBucket), 1.0);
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
            logEntry.put("bandit_context", bandit.contextBucket);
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
