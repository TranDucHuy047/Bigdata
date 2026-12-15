package com.huit.clickstream;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.tuple.Tuple;
import org.junit.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.params.SetParams;

import java.lang.reflect.Proxy;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class DecisionBanditTest {

    /**
     * Stub Jedis trên bộ nhớ RAM phục vụ Unit Test mà không cần kết nối Redis Server thật.
     */
    static class InMemoryJedisStub extends Jedis {
        final Map<String, String> kv = new HashMap<>();
        final Map<String, Map<String, String>> hashes = new HashMap<>();
        final Map<String, List<String>> lists = new HashMap<>();

        @Override
        public void close() {
            // Không đóng socket thật
        }

        @Override
        public String get(String key) {
            return kv.get(key);
        }

        @Override
        public String set(String key, String value, SetParams params) {
            // Giả lập hành vi nguyên tử NX EX
            if (kv.containsKey(key)) {
                return null;
            }
            kv.put(key, value);
            return "OK";
        }

        @Override
        public String setex(String key, long seconds, String value) {
            kv.put(key, value);
            return "OK";
        }

        @Override
        public long del(String key) {
            return kv.remove(key) != null ? 1L : 0L;
        }

        @Override
        public long hsetnx(String key, String field, String value) {
            Map<String, String> h = hashes.computeIfAbsent(key, k -> new HashMap<>());
            if (h.containsKey(field)) return 0L;
            h.put(field, value);
            return 1L;
        }

        @Override
        public Map<String, String> hgetAll(String key) {
            Map<String, String> h = hashes.get(key);
            return h != null ? new HashMap<>(h) : new HashMap<>();
        }

        @Override
        public long hincrBy(String key, String field, long value) {
            Map<String, String> h = hashes.computeIfAbsent(key, k -> new HashMap<>());
            long cur = 0L;
            if (h.containsKey(field)) {
                cur = Long.parseLong(h.get(field));
            }
            long next = cur + value;
            h.put(field, String.valueOf(next));
            return next;
        }

        @Override
        public double hincrByFloat(String key, String field, double value) {
            Map<String, String> h = hashes.computeIfAbsent(key, k -> new HashMap<>());
            double cur = 0.0;
            if (h.containsKey(field)) {
                cur = Double.parseDouble(h.get(field));
            }
            double next = cur + value;
            h.put(field, String.valueOf(next));
            return next;
        }

        @Override
        public long lpush(String key, String... strings) {
            List<String> list = lists.computeIfAbsent(key, k -> new ArrayList<>());
            for (String s : strings) {
                list.add(0, s);
            }
            return list.size();
        }

        @Override
        public String ltrim(String key, long start, long stop) {
            return "OK";
        }

        @Override
        public long publish(String channel, String message) {
            return 1L;
        }
    }

    private static Random zeroNoiseRng() {
        return new Random(0L) {
            @Override
            public double nextGaussian() {
                return 0.0;
            }
        };
    }

    private static Tuple buildMockTuple(final Map<String, Object> fields) {
        return (Tuple) Proxy.newProxyInstance(
                Tuple.class.getClassLoader(),
                new Class<?>[]{Tuple.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("getStringByField".equals(name)) return String.valueOf(fields.get(args[0]));
                    if ("getIntegerByField".equals(name)) return ((Number) fields.get(args[0])).intValue();
                    if ("getDoubleByField".equals(name)) return ((Number) fields.get(args[0])).doubleValue();
                    if ("getLongByField".equals(name)) return ((Number) fields.get(args[0])).longValue();
                    return null;
                }
        );
    }

    @Test
    public void testComputeExpectedValueFormulaConsistent() {
        double ev = DecisionBolt.computeExpectedValue(0.80, 0.70, 2_000_000.0, 0.25, 100_000.0);
        assertEquals(180_000.0, ev, 1e-6);
    }

    @Test
    public void testFallbackSmallCartAppliesThetaSampleInEv() {
        DecisionBolt bolt = new DecisionBolt();
        bolt.setTestDependencies(null, zeroNoiseRng(), null);

        Map<String, String> pulls = new HashMap<>();
        Map<String, String> alphas = new HashMap<>();
        pulls.put("GIAM20K", "100");
        alphas.put("GIAM20K", "40");

        int smallCart = 100_000;
        double pAbandon = 0.80;
        double marginRate = 0.25;
        DecisionBolt.BanditSelection sel = bolt.evaluateBanditArms(pulls, alphas, smallCart, pAbandon, marginRate, 10.0);

        assertEquals("GIAM20K", sel.voucherCode);
        assertEquals(20_000.0, sel.voucherCost, 1e-6);
        assertTrue("Theta sample must remain bounded in [0.15, 1.0]", sel.upliftTheta >= 0.15 && sel.upliftTheta <= 1.0);

        double expectedEvWithTheta = (pAbandon * sel.upliftTheta * smallCart * marginRate) - 20_000.0;
        assertEquals(expectedEvWithTheta, sel.expectedValue, 1e-6);
    }

    @Test
    public void testThresholdAndCooldownConfiguredFromTopoConf() {
        DecisionBolt bolt = new DecisionBolt();
        JedisPool failSafePool = new JedisPool("127.0.0.1", 63999);
        bolt.setTestDependencies(failSafePool, new Random(1L), null);

        Map<String, Object> conf = new HashMap<>();
        conf.put("decision.max_effective_threshold", 0.55);
        conf.put("decision.cooldown_sec", 1200L);
        conf.put("decision.holdout_ratio", 0.15);

        bolt.prepare(conf, null, new OutputCollector(null));
        assertEquals(0.55, bolt.getMaxEffectiveThreshold(), 1e-9);
        assertEquals(1200L, bolt.getCooldownSec());
        bolt.cleanup();
    }

    @Test
    public void testExecuteCallsFailWhenRedisUnavailable() {
        DecisionBolt bolt = new DecisionBolt();
        JedisPool unreachablePool = new JedisPool("127.0.0.1", 63998) {
            @Override
            public Jedis getResource() {
                throw new RuntimeException("Simulated Redis outage");
            }
        };
        bolt.setTestDependencies(unreachablePool, new Random(42L), null);

        final AtomicBoolean acked = new AtomicBoolean(false);
        final AtomicBoolean failed = new AtomicBoolean(false);
        final AtomicBoolean reportedError = new AtomicBoolean(false);

        OutputCollector stubCollector = new OutputCollector(null) {
            @Override
            public List<Integer> emit(Tuple anchor, List<Object> tuple) {
                return Collections.emptyList();
            }

            @Override
            public void ack(Tuple input) {
                acked.set(true);
            }

            @Override
            public void fail(Tuple input) {
                failed.set(true);
            }

            @Override
            public void reportError(Throwable error) {
                reportedError.set(true);
            }
        };

        bolt.prepare(new HashMap<String, Object>(), null, stubCollector);

        final Map<String, Object> fields = new HashMap<>();
        fields.put("user_id", "usr_9921_hesitant");
        fields.put("session_id", "sess_test");
        fields.put("cart_value", 1_200_000);
        fields.put("item_count", 1);
        fields.put("idle_s", 12.0);
        fields.put("last_product_id", "prod_5503");
        fields.put("last_price_vnd", 1_200_000);
        fields.put("p_abandon", 0.85);
        fields.put("model_id", "hybrid-v3");
        fields.put("threshold", 0.65);
        fields.put("margin_rate", 0.25);
        fields.put("trigger", "event_add_to_cart");

        bolt.execute(buildMockTuple(fields));
        assertTrue("DecisionBolt must call collector.fail(input) on Redis error", failed.get());
        assertTrue("DecisionBolt must reportError on Redis error", reportedError.get());
        assertFalse("DecisionBolt must NOT ack tuple when Redis operation fails", acked.get());
    }

    @Test
    public void testSameArmLearnsDifferentThetaAcrossCustomerSegmentsAndCartTiers() {
        DecisionBolt bolt = new DecisionBolt();
        bolt.setTestDependencies(null, zeroNoiseRng(), null);

        Map<String, String> globalPulls = new HashMap<>();
        Map<String, String> globalAlphas = new HashMap<>();
        globalPulls.put("GIAM100K", "100");
        globalAlphas.put("GIAM100K", "40");

        // Giỏ MEDIUM (1.2M) + Mobile Sensitive vs Giỏ LARGE (2.5M) + VIP Loyal dùng cùng mã GIAM100K
        DecisionBolt.SessionContext ctxMobileMedium = new DecisionBolt.SessionContext(1_200_000, 0.18, 1, true, 15.0);
        DecisionBolt.SessionContext ctxVipLarge = new DecisionBolt.SessionContext(2_500_000, 0.80, 1, false, 15.0);

        String bucketMobile = DecisionBolt.buildContextBucket(100_000, ctxMobileMedium);
        String bucketVip = DecisionBolt.buildContextBucket(100_000, ctxVipLarge);
        assertEquals("MEDIUM|MOBILE_PRICE_SENSITIVE|OPT_REL", bucketMobile);
        assertEquals("LARGE|VIP_LOYAL|OPT_REL", bucketVip);
        assertNotEquals(bucketMobile, bucketVip);

        // Mobile sensitive có tỷ lệ cứu đơn bằng GIAM100K rất cao (16/20 = 0.80), còn VIP sau khử uplift bias thấp (2/20 = 0.10)
        Map<String, String> ctxPulls = new HashMap<>();
        Map<String, String> ctxAlphas = new HashMap<>();
        ctxPulls.put(DecisionBolt.buildArmContextKey("GIAM100K", bucketMobile), "20");
        ctxAlphas.put(DecisionBolt.buildArmContextKey("GIAM100K", bucketMobile), "16.0");
        ctxPulls.put(DecisionBolt.buildArmContextKey("GIAM100K", bucketVip), "20");
        ctxAlphas.put(DecisionBolt.buildArmContextKey("GIAM100K", bucketVip), "2.0");

        // Tính trực tiếp thetaSample cho cùng mã GIAM100K trên 2 phân khúc / giỏ hàng
        DecisionBolt.BanditArm arm100k = DecisionBolt.ARMS[2]; // GIAM100K
        double thetaMobile = bolt.sampleArmThetaContextual(
                arm100k, bucketMobile, globalPulls, globalAlphas, ctxPulls, ctxAlphas, 200L, ctxMobileMedium
        );
        double thetaVip = bolt.sampleArmThetaContextual(
                arm100k, bucketVip, globalPulls, globalAlphas, ctxPulls, ctxAlphas, 200L, ctxVipLarge
        );

        assertTrue(
                "Same voucher code GIAM100K must estimate higher upliftTheta for responsive mobile-sensitive segment ("
                        + thetaMobile + ") than VIP segment (" + thetaVip + ")",
                thetaMobile - thetaVip > 0.45
        );

        // Kiểm chứng kết quả ra quyết định thực tế từ evaluateBanditArms:
        // Với giỏ 1.2M đang phân vân, GIAM100K thắng EV nhờ theta cao (EV > EV của GIAM20K/50K)
        // Còn với VIP trên cùng tập dữ liệu, GIAM20K tiết kiệm chi phí hơn nhiều (EV GIAM20K > EV GIAM100K)
        for (DecisionBolt.BanditArm arm : DecisionBolt.ARMS) {
            if (!"GIAM100K".equals(arm.code)) {
                globalPulls.put(arm.code, "100");
                globalAlphas.put(arm.code, "20");
                String bMob = DecisionBolt.buildContextBucket(arm.costVnd, ctxMobileMedium);
                String bVip = DecisionBolt.buildContextBucket(arm.costVnd, ctxVipLarge);
                ctxPulls.put(DecisionBolt.buildArmContextKey(arm.code, bMob), "20");
                ctxAlphas.put(DecisionBolt.buildArmContextKey(arm.code, bMob), "3.0");
                ctxPulls.put(DecisionBolt.buildArmContextKey(arm.code, bVip), "20");
                ctxAlphas.put(DecisionBolt.buildArmContextKey(arm.code, bVip), "3.0");
            }
        }

        DecisionBolt.BanditSelection selMobile = bolt.evaluateBanditArms(
                globalPulls, globalAlphas, ctxPulls, ctxAlphas, ctxMobileMedium, 0.80, 0.25
        );
        DecisionBolt.BanditSelection selVip = bolt.evaluateBanditArms(
                globalPulls, globalAlphas, ctxPulls, ctxAlphas, ctxVipLarge, 0.80, 0.25
        );

        assertEquals("GIAM100K", selMobile.voucherCode);
        assertEquals(bucketMobile, selMobile.contextBucket);
        assertEquals("GIAM20K", selVip.voucherCode);
        assertTrue(selMobile.upliftTheta - selVip.upliftTheta > 0.35);
    }

    @Test
    public void testHierarchicalFallbackHandlesColdStartAndPartialWarmup() {
        DecisionBolt bolt = new DecisionBolt();
        bolt.setTestDependencies(null, zeroNoiseRng(), null);

        // minBucketPulls mặc định = 10.0
        DecisionBolt.BanditArm arm = DecisionBolt.ARMS[1]; // GIAM50K
        String newBucket = "MEDIUM|NEW_VISITOR|OPT_REL";
        String armCtxKey = DecisionBolt.buildArmContextKey(arm.code, newBucket);

        Map<String, String> globalPulls = Collections.singletonMap("GIAM50K", "100");
        Map<String, String> globalAlphas = Collections.singletonMap("GIAM50K", "40"); // mu_global = 0.40

        // 1. Cold-Start hoàn toàn (ctxPulls = 0) -> phải lùi 100% về mu_global = 0.40
        Map<String, String> ctxPulls = new HashMap<>();
        Map<String, String> ctxAlphas = new HashMap<>();
        double coldRate = bolt.computeBlendedMeanRate(arm, newBucket, globalPulls, globalAlphas, ctxPulls, ctxAlphas);
        assertEquals(0.40, coldRate, 1e-6);

        // 2. Partial Warmup (ctxPulls = 3 < 10, mu_ctx = 2.7/3 = 0.90) -> w = 0.3 -> 0.3*0.90 + 0.7*0.40 = 0.55
        ctxPulls.put(armCtxKey, "3");
        ctxAlphas.put(armCtxKey, "2.7");
        double partialRate = bolt.computeBlendedMeanRate(arm, newBucket, globalPulls, globalAlphas, ctxPulls, ctxAlphas);
        assertEquals(0.55, partialRate, 1e-6);

        // 3. Mature Bucket (ctxPulls = 12 >= 10, mu_ctx = 10.8/12 = 0.90) -> w = 1.0 -> 0.90
        ctxPulls.put(armCtxKey, "12");
        ctxAlphas.put(armCtxKey, "10.8");
        double matureRate = bolt.computeBlendedMeanRate(arm, newBucket, globalPulls, globalAlphas, ctxPulls, ctxAlphas);
        assertEquals(0.90, matureRate, 1e-6);
    }

    @Test
    public void testWeightedRewardByAbandonProbAndEndToEndRedisSync() throws Exception {
        // 1. Kiểm chứng công thức trọng số khử Uplift Bias
        assertEquals(0.05, FeatureBolt.computeWeightedBanditReward(0.15), 1e-4);
        assertEquals(0.525, FeatureBolt.computeWeightedBanditReward(0.50), 1e-4);
        assertEquals(1.00, FeatureBolt.computeWeightedBanditReward(0.85), 1e-4);

        // 2. Chạy luồng tích hợp DecisionBolt (phát voucher + ghi ActiveArmRecord) -> FeatureBolt (checkout weighted reward)
        final InMemoryJedisStub jedisStub = new InMemoryJedisStub();
        JedisPool stubPool = new JedisPool("127.0.0.1", 63997) {
            @Override
            public Jedis getResource() {
                return jedisStub;
            }
        };

        ObjectMapper mapper = new ObjectMapper();
        DecisionBolt decisionBolt = new DecisionBolt();
        decisionBolt.setTestDependencies(stubPool, zeroNoiseRng(), mapper);

        final List<List<Object>> emitted = new ArrayList<>();
        OutputCollector collector = new OutputCollector(null) {
            @Override
            public List<Integer> emit(Tuple anchor, List<Object> tuple) {
                emitted.add(tuple);
                return Collections.singletonList(1);
            }

            @Override
            public void ack(Tuple input) {
            }
        };

        Map<String, Object> conf = new HashMap<>();
        conf.put("decision.holdout_ratio", 0.0);
        decisionBolt.prepare(conf, null, collector);

        // Lưu sẵn ngữ cảnh phiên từ FeatureBolt lên Redis
        DecisionBolt.SessionContext sessCtx = new DecisionBolt.SessionContext(1_500_000, 0.20, 1, true, 16.0);
        jedisStub.setex("bandit_session_ctx:usr_9921_hesitant|sess_weighted_1", 1800, sessCtx.encode());

        Map<String, Object> fields = new HashMap<>();
        fields.put("user_id", "usr_9921_hesitant");
        fields.put("session_id", "sess_weighted_1");
        fields.put("cart_value", 1_500_000);
        fields.put("item_count", 1);
        fields.put("idle_s", 16.0);
        fields.put("last_product_id", "prod_5503");
        fields.put("last_price_vnd", 1_500_000);
        fields.put("p_abandon", 0.50); // Trọng số kỳ vọng = 0.525
        fields.put("model_id", "hybrid-v3");
        fields.put("threshold", 0.65);
        fields.put("margin_rate", 0.25);
        fields.put("trigger", "event_add_to_cart");

        decisionBolt.execute(buildMockTuple(fields));
        assertEquals("DecisionBolt must emit 1 voucher intervention", 1, emitted.size());

        String rawActive = jedisStub.get("bandit_active_arm:usr_9921_hesitant|sess_weighted_1");
        assertNotNull("ActiveArmRecord must be saved in Redis", rawActive);
        DecisionBolt.ActiveArmRecord activeRec = mapper.readValue(rawActive, DecisionBolt.ActiveArmRecord.class);
        assertEquals(0.50, activeRec.p_abandon, 1e-6);
        assertTrue(activeRec.context_bucket.contains("MOBILE_PRICE_SENSITIVE"));

        String ctxKey = DecisionBolt.buildArmContextKey(activeRec.arm_code, activeRec.context_bucket);
        double globalAlphaBefore = Double.parseDouble(jedisStub.hgetAll(DecisionBolt.REDIS_GLOBAL_ALPHA_KEY).get(activeRec.arm_code));
        long globalPullsBefore = Long.parseLong(jedisStub.hgetAll(DecisionBolt.REDIS_GLOBAL_PULLS_KEY).get(activeRec.arm_code));
        double ctxPullsRecorded = Double.parseDouble(jedisStub.hgetAll(DecisionBolt.REDIS_CTX_PULLS_KEY).get(ctxKey));
        assertEquals(1.0, ctxPullsRecorded, 1e-6);

        // 3. Checkout thành công -> FeatureBolt cập nhật phần thưởng trọng số (0.525) cho cả ctx và global
        FeatureBolt featureBolt = new FeatureBolt();
        featureBolt.setTestDependencies(stubPool, mapper);
        double reward = featureBolt.processCheckoutBanditReward(
                jedisStub, "usr_9921_hesitant", "usr_9921_hesitant|sess_weighted_1", 1_500_000
        );
        assertEquals(0.525, reward, 1e-4);

        double ctxAlphaAfter = Double.parseDouble(jedisStub.hgetAll(DecisionBolt.REDIS_CTX_ALPHA_KEY).get(ctxKey));
        double globalAlphaAfter = Double.parseDouble(jedisStub.hgetAll(DecisionBolt.REDIS_GLOBAL_ALPHA_KEY).get(activeRec.arm_code));
        assertEquals(0.525, ctxAlphaAfter, 1e-4);
        assertEquals(globalAlphaBefore + 0.525, globalAlphaAfter, 1e-4);
        assertEquals(globalPullsBefore, Long.parseLong(jedisStub.hgetAll(DecisionBolt.REDIS_GLOBAL_PULLS_KEY).get(activeRec.arm_code)));
        assertEquals("1", jedisStub.hgetAll("bandit_arms_conversions").get(activeRec.arm_code));
        assertEquals("1500000", jedisStub.hgetAll("bandit_arms_revenue_vnd").get(activeRec.arm_code));
        assertNull("Active arm key must be cleaned after checkout reward", jedisStub.get("bandit_active_arm:usr_9921_hesitant|sess_weighted_1"));
    }

    @Test
    public void waitsForHesitationSignalBeforeIssuingVoucher() {
        final InMemoryJedisStub jedisStub = new InMemoryJedisStub();
        JedisPool stubPool = new JedisPool("127.0.0.1", 63998) {
            @Override
            public Jedis getResource() {
                return jedisStub;
            }
        };

        final List<List<Object>> emitted = new ArrayList<>();
        final List<Tuple> acked = new ArrayList<>();
        OutputCollector collector = new OutputCollector(null) {
            @Override
            public List<Integer> emit(Tuple anchor, List<Object> tuple) {
                emitted.add(tuple);
                return Collections.singletonList(1);
            }

            @Override
            public void ack(Tuple input) {
                acked.add(input);
            }
        };

        DecisionBolt bolt = new DecisionBolt();
        bolt.setTestDependencies(stubPool, zeroNoiseRng(), new ObjectMapper());
        Map<String, Object> conf = new HashMap<>();
        conf.put("decision.mode", "active");
        conf.put("decision.holdout_ratio", 0.0);
        conf.put("decision.min_idle_sec", 15.0);
        bolt.prepare(conf, null, collector);

        assertFalse(bolt.hasHesitationSignal("event_add_to_cart", 0.0));
        assertFalse(bolt.hasHesitationSignal("tick_idle", 12.0));
        assertTrue(bolt.hasHesitationSignal("tick_idle", 15.5));
        assertTrue(bolt.hasHesitationSignal("event_remove_cart", 1.0));
        assertTrue(bolt.hasHesitationSignal("event_view", 1.0));

        // 1) Vừa bấm add_to_cart (idle = 0s) và tick 12s (< 15s): chưa phát voucher, không ghi khóa dedup
        Map<String, Object> addFields = new HashMap<>();
        addFields.put("user_id", "usr_9921_hesitant");
        addFields.put("session_id", "sess_wait_1");
        addFields.put("cart_value", 2_490_000);
        addFields.put("item_count", 1);
        addFields.put("idle_s", 0.0);
        addFields.put("last_product_id", "prod_5505");
        addFields.put("last_price_vnd", 2_490_000);
        addFields.put("p_abandon", 0.85);
        addFields.put("model_id", "test-model");
        addFields.put("threshold", 0.40);
        addFields.put("margin_rate", 0.25);
        addFields.put("trigger", "event_add_to_cart");

        bolt.execute(buildMockTuple(addFields));
        Map<String, Object> earlyTickFields = new HashMap<>(addFields);
        earlyTickFields.put("idle_s", 12.0);
        earlyTickFields.put("trigger", "tick_idle");
        bolt.execute(buildMockTuple(earlyTickFields));
        assertEquals(2, acked.size());
        assertEquals(0, emitted.size());
        assertNull(jedisStub.get("intervention_done:usr_9921_hesitant|sess_wait_1"));

        // 2) Sau 15.5 giây đứng im (tick_idle): bật voucher bình thường
        Map<String, Object> tickFields = new HashMap<>(addFields);
        tickFields.put("idle_s", 15.5);
        tickFields.put("trigger", "tick_idle");
        bolt.execute(buildMockTuple(tickFields));

        assertEquals(3, acked.size());
        assertEquals(1, emitted.size());
        assertEquals("intervened", jedisStub.get("intervention_done:usr_9921_hesitant|sess_wait_1"));
    }
}
