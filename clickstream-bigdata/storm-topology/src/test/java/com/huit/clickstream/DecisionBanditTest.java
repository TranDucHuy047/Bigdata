package com.huit.clickstream;

import org.apache.storm.task.IErrorReporter;
import org.apache.storm.task.OutputCollector;
import org.apache.storm.tuple.Tuple;
import org.apache.storm.tuple.Values;
import org.junit.Test;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.lang.reflect.Proxy;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class DecisionBanditTest {

    @Test
    public void testComputeExpectedValueFormulaConsistent() {
        // EV = pAbandon * thetaSample * cartValue * marginRate - voucherCost
        double ev = DecisionBolt.computeExpectedValue(0.80, 0.70, 2_000_000.0, 0.25, 100_000.0);
        // 0.80 * 0.70 * 2,000,000 * 0.25 - 100,000 = 280,000 - 100,000 = 180,000
        assertEquals(180_000.0, ev, 1e-6);
    }

    @Test
    public void testFallbackSmallCartAppliesThetaSampleInEv() {
        DecisionBolt bolt = new DecisionBolt();
        // Seed cố định + noise = 0 giả lập qua Random subclass trả nextGaussian() = 0.0
        Random zeroNoiseRng = new Random(0L) {
            @Override
            public double nextGaussian() {
                return 0.0;
            }
        };
        bolt.setTestDependencies(null, zeroNoiseRng, null);

        Map<String, String> pulls = new HashMap<>();
        Map<String, String> alphas = new HashMap<>();
        pulls.put("GIAM20K", "100");
        alphas.put("GIAM20K", "40"); // meanRate = 0.40

        // cartValue = 100,000 < 150,000 (minCartVnd của mọi arm -> đi vào nhánh fallback ARMS[0])
        int smallCart = 100_000;
        double pAbandon = 0.80;
        double marginRate = 0.25;
        DecisionBolt.BanditSelection sel = bolt.evaluateBanditArms(pulls, alphas, smallCart, pAbandon, marginRate, 10.0);

        assertEquals("GIAM20K", sel.voucherCode);
        assertEquals(20_000.0, sel.voucherCost, 1e-6);
        assertTrue("Theta sample must remain bounded in [0.35, 1.0]", sel.upliftTheta >= 0.35 && sel.upliftTheta <= 1.0);

        // Kiểm chứng EV trả về có nhân đúng sel.upliftTheta (không bỏ sót thetaSample)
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
        // JedisPool trỏ tới port không mở -> borrowResource ném JedisConnectionException ngay lập tức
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

        Map<String, Object> conf = new HashMap<>();
        bolt.prepare(conf, null, stubCollector);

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

        Tuple mockTuple = (Tuple) Proxy.newProxyInstance(
                Tuple.class.getClassLoader(),
                new Class<?>[]{Tuple.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("getStringByField".equals(name)) return String.valueOf(fields.get(args[0]));
                    if ("getIntegerByField".equals(name)) return ((Number) fields.get(args[0])).intValue();
                    if ("getDoubleByField".equals(name)) return ((Number) fields.get(args[0])).doubleValue();
                    return null;
                }
        );

        bolt.execute(mockTuple);
        assertTrue("DecisionBolt must call collector.fail(input) on Redis error", failed.get());
        assertTrue("DecisionBolt must reportError on Redis error", reportedError.get());
        assertFalse("DecisionBolt must NOT ack tuple when Redis operation fails", acked.get());
    }
}
