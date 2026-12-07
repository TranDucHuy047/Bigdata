const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');

const {
  createClickstreamApp,
  validateAndNormalizeClickstreamPayload
} = require('../server');

function makeTempApp(opts = {}) {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), 'clickstream-api-test-'));
  const appBundle = createClickstreamApp({
    bronzeDir: path.join(tmpRoot, 'bronze'),
    goldDir: path.join(tmpRoot, 'gold'),
    mlflowRegistryPath: path.join(tmpRoot, 'mlflow', 'registry.json'),
    usersDbPath: path.join(tmpRoot, 'users_db.json'),
    kafkaSpoolPath: path.join(tmpRoot, 'kafka_fallback_spool.jsonl'),
    kafkaRetryBaseDelayMs: 0,
    ...opts
  });
  return { tmpRoot, ...appBundle };
}

test('validateAndNormalizeClickstreamPayload rejects negative price_vnd, NaN dwell_ms and invalid action', () => {
  const badPrice = validateAndNormalizeClickstreamPayload({
    action: 'add_to_cart',
    user_id: 'usr_1',
    session_id: 'sess_1',
    price_vnd: -50000
  });
  assert.equal(badPrice.valid, false);

  const badDwell = validateAndNormalizeClickstreamPayload({
    action: 'view',
    user_id: 'usr_1',
    session_id: 'sess_1',
    dwell_ms: 'NaN'
  });
  assert.equal(badDwell.valid, false);

  const badAction = validateAndNormalizeClickstreamPayload({
    action: 'drop_database',
    user_id: 'usr_1',
    session_id: 'sess_1'
  });
  assert.equal(badAction.valid, false);

  const badPipe = validateAndNormalizeClickstreamPayload({
    action: 'view',
    user_id: 'usr|1',
    session_id: 'sess_1'
  });
  assert.equal(badPipe.valid, false);
});

test('POST /api/clickstream returns 400 on invalid payload and 200 + writes async bronze on valid payload', async () => {
  const sentToKafka = [];
  const { server, tmpRoot } = makeTempApp({
    kafkaSendFn: async (msg) => {
      sentToKafka.push(msg);
    }
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  const baseUrl = `http://127.0.0.1:${port}`;

  try {
    const badRes = await fetch(`${baseUrl}/api/clickstream`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ action: 'add_to_cart', price_vnd: -100, dwell_ms: 1000 })
    });
    assert.equal(badRes.status, 400);
    const badJson = await badRes.json();
    assert.equal(badJson.success, false);
    assert.equal(sentToKafka.length, 0);

    const goodRes = await fetch(`${baseUrl}/api/clickstream`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        user_id: 'usr_test_01',
        session_id: 'sess_test_01',
        action: 'add_to_cart',
        product_id: 'prod_5503',
        price_vnd: 1200000,
        quantity: 2,
        dwell_ms: 4200
      })
    });
    assert.equal(goodRes.status, 200);
    const goodJson = await goodRes.json();
    assert.equal(goodJson.success, true);
    assert.equal(goodJson.kafka_delivered, true);
    assert.equal(sentToKafka.length, 1);

    const bronzeFiles = fs.readdirSync(path.join(tmpRoot, 'bronze'));
    assert.equal(bronzeFiles.length, 1);
    const bronzeContent = fs.readFileSync(path.join(tmpRoot, 'bronze', bronzeFiles[0]), 'utf8');
    assert.match(bronzeContent, /usr_test_01/);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});

test('POST /api/clickstream retries Kafka failure, spools fallback and returns 503 (never success:true)', async () => {
  let attempts = 0;
  const { server, tmpRoot } = makeTempApp({
    kafkaMaxRetries: 3,
    kafkaSendFn: async () => {
      attempts++;
      throw new Error('Broker unreachable');
    }
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;

  try {
    const res = await fetch(`http://127.0.0.1:${port}/api/clickstream`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        user_id: 'usr_fail_test',
        session_id: 'sess_fail',
        action: 'view',
        price_vnd: 500000
      })
    });
    assert.equal(res.status, 503);
    const data = await res.json();
    assert.equal(data.success, false);
    assert.equal(data.kafka_delivered, false);
    assert.equal(data.fallback_spooled, true);
    assert.equal(attempts, 3);

    const spoolText = fs.readFileSync(path.join(tmpRoot, 'kafka_fallback_spool.jsonl'), 'utf8');
    assert.match(spoolText, /Broker unreachable/);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});

test('POST /api/clickstream enforces rate limit and returns HTTP 429', async () => {
  const { server, tmpRoot } = makeTempApp({
    rateLimitWindowMs: 5000,
    rateLimitMaxRequests: 2,
    kafkaSendFn: async () => {}
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;

  try {
    for (let i = 0; i < 2; i++) {
      const ok = await fetch(`http://127.0.0.1:${port}/api/clickstream`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ user_id: 'usr_rl', session_id: 's1', action: 'view', price_vnd: 1000 })
      });
      assert.equal(ok.status, 200);
    }
    const blocked = await fetch(`http://127.0.0.1:${port}/api/clickstream`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ user_id: 'usr_rl', session_id: 's1', action: 'view', price_vnd: 1000 })
    });
    assert.equal(blocked.status, 429);
    const body = await blocked.json();
    assert.equal(body.success, false);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});

test('replayKafkaFallbackSpool drains spooled events when Kafka recovers', async () => {
  let kafkaUp = false;
  const delivered = [];
  const { server, tmpRoot, replayKafkaFallbackSpool } = makeTempApp({
    kafkaMaxRetries: 1,
    kafkaSendFn: async (msg) => {
      if (!kafkaUp) throw new Error('Kafka down');
      delivered.push(msg.event);
    }
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;

  try {
    // 1. Gửi 2 sự kiện khi Kafka sập -> đều bị 503 và rơi vào fallback spool
    for (let i = 1; i <= 2; i++) {
      const res = await fetch(`http://127.0.0.1:${port}/api/clickstream`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ user_id: `usr_spool_${i}`, session_id: 's_spool', action: 'add_to_cart', price_vnd: 500000 })
      });
      assert.equal(res.status, 503);
    }

    const spoolPath = path.join(tmpRoot, 'kafka_fallback_spool.jsonl');
    assert.equal(fs.existsSync(spoolPath), true);

    // 2. Kafka phục hồi -> worker replay đẩy bù sạch 2 sự kiện và xóa spool
    kafkaUp = true;
    const replayRes = await replayKafkaFallbackSpool();
    assert.equal(replayRes.replayed, 2);
    assert.equal(replayRes.remaining, 0);
    assert.equal(delivered.length, 2);
    assert.equal(fs.existsSync(spoolPath), false);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});

test('/api/auth/register stores scrypt hash and /api/auth/login rejects empty or wrong password', async () => {
  const { server, tmpRoot } = makeTempApp({
    kafkaSendFn: async () => {}
  });

  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  const baseUrl = `http://127.0.0.1:${port}`;

  try {
    const regRes = await fetch(`${baseUrl}/api/auth/register`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        full_name: 'Tester Bảo Mật',
        username: 'sec_tester',
        email: 'sec@example.com',
        password: 'MyStrongPassword99'
      })
    });
    assert.equal(regRes.status, 200);
    const regData = await regRes.json();
    assert.equal(regData.success, true);
    assert.equal(regData.user.password, undefined);
    assert.equal(regData.user.password_hash, undefined);

    const dbText = fs.readFileSync(path.join(tmpRoot, 'users_db.json'), 'utf8');
    assert.doesNotMatch(dbText, /MyStrongPassword99/);
    assert.match(dbText, /scrypt\$/);

    // Gửi password rỗng (kể cả kèm quick_switch: true) phải bị chặn 400
    const emptyPwRes = await fetch(`${baseUrl}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ identifier: 'sec_tester', password: '', quick_switch: true })
    });
    assert.equal(emptyPwRes.status, 400);

    // Gửi sai mật khẩu phải bị chặn 401
    const wrongPwRes = await fetch(`${baseUrl}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ identifier: 'sec_tester', password: 'wrong' })
    });
    assert.equal(wrongPwRes.status, 401);

    // Gửi đúng mật khẩu -> 200
    const okLoginRes = await fetch(`${baseUrl}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ identifier: 'sec_tester', password: 'MyStrongPassword99' })
    });
    assert.equal(okLoginRes.status, 200);
    const loginData = await okLoginRes.json();
    assert.equal(loginData.user.password_hash, undefined);
  } finally {
    await new Promise((resolve) => server.close(resolve));
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
});
