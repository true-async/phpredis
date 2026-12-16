--TEST--
Async mux: a dropped idle lane is reconnected before use, and a reply delivered just before the drop is still parsed
--SKIPIF--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';
AsyncRedisPoolTest::skip();
?>
--FILE--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';

use function Async\spawn;
use function Async\await;

$admin = new Redis();
$admin->connect(AsyncRedisPoolTest::host(), AsyncRedisPoolTest::port());
$k = AsyncRedisPoolTest::key('lane');

$attempt = function (string $label, callable $call) {
    try {
        $result = $call();
        echo "$label: ", var_export($result, true), "\n";
    } catch (RedisException $e) {
        echo "$label: ", $e->getMessage(), "\n";
    }
};

/* The lane's address, read from the server: CLIENT ID over the lane itself. */
$laneAddr = function (Redis $redis) use ($admin) {
    $id = await(spawn(fn () => $redis->client('id')));
    foreach ($admin->client('list') as $client) {
        if ((int)$client['id'] === (int)$id) {
            return $client['addr'];
        }
    }

    return null;
};

echo "-- idle lane killed\n";
$redis = AsyncRedisPoolTest::poolFactory(max: 4, mux: 1);
await(spawn(fn () => $redis->set($k, 'v')));
$admin->client('kill', $laneAddr($redis));
await(spawn(function () use ($redis, $k, $attempt) {
    /* The idle lane has no armed poll, so a command picking it first peeks
     * the socket, notices the peer close and reconnects before sending. */
    $attempt('first get', fn () => $redis->get($k));
    $attempt('second get', fn () => $redis->get($k));
    $attempt('third get', fn () => $redis->get($k));
}));

/* Two concurrent senders land on different lanes: a pick takes the lane with the
 * fewest pending replies. Other tests' clients may run in parallel, so the lanes
 * are identified by their own CLIENT ID, not by the server's client list. */
echo "-- every lane killed\n";
$redis = AsyncRedisPoolTest::poolFactory(max: 4, mux: 2);
$lanes = await(spawn(function () use ($redis) {
    $a = spawn(fn () => $redis->client('id'));
    $b = spawn(fn () => $redis->client('id'));
    return array_unique([await($a), await($b)]);
}));
echo "lanes: ", count($lanes), "\n";
foreach ($lanes as $id) {
    $admin->rawCommand('CLIENT', 'KILL', 'ID', (string)$id);
}
for ($i = 0; $i < 4; $i++) {
    await(spawn(function () use ($redis, $k, $attempt, $i) {
        $attempt("get $i", fn () => $redis->get($k) !== false);
    }));
}

/* The reply fills the receive buffer exactly, so the pump reads it and the
 * peer's close in one drain: the sender is resumed after its lane was dropped. */
echo "-- reply and close in one drain\n";
$redis = AsyncRedisPoolTest::poolFactory(max: 4, mux: 1);
$big = AsyncRedisPoolTest::key('lane:big');
$admin->set($big, str_repeat('x', 32753));
$addr = $laneAddr($redis);
$reader = spawn(function () use ($redis, $big) {
    try {
        return strlen($redis->get($big));
    } catch (RedisException $e) {
        return $e->getMessage();
    }
});
$killer = spawn(function () use ($redis, $addr) {
    try {
        return $redis->client('kill', $addr);
    } catch (RedisException $e) {
        return $e->getMessage();
    }
});
echo "reader: ", var_export(await($reader), true), "\n";
await($killer);
await(spawn(function () use ($redis, $big, $attempt) {
    /* Whether the pump saw the close in that drain or not depends on timing:
     * either the lane is already reconnected, or this command finds it dropped. */
    try {
        $after = strlen($redis->get($big)) === 32753;
    } catch (RedisException $e) {
        $after = str_contains($e->getMessage(), 'Connection lost');
    }
    echo "after drop: ", var_export($after, true), "\n";
    $attempt('after reconnect', fn () => strlen($redis->get($big)));
}));

/* Both replies arrive in one drain: the first reader cancels the second, which
 * is already queued to resume with its reply. The second owns its waiter. */
echo "-- cancelled after delivery\n";
$redis = AsyncRedisPoolTest::poolFactory(max: 4, mux: 1);
await(spawn(fn () => $redis->set($k, 'v')));
$cancelled = 0;
for ($n = 0; $n < 50; $n++) {
    $second = null;
    $first = spawn(function () use ($redis, $k, &$second) {
        $value = $redis->get($k);
        $second->cancel();
        return $value;
    });
    $second = spawn(fn () => $redis->get($k));
    await($first);
    try {
        await($second);
    } catch (Async\AsyncCancellation) {
        $cancelled++;
    }
}
echo "cancelled: ", $cancelled > 0 ? 'yes' : 'no', "\n";
await(spawn(fn () => $attempt('lane still works', fn () => $redis->get($k))));

$admin->del($k, $big);
echo "Done\n";
?>
--EXPECT--
-- idle lane killed
first get: 'v'
second get: 'v'
third get: 'v'
-- every lane killed
lanes: 2
get 0: true
get 1: true
get 2: true
get 3: true
-- reply and close in one drain
reader: 32753
after drop: true
after reconnect: 32753
-- cancelled after delivery
cancelled: yes
lane still works: 'v'
Done
