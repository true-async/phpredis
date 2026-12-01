--TEST--
Async pool: a dead link bound to a coroutine is replaced on its next command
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

/* max 1: the replacement must not wait for the slot the dead link holds. */
$redis = AsyncRedisPoolTest::poolFactory(max: 1);
$pool = $redis->getPool();
$k = AsyncRedisPoolTest::key('deadlink');

$admin = new Redis();
$admin->connect(AsyncRedisPoolTest::host(), AsyncRedisPoolTest::port());

/* Kills only the link the current coroutine holds, so parallel tests survive.
 * Inside MULTI the id must be read beforehand: CLIENT ID would only be queued. */
$killOwnLink = function (?int $id = null) use ($redis, $admin) {
    $id ??= $redis->rawCommand('CLIENT', 'ID');
    $admin->rawCommand('CLIENT', 'KILL', 'ID', (string)$id);
};

$attempt = function (string $label, callable $call) {
    try {
        $result = $call();
        echo "$label: ", var_export($result, true), "\n";
    } catch (RedisException $e) {
        echo "$label: ", $e->getMessage(), "\n";
    }
};

$cases = [
    'watch' => function () use ($redis, $k, $killOwnLink, $attempt) {
        $redis->set($k, 'watched');
        $redis->watch($k);
        $killOwnLink();
        $attempt('failing get', fn () => $redis->get($k));
        $attempt('next get', fn () => $redis->get($k));
        $redis->del($k);
    },
    'no retries' => function () use ($redis, $k, $killOwnLink, $attempt) {
        $redis->setOption(Redis::OPT_MAX_RETRIES, 0);
        $redis->ping();
        $killOwnLink();
        $attempt('failing set', fn () => $redis->set($k, 'v'));
        $attempt('next ping', fn () => $redis->ping());
        $redis->setOption(Redis::OPT_MAX_RETRIES, 10);
    },
    'selected db' => function () use ($redis, $k, $killOwnLink, $attempt) {
        $redis->setOption(Redis::OPT_MAX_RETRIES, 0);
        $redis->select(3);
        $redis->set($k, 'db3');
        $killOwnLink();
        $attempt('failing get', fn () => $redis->get($k));
        $attempt('next get', fn () => $redis->get($k));
        $redis->del($k);
        $redis->select(0);
        $redis->setOption(Redis::OPT_MAX_RETRIES, 10);
    },
    'multi exec' => function () use ($redis, $k, $killOwnLink, $attempt) {
        $id = $redis->rawCommand('CLIENT', 'ID');
        $redis->multi();
        $redis->set($k, 'v');
        $killOwnLink($id);
        $attempt('failing exec', fn () => $redis->exec());
        $attempt('next ping', fn () => $redis->ping());
    },
    'close' => function () use ($redis, $attempt) {
        $redis->ping();
        $redis->close();
        $attempt('ping after close', fn () => $redis->ping());
    },
];

foreach ($cases as $name => $case) {
    echo "-- $name\n";
    await(spawn($case));
    echo "active after: ", $pool->activeCount(), "\n";
}

/* The link dies inside a subscribe callback: the loop still reads it, so it is
 * kept until subscribe() returns, and only then replaced. */
echo "-- subscribe\n";
$channel = AsyncRedisPoolTest::key('deadlink:chan');
$subscriber = spawn(function () use ($redis, $channel, $attempt) {
    $redis->setOption(Redis::OPT_MAX_RETRIES, 0);
    $attempt('subscribe', fn () => $redis->subscribe([$channel], function ($r) use ($attempt) {
        $r->close();
        $attempt('ping in callback', fn () => $r->ping());
    }));
    $attempt('ping after subscribe', fn () => $redis->ping());
    $redis->setOption(Redis::OPT_MAX_RETRIES, 10);
});
spawn(function () use ($admin, $channel) {
    Async\delay(100);
    $admin->publish($channel, 'm');
});
await($subscriber);
echo "active after: ", $pool->activeCount(), "\n";

/* unsubscribe() inside the callback empties subs[], but the loop reads the link
 * again after the callback: it must not go back to the pool, where another
 * coroutine could take it and get it destroyed. */
echo "-- unsubscribe in callback\n";
$subscriber = spawn(function () use ($redis, $channel, $attempt) {
    $attempt('subscribe', fn () => $redis->subscribe([$channel], function ($r) use ($channel) {
        $r->unsubscribe([$channel]);
        Async\delay(300);
        echo "callback returns\n";
    }));
});
$other = spawn(function () use ($redis, $killOwnLink, $attempt) {
    Async\delay(150);
    $redis->setOption(Redis::OPT_MAX_RETRIES, 0);
    $killOwnLink();
    $attempt('other failing ping', fn () => $redis->ping());
    $attempt('other ping', fn () => $redis->ping());
    $redis->setOption(Redis::OPT_MAX_RETRIES, 10);
});
spawn(function () use ($admin, $channel) {
    Async\delay(50);
    $admin->publish($channel, 'm');
});
await($subscriber);
await($other);
echo "active after: ", $pool->activeCount(), "\n";

/* Waiting for the replacement is cancelled: the DB selected on the dead link
 * must still be selected on the link the coroutine gets afterwards. */
echo "-- cancelled replacement\n";
$admin->select(3);
$admin->set($k, 'db3');
$admin->select(0);
$redis->setOption(Redis::OPT_MAX_RETRIES, 0);

$owner = spawn(function () use ($redis, $k, $killOwnLink, $attempt) {
    $redis->select(3);
    $killOwnLink();
    $attempt('failing get', fn () => $redis->get($k));
    Async\delay(50);
    try {
        $redis->get($k);
        echo "replacement was not awaited\n";
    } catch (RedisException $e) {
        echo "replacement cancelled: ", var_export($e->getPrevious() instanceof Async\AsyncCancellation, true), "\n";
    }
    Async\delay(300);
    $attempt('next get', fn () => $redis->get($k));
    echo "db: ", $redis->getDBNum(), "\n";
    $redis->del($k);
    $redis->select(0);
});
$holder = spawn(function () use ($redis) {
    Async\delay(20);
    $redis->select(5);
    Async\delay(200);
    $redis->select(0);
});
spawn(function () use ($owner) {
    Async\delay(120);
    $owner->cancel();
});
await($owner);
await($holder);
$redis->setOption(Redis::OPT_MAX_RETRIES, 10);
echo "active after: ", $pool->activeCount(), "\n";

echo "Done\n";
?>
--EXPECT--
-- watch
failing get: Connection lost and socket is in MULTI/watching mode
next get: 'watched'
active after: 0
-- no retries
failing set: Connection lost
next ping: true
active after: 0
-- selected db
failing get: Connection lost
next get: 'db3'
active after: 0
-- multi exec
failing exec: Connection lost and socket is in MULTI/watching mode
next ping: true
active after: 0
-- close
ping after close: true
active after: 0
-- subscribe
ping in callback: Connection closed
subscribe: Connection closed
ping after subscribe: true
active after: 0
-- unsubscribe in callback
callback returns
subscribe: true
other failing ping: Connection lost
other ping: true
active after: 0
-- cancelled replacement
failing get: Connection lost
replacement cancelled: true
next get: 'db3'
db: 3
active after: 0
Done
