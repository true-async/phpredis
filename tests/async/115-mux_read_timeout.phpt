--TEST--
Async mux: read_timeout bounds the wait for a reply on a lane
--SKIPIF--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';
AsyncRedisPoolTest::skipIfNoAsync();
AsyncRedisPoolTest::skipIfNoRedis();
?>
--FILE--
<?php
require_once __DIR__ . '/inc/fake_redis.inc';

use function Async\spawn;
use function Async\await;
use function Async\delay;

$attempt = function (callable $command): string {
    $start = hrtime(true);
    try {
        $result = var_export($command(), true);
    } catch (RedisException $e) {
        $result = preg_replace('/ to 127.*/', '', $e->getMessage());
    }
    $ms = (hrtime(true) - $start) / 1e6;
    return $result . ($ms < 190 ? ', early' : ($ms < 700 ? ', in time' : ', late'));
};

/* The first connection answers its first request after 1 s, the others at once. */
$stalled = function ($conn, $index) {
    if ($index === 0) {
        delay(1000);
    }
    @fwrite($conn, "$4\r\nmine\r\n");
};

foreach (['constructor', 'setOption'] as $source) {
    echo "-- $source\n";
    $fake = new FakeRedis($stalled);
    $redis = $fake->pool(mux: 1, options: $source === 'constructor' ? ['readTimeout' => 0.2] : []);
    if ($source === 'setOption') {
        $redis->setOption(Redis::OPT_READ_TIMEOUT, 0.2);
    }
    echo 'stalled: ', await(spawn(fn () => $attempt(fn () => $redis->get('a')))), "\n";
    /* A new connection: the late reply must not answer this one. */
    echo 'next: ', var_export(await(spawn(fn () => $redis->get('b'))), true), "\n";
    delay(900);
    echo 'after the late reply: ', var_export(await(spawn(fn () => $redis->get('c'))), true), "\n";
    $fake->stop();
}

/* Like a blocking read, the timeout runs from the last bytes received: a long
 * reply that keeps arriving is not cut. */
echo "-- slow but moving\n";
$fake = new FakeRedis(function ($conn) {
    foreach (["$8\r\nab", 'cd', 'ef', "gh\r\n"] as $part) {
        delay(110);
        @fwrite($conn, $part);
    }
});
$redis = $fake->pool(mux: 1, options: ['readTimeout' => 0.2]);
echo 'reply: ', await(spawn(fn () => $attempt(fn () => $redis->get('a')))), "\n";
$fake->stop();

/* A busy worker, before the command is sent and after the reply arrived: Redis
 * itself is never slow. */
echo "-- busy worker\n";
$busy = function (): void {
    for ($end = hrtime(true) + 400e6; hrtime(true) < $end;);
};
$busyServer = false;
$fake = new FakeRedis(function ($conn) use ($busy, &$busyServer) {
    fwrite($conn, "$4\r\nmine\r\n");
    if ($busyServer) {
        $busy();
    }
});
$redis = $fake->pool(mux: 1, options: ['readTimeout' => 0.2]);
$reader = spawn(fn () => $attempt(fn () => $redis->get('a')));
spawn($busy);
echo 'before sending: ', await($reader), "\n";
$busyServer = true;
echo 'after the reply: ', await(spawn(fn () => $attempt(fn () => $redis->get('a')))), "\n";
$fake->stop();

echo "-- no read timeout\n";
$fake = new FakeRedis(function ($conn) {
    delay(400);
    @fwrite($conn, "$4\r\nmine\r\n");
});
$redis = $fake->pool(mux: 1);
echo 'reply: ', await(spawn(fn () => $attempt(fn () => $redis->get('a')))), "\n";
$fake->stop();
echo "Done\n";
?>
--EXPECT--
-- constructor
stalled: read error on connection, in time
next: 'mine'
after the late reply: 'mine'
-- setOption
stalled: read error on connection, in time
next: 'mine'
after the late reply: 'mine'
-- slow but moving
reply: 'abcdefgh', in time
-- busy worker
before sending: 'mine', in time
after the reply: 'mine', in time
-- no read timeout
reply: 'mine', in time
Done
