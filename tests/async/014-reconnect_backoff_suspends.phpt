--TEST--
Async: the reconnect backoff suspends only the coroutine that reconnects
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

/* Serves one request per connection and closes it, as a server or a proxy does
 * with an idle one. */
$serveOnce = function ($conn) {
    fwrite($conn, "$4\r\nmine\r\n");
    fclose($conn);
};

$client = function (FakeRedis $fake, bool $pooled) {
    $redis = $pooled ? $fake->pool() : new Redis(['host' => '127.0.0.1', 'port' => $fake->port]);
    $redis->setOption(Redis::OPT_BACKOFF_ALGORITHM, Redis::BACKOFF_ALGORITHM_CONSTANT);
    $redis->setOption(Redis::OPT_BACKOFF_BASE, 300);
    $redis->setOption(Redis::OPT_BACKOFF_CAP, 300);
    $redis->setOption(Redis::OPT_MAX_RETRIES, 3);
    return $redis;
};

/* Runs $command beside a ticker; reports the outcome, how long it took and
 * whether the ticker was ever held up. */
$measure = function (callable $command, ?int $cancelAfter = null): string {
    $ticker = spawn(function () {
        $longest = 0;
        for ($last = hrtime(true); ; $last = $now) {
            try {
                delay(10);
            } catch (Async\AsyncCancellation) {
                return $longest;
            }
            $now = hrtime(true);
            $longest = max($longest, $now - $last);
        }
    });
    delay(20);
    $start = hrtime(true);
    $call = spawn(function () use ($command) {
        try {
            return var_export($command(), true);
        } catch (Throwable $e) {
            return get_class($e) . ': ' . $e->getMessage();
        }
    });
    if ($cancelAfter !== null) {
        delay($cancelAfter);
        $call->cancel(new Async\AsyncCancellation('client left'));
    }
    $result = await($call);
    $ms = (hrtime(true) - $start) / 1e6;
    $ticker->cancel();
    $frozen = await($ticker) / 1e6 > 150;

    return $result . ', after ' . round($ms / 300) . ' backoff(s), worker '
        . ($frozen ? 'frozen' : 'running');
};

foreach (['pooled' => true, 'unpooled' => false] as $kind => $pooled) {
    echo "-- $kind\n";
    $fake = new FakeRedis($serveOnce);
    $redis = $client($fake, $pooled);
    $get = fn () => $redis->get('k');

    echo 'fresh: ', $measure($get), "\n";
    echo 'stale: ', $measure($get), "\n";
    $fake->stop();
    echo 'server gone: ', $measure($get), "\n";

    $fake = new FakeRedis($serveOnce);
    $redis = $client($fake, $pooled);
    $redis->setOption(Redis::OPT_BACKOFF_BASE, 3000);
    $redis->setOption(Redis::OPT_BACKOFF_CAP, 3000);
    $get = fn () => $redis->get('k');
    $measure($get);
    $port = $fake->port;
    $fake->stop();
    echo 'cancelled: ', $measure($get, cancelAfter: 100), "\n";

    /* The client is not left unusable by the cancelled reconnect. */
    try {
        await(spawn($get));
    } catch (RedisException $e) {
        echo 'then: ', $e->getMessage() === "Redis server 127.0.0.1:$port went away"
            || $e->getMessage() === 'Redis pool: failed to acquire connection' ? 'connects anew' : $e->getMessage(), "\n";
    }
}
echo "Done\n";
?>
--EXPECT--
-- pooled
fresh: 'mine', after 0 backoff(s), worker running
stale: 'mine', after 0 backoff(s), worker running
server gone: RedisException: Connection lost, after 2 backoff(s), worker running
cancelled: Async\AsyncCancellation: client left, after 0 backoff(s), worker running
then: connects anew
-- unpooled
fresh: 'mine', after 0 backoff(s), worker running
stale: 'mine', after 1 backoff(s), worker running
server gone: RedisException: Connection lost, after 3 backoff(s), worker running
cancelled: Async\AsyncCancellation: client left, after 0 backoff(s), worker running
then: connects anew
Done
