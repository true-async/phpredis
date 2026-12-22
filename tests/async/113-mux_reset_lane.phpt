--TEST--
Async mux: a reset connection fails the senders waiting on the lane and the next command reconnects it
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
use function Async\timeout;

$attempt = function (callable $command): string {
    $call = spawn(function () use ($command) {
        try {
            return var_export($command(), true);
        } catch (RedisException $e) {
            return $e->getMessage();
        }
    });
    return await(spawn(function () use ($call) {
        try {
            return await($call, timeout(2000));
        } catch (Async\OperationCanceledException) {
            $call->cancel();
            return 'hangs';
        }
    }));
};

/* The second command is still unread when the server closes, so the close is a
 * reset, not an EOF. The first reply left before it and must be delivered. */
echo "-- reset with a reply in front\n";
$fake = new FakeRedis(function ($conn, $index) {
    if ($index > 0) {
        fwrite($conn, "$4\r\nmine\r\n");
        return;
    }
    delay(100);
    fwrite($conn, "$5\r\nfirst\r\n");
    fclose($conn);
});
$redis = $fake->pool(mux: 1);
$first = spawn(fn () => $attempt(fn () => $redis->get('a')));
delay(30);
$second = spawn(fn () => $attempt(fn () => $redis->get('b')));
echo 'first: ', await($first), "\n";
echo 'second: ', await($second), "\n";
echo 'next: ', $attempt(fn () => $redis->get('c')), "\n";
$fake->stop();

/* The command does not fit the socket buffers, so the reset meets unsent bytes. */
echo "-- reset while sending\n";
$fake = new FakeRedis(function ($conn, $index) {
    if ($index > 0) {
        fwrite($conn, "$4\r\nmine\r\n");
        return;
    }
    delay(50);
    fclose($conn);
});
$redis = $fake->pool(mux: 1);
echo 'set: ', $attempt(fn () => $redis->set('a', str_repeat('x', 32 << 20))), "\n";
echo 'next: ', $attempt(fn () => $redis->get('c')), "\n";
$fake->stop();
echo "Done\n";
?>
--EXPECT--
-- reset with a reply in front
first: 'first'
second: Connection lost on a Redis pool multiplex lane
next: 'mine'
-- reset while sending
set: Connection lost on a Redis pool multiplex lane
next: 'mine'
Done
