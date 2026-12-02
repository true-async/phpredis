--TEST--
Redis::TRUEASYNC_VERSION names the fork release; phpversion() stays upstream's
--SKIPIF--
<?php
require_once __DIR__ . '/inc/async_redis_pool_test.inc';
AsyncRedisPoolTest::skipIfNoRedis();
?>
--FILE--
<?php
var_dump(preg_match('/^\d+\.\d+\.\d+$/', Redis::TRUEASYNC_VERSION) === 1);
var_dump(version_compare(Redis::TRUEASYNC_VERSION, '0.8.3', '>='));
var_dump(Redis::TRUEASYNC_VERSION !== phpversion('redis'));
?>
--EXPECT--
bool(true)
bool(true)
bool(true)
