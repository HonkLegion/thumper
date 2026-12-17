<?php

declare(strict_types=1);

namespace Thumper\Tests;

use Google\Protobuf\GPBEmpty;
use Google\Protobuf\Internal\Message;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\MockObject\MockObject;
use PHPUnit\Framework\TestCase;
use Spiral\Goridge\RPC\Codec\ProtobufCodec;
use Spiral\Goridge\RPC\RPCInterface;
use Thumper\Exception\NotFoundException;
use Thumper\Proto\ConsumerStatus;
use Thumper\Proto\Result;
use Thumper\Proto\StatusResponse;
use Thumper\Proto\WorkerStatus;
use Thumper\Thumper;

final class ThumperTest extends TestCase
{
    /**
     * @param array<string, mixed>|null $request expected request as protobuf JSON without the timeout, null for any
     * @param array{int, int}|null $duration expected timeout as seconds and nanoseconds
     */
    private function rpc(?string $rpcMethod = null, ?array $request = null, ?array $duration = null, ?Result $reply = null): RPCInterface&MockObject
    {
        $rpc = $this->createMock(RPCInterface::class);
        $rpc->method('withServicePrefix')->with('thumper')->willReturnSelf();
        $rpc->method('withCodec')->willReturnSelf();

        if ($rpcMethod === null) {
            $rpc->expects(self::never())->method('call');

            return $rpc;
        }

        $rpc->expects(self::once())->method('call')->with(
            $rpcMethod,
            self::callback(static function (Message $message) use ($request, $duration): bool {
                if ($request === null) {
                    return true;
                }

                $timeout = $message->getTimeout();
                self::assertSame($duration, $timeout === null ? null : [(int) $timeout->getSeconds(), $timeout->getNanos()]);

                // The timeout is compared above. Its JSON form would also need ext-bcmath.
                $message = clone $message;
                $message->clearTimeout();

                /** @var array<string, mixed> $actual */
                $actual = \json_decode($message->serializeToJsonString(), true, flags: \JSON_THROW_ON_ERROR);
                self::assertEquals($request, $actual);

                return true;
            }),
            Result::class,
        )->willReturn($reply ?? new Result());

        return $rpc;
    }

    public function testUsesProtobufCodec(): void
    {
        $rpc = $this->createMock(RPCInterface::class);
        $rpc->expects(self::once())->method('withServicePrefix')->with('thumper')->willReturnSelf();
        $rpc->expects(self::once())->method('withCodec')->with(self::isInstanceOf(ProtobufCodec::class))->willReturnSelf();

        new Thumper($rpc);
    }

    public function testStatus(): void
    {
        $consumer = new ConsumerStatus();
        $consumer->setQueue('orders.queue');
        $consumer->setEnabled(true);
        $consumer->setConcurrency(2);
        $consumer->setPrefetch(10);

        $worker = new WorkerStatus();
        $worker->setPid(42);
        $worker->setStatus(1);
        $worker->setNumExecs(7);
        $worker->setCreated(1_797_325_429_173_000_000);
        $worker->setMemoryUsage(5_000_000_000);
        $worker->setCpuPercent(1.5);
        $worker->setCommand('php consumer.php');
        $worker->setStatusStr('ready');

        $response = new StatusResponse();
        $response->setConsumers(['orders' => $consumer]);
        $response->setWorkers([$worker]);

        $rpc = $this->createMock(RPCInterface::class);
        $rpc->method('withServicePrefix')->willReturnSelf();
        $rpc->method('withCodec')->willReturnSelf();
        $rpc->expects(self::once())->method('call')
            ->with('Status', self::isInstanceOf(GPBEmpty::class), StatusResponse::class)
            ->willReturn($response);

        self::assertSame([
            'consumers' => [
                'orders' => ['queue' => 'orders.queue', 'enabled' => true, 'running' => false, 'concurrency' => 2, 'prefetch' => 10],
            ],
            'workers' => [[
                'pid' => 42,
                'status' => 1,
                'numExecs' => 7,
                'created' => 1_797_325_429_173_000_000,
                'memoryUsage' => 5_000_000_000,
                'CPUPercent' => 1.5,
                'command' => 'php consumer.php',
                'statusStr' => 'ready',
            ]],
        ], (new Thumper($rpc))->status());
    }

    public function testEmptyStatus(): void
    {
        $rpc = $this->createMock(RPCInterface::class);
        $rpc->method('withServicePrefix')->willReturnSelf();
        $rpc->method('withCodec')->willReturnSelf();
        $rpc->method('call')->willReturn(new StatusResponse());

        self::assertSame(['consumers' => [], 'workers' => []], (new Thumper($rpc))->status());
    }

    #[DataProvider('controls')]
    public function testControlRequest(string $method, array $arguments, string $rpcMethod, array $request): void
    {
        $rpc = $this->createMock(RPCInterface::class);
        $rpc->method('withServicePrefix')->willReturnSelf();
        $rpc->method('withCodec')->willReturnSelf();
        $rpc->expects(self::once())->method('call')->with(
            $rpcMethod,
            self::callback(static function (Message $message) use ($request): bool {
                self::assertSame($request, \json_decode($message->serializeToJsonString(), true, flags: \JSON_THROW_ON_ERROR));

                return true;
            }),
            GPBEmpty::class,
        )->willReturn(new GPBEmpty());

        (new Thumper($rpc))->{$method}(...$arguments);
    }

    public static function controls(): iterable
    {
        yield 'workers' => ['setWorkerCount', [3], 'SetWorkers', ['workers' => 3]];
        yield 'concurrency' => ['setConsumerConcurrency', ['orders', 4], 'SetConcurrency', ['name' => 'orders', 'concurrency' => 4]];
        yield 'enable' => ['enableConsumer', ['orders'], 'EnableConsumer', ['name' => 'orders']];
        yield 'disable' => ['disableConsumer', ['orders'], 'DisableConsumer', ['name' => 'orders']];
    }

    #[DataProvider('payloads')]
    public function testTimeoutPayload(string $method, array $arguments, string $rpcMethod, array $request, ?float $timeout, ?array $duration): void
    {
        (new Thumper($this->rpc($rpcMethod, $request, $duration)))->{$method}(...[...$arguments, 'timeout' => $timeout]);
    }

    /**
     * Requests as protobuf JSON: default values are left out, bytes are base64.
     */
    public static function operations(): iterable
    {
        $body = \base64_encode('body');

        yield 'publish' => ['publish', ['orders', 'created', 'text/plain', 'body'], 'Publish', [
            'exchange' => 'orders', 'key' => 'created', 'contentType' => 'text/plain', 'body' => $body,
        ]];
        yield 'exchange' => ['exchangeDeclare', ['orders', 'direct'], 'DeclareExchange', [
            'name' => 'orders', 'kind' => 'direct',
        ]];
        yield 'queue' => ['queueDeclare', ['orders'], 'DeclareQueue', [
            'name' => 'orders',
        ]];
        yield 'binding' => ['bindQueue', ['orders', 'events', 'created'], 'BindQueue', [
            'queue' => 'orders', 'exchange' => 'events', 'key' => 'created',
        ]];
        yield 'publish headers' => ['publish', ['orders', 'created', 'text/plain', 'body', ['x-id' => '123']], 'Publish', [
            'exchange' => 'orders', 'key' => 'created', 'contentType' => 'text/plain', 'body' => $body, 'headers' => ['x-id' => ['stringValue' => '123']],
        ]];
        yield 'exchange args' => ['exchangeDeclare', ['orders', 'topic', true, true, true, true, ['alternate-exchange' => 'fallback']], 'DeclareExchange', [
            'name' => 'orders', 'kind' => 'topic', 'durable' => true, 'autoDelete' => true, 'internal' => true, 'noWait' => true, 'args' => ['alternate-exchange' => ['stringValue' => 'fallback']],
        ]];
        yield 'queue args' => ['queueDeclare', ['orders', true, true, true, true, ['x-message-ttl' => 1000]], 'DeclareQueue', [
            'name' => 'orders', 'durable' => true, 'autoDelete' => true, 'exclusive' => true, 'noWait' => true, 'args' => ['x-message-ttl' => ['intValue' => '1000']],
        ]];
        yield 'binding args' => ['bindQueue', ['orders', 'events', 'created', true, ['x-match' => 'all']], 'BindQueue', [
            'queue' => 'orders', 'exchange' => 'events', 'key' => 'created', 'noWait' => true, 'args' => ['x-match' => ['stringValue' => 'all']],
        ]];
    }

    public static function payloads(): iterable
    {
        foreach (self::operations() as $name => $operation) {
            foreach (['default' => [null, null], 'seconds' => [2.5, [2, 500_000_000]], 'fraction' => [0.000001, [0, 1000]], 'subnanosecond' => [1e-12, [0, 1]]] as $case => [$timeout, $duration]) {
                yield "{$name} {$case}" => [...$operation, $timeout, $duration];
            }
        }
    }

    #[DataProvider('operations')]
    public function testOmittedTimeout(string $method, array $arguments, string $rpcMethod, array $request): void
    {
        (new Thumper($this->rpc($rpcMethod, $request)))->{$method}(...$arguments);
    }

    #[DataProvider('invalidTimeouts')]
    public function testInvalidTimeout(string $method, array $arguments, float $timeout): void
    {
        $this->expectException(\InvalidArgumentException::class);

        (new Thumper($this->rpc()))->{$method}(...[...$arguments, 'timeout' => $timeout]);
    }

    public static function invalidTimeouts(): iterable
    {
        foreach (self::operations() as $name => [$method, $arguments]) {
            foreach ([0.0, -1.0, \INF, -\INF, \NAN, \PHP_FLOAT_MAX, \PHP_INT_MAX / 1_000_000_000] as $index => $timeout) {
                yield "{$name} {$index}" => [$method, $arguments, $timeout];
            }
        }
    }

    #[DataProvider('operations')]
    public function testErrorReplyIsMapped(string $method, array $arguments, string $rpcMethod): void
    {
        $reply = new Result();
        $reply->setKind('amqp');
        $reply->setCode(404);
        $reply->setReason('missing');

        $this->expectException(NotFoundException::class);
        $this->expectExceptionCode(404);

        (new Thumper($this->rpc($rpcMethod, reply: $reply)))->{$method}(...$arguments);
    }

    /**
     * Each PHP type keeps its own AMQP type. An int must not turn into a float,
     * RabbitMQ ignores a float in x-opt-delivery-time and delivers the message at once.
     */
    public function testHeaderTypes(): void
    {
        $headers = [
            'x-opt-delivery-time' => 1797325429173,
            'float' => 1.0,
            'bool' => true,
            'null' => null,
            'string' => 'žluť',
            'binary' => "\xff\xfe",
            'list' => [1, 'a', 2.5],
            'empty' => [],
            'table' => ['count' => 3, 'nested' => ['ok' => false]],
        ];

        $rpc = $this->rpc('Publish', [
            'body' => \base64_encode("\x00\xff"),
            'headers' => [
                'x-opt-delivery-time' => ['intValue' => '1797325429173'],
                'float' => ['floatValue' => 1.0],
                'bool' => ['boolValue' => true],
                'null' => [],
                'string' => ['stringValue' => 'žluť'],
                'binary' => ['bytesValue' => \base64_encode("\xff\xfe")],
                'list' => ['listValue' => ['items' => [['intValue' => '1'], ['stringValue' => 'a'], ['floatValue' => 2.5]]]],
                'empty' => ['listValue' => []],
                'table' => ['tableValue' => ['fields' => [
                    'count' => ['intValue' => '3'],
                    'nested' => ['tableValue' => ['fields' => ['ok' => ['boolValue' => false]]]],
                ]]],
            ],
        ]);

        (new Thumper($rpc))->publish('', '', '', "\x00\xff", $headers);
    }

    #[DataProvider('invalidHeaders')]
    public function testInvalidHeaders(array $headers): void
    {
        $this->expectException(\TypeError::class);

        (new Thumper($this->rpc()))->publish('orders', 'created', 'text/plain', 'body', $headers);
    }

    public static function invalidHeaders(): iterable
    {
        yield 'integer key' => [[5 => 'a', 'b' => 'c']];
        yield 'nested integer key' => [['table' => ['a' => 1, 5 => 2]]];
        yield 'object' => [['object' => new \stdClass()]];
        yield 'nested object' => [['list' => [new \stdClass()]]];
    }
}
