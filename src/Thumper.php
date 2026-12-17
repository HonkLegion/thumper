<?php

declare(strict_types=1);

namespace Thumper;

use Google\Protobuf\Duration;
use Google\Protobuf\GPBEmpty;
use Google\Protobuf\Internal\Message as ProtoMessage;
use Spiral\Goridge\RPC\Codec\ProtobufCodec;
use Spiral\Goridge\RPC\RPCInterface;
use Thumper\Exception\ThumperException;
use Thumper\Proto\BindQueueRequest;
use Thumper\Proto\ConsumerRequest;
use Thumper\Proto\ConsumerStatus;
use Thumper\Proto\DeclareExchangeRequest;
use Thumper\Proto\DeclareQueueRequest;
use Thumper\Proto\PublishRequest;
use Thumper\Proto\Result;
use Thumper\Proto\SetConcurrencyRequest;
use Thumper\Proto\SetWorkersRequest;
use Thumper\Proto\StatusResponse as StatusResponseMessage;
use Thumper\Proto\Table;
use Thumper\Proto\Value;
use Thumper\Proto\ValueList;
use Thumper\Proto\WorkerStatus;

/**
 * @phpstan-import-type StatusResponse from ThumperInterface
 */
class Thumper implements ThumperInterface
{
    private const SERVICE_NAME = 'thumper';

    private readonly RPCInterface $rpc;

    public function __construct(RPCInterface $rpc)
    {
        $this->rpc = $rpc->withServicePrefix(self::SERVICE_NAME)->withCodec(new ProtobufCodec());
    }

    /**
     * @param array<string, mixed> $headers
     */
    public function publish(
        string $exchange,
        string $key,
        string $contentType,
        string $body,
        array $headers = [],
        ?float $timeout = null,
    ): void {
        $request = new PublishRequest();
        $request->setExchange($exchange);
        $request->setKey($key);
        $request->setContentType($contentType);
        $request->setBody($body);
        $request->setHeaders($this->toFields($headers, 'Header'));
        if ($timeout !== null) {
            $request->setTimeout($this->toDuration($timeout));
        }

        $this->callAmqp('Publish', $request);
    }

    /**
     * @return StatusResponse
     */
    public function status(): array
    {
        $response = $this->call('Status', new GPBEmpty(), StatusResponseMessage::class);

        /** @var iterable<string, ConsumerStatus> $consumerStatuses */
        $consumerStatuses = $response->getConsumers();
        /** @var iterable<WorkerStatus> $workerStatuses */
        $workerStatuses = $response->getWorkers();

        $consumers = [];
        foreach ($consumerStatuses as $name => $consumer) {
            $consumers[$name] = [
                'queue' => $consumer->getQueue(),
                'enabled' => $consumer->getEnabled(),
                'running' => $consumer->getRunning(),
                'concurrency' => $consumer->getConcurrency(),
                'prefetch' => $consumer->getPrefetch(),
            ];
        }

        $workers = [];
        foreach ($workerStatuses as $worker) {
            $workers[] = [
                'pid' => (int) $worker->getPid(),
                'status' => (int) $worker->getStatus(),
                'numExecs' => (int) $worker->getNumExecs(),
                'created' => (int) $worker->getCreated(),
                'memoryUsage' => (int) $worker->getMemoryUsage(),
                'CPUPercent' => $worker->getCpuPercent(),
                'command' => $worker->getCommand(),
                'statusStr' => $worker->getStatusStr(),
            ];
        }

        return ['consumers' => $consumers, 'workers' => $workers];
    }

    public function setWorkerCount(int $count): void
    {
        $request = new SetWorkersRequest();
        $request->setWorkers($count);

        $this->call('SetWorkers', $request, GPBEmpty::class);
    }

    public function setConsumerConcurrency(string $name, int $concurrency): void
    {
        $request = new SetConcurrencyRequest();
        $request->setName($name);
        $request->setConcurrency($concurrency);

        $this->call('SetConcurrency', $request, GPBEmpty::class);
    }

    public function enableConsumer(string $name): void
    {
        $request = new ConsumerRequest();
        $request->setName($name);

        $this->call('EnableConsumer', $request, GPBEmpty::class);
    }

    public function disableConsumer(string $name): void
    {
        $request = new ConsumerRequest();
        $request->setName($name);

        $this->call('DisableConsumer', $request, GPBEmpty::class);
    }

    /**
     * @param array<string, mixed> $args
     */
    public function exchangeDeclare(
        string $name,
        string $type,
        bool $durable = false,
        bool $autoDelete = false,
        bool $internal = false,
        bool $noWait = false,
        array $args = [],
        ?float $timeout = null,
    ): void {
        $request = new DeclareExchangeRequest();
        $request->setName($name);
        $request->setKind($type);
        $request->setDurable($durable);
        $request->setAutoDelete($autoDelete);
        $request->setInternal($internal);
        $request->setNoWait($noWait);
        $request->setArgs($this->toFields($args, 'Argument'));
        if ($timeout !== null) {
            $request->setTimeout($this->toDuration($timeout));
        }

        $this->callAmqp('DeclareExchange', $request);
    }

    /**
     * @param array<string, mixed> $args
     */
    public function queueDeclare(
        string $name,
        bool $durable = false,
        bool $autoDelete = false,
        bool $exclusive = false,
        bool $noWait = false,
        array $args = [],
        ?float $timeout = null,
    ): void {
        $request = new DeclareQueueRequest();
        $request->setName($name);
        $request->setDurable($durable);
        $request->setAutoDelete($autoDelete);
        $request->setExclusive($exclusive);
        $request->setNoWait($noWait);
        $request->setArgs($this->toFields($args, 'Argument'));
        if ($timeout !== null) {
            $request->setTimeout($this->toDuration($timeout));
        }

        $this->callAmqp('DeclareQueue', $request);
    }

    /**
     * @param array<string, mixed> $args
     */
    public function bindQueue(
        string $queue,
        string $exchange,
        string $key,
        bool $noWait = false,
        array $args = [],
        ?float $timeout = null,
    ): void {
        $request = new BindQueueRequest();
        $request->setQueue($queue);
        $request->setExchange($exchange);
        $request->setKey($key);
        $request->setNoWait($noWait);
        $request->setArgs($this->toFields($args, 'Argument'));
        if ($timeout !== null) {
            $request->setTimeout($this->toDuration($timeout));
        }

        $this->callAmqp('BindQueue', $request);
    }

    private function toDuration(float $timeout): Duration
    {
        $nanoseconds = $timeout * 1_000_000_000;
        if (!\is_finite($timeout) || $timeout <= 0 || $nanoseconds >= \PHP_INT_MAX) {
            throw new \InvalidArgumentException('Timeout must be positive, finite, and fit in an integer number of nanoseconds');
        }

        $nanoseconds = \max(1, (int) $nanoseconds);

        $duration = new Duration();
        $duration->setSeconds(\intdiv($nanoseconds, 1_000_000_000));
        $duration->setNanos($nanoseconds % 1_000_000_000);

        return $duration;
    }

    /**
     * Calls a RabbitMQ method of the plugin. The plugin reports a RabbitMQ error in the reply.
     *
     * @param non-empty-string $method
     *
     * @throws ThumperException
     */
    private function callAmqp(string $method, ProtoMessage $request): void
    {
        $result = $this->call($method, $request, Result::class);

        if ($result->getKind() === '') {
            return;
        }

        throw ThumperException::create($result->getKind(), $result->getCode(), $result->getReason());
    }

    /**
     * @template T of ProtoMessage
     *
     * @param non-empty-string $method
     * @param class-string<T> $reply
     *
     * @return T
     */
    private function call(string $method, ProtoMessage $request, string $reply): ProtoMessage
    {
        $result = $this->rpc->call($method, $request, $reply);

        \assert($result instanceof $reply);

        return $result;
    }

    /**
     * @param array<mixed, mixed> $map
     *
     * @return array<string, Value>
     */
    private function toFields(array $map, string $label): array
    {
        $fields = [];
        foreach ($map as $key => $value) {
            if (!\is_string($key)) {
                throw new \TypeError("{$label} keys must be strings");
            }

            $fields[$key] = $this->toValue($value, $label);
        }

        return $fields;
    }

    /**
     * Each PHP type maps to one AMQP type, so an int reaches RabbitMQ as an integer
     * and a float as a double. A string that is not valid UTF-8 is sent as bytes,
     * a list array as an AMQP array and any other array as a nested table.
     */
    private function toValue(mixed $value, string $label): Value
    {
        $result = new Value();

        if ($value === null) {
            return $result;
        }

        match (true) {
            \is_bool($value) => $result->setBoolValue($value),
            \is_int($value) => $result->setIntValue($value),
            \is_float($value) => $result->setFloatValue($value),
            \is_string($value) => \preg_match('//u', $value) === 1
                ? $result->setStringValue($value)
                : $result->setBytesValue($value),
            \is_array($value) => \array_is_list($value)
                ? $result->setListValue((new ValueList())->setItems(
                    \array_map(fn(mixed $item): Value => $this->toValue($item, $label), $value),
                ))
                : $result->setTableValue((new Table())->setFields($this->toFields($value, $label))),
            default => throw new \TypeError("{$label} values must be null, scalars or arrays, " . \get_debug_type($value) . ' given'),
        };

        return $result;
    }
}
