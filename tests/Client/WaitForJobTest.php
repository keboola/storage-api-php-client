<?php

declare(strict_types=1);

namespace Keboola\UnitTest\Client;

use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\Psr7\Response;
use Keboola\StorageApi\Client;
use Keboola\StorageApi\ClientException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Failure injection: waitForJob() must stop instead of polling forever when it has no job to follow.
 */
class WaitForJobTest extends TestCase
{
    /**
     * @return iterable<string, array{string|false|null}>
     */
    public static function emptyJobIdProvider(): iterable
    {
        yield 'null' => [null];
        yield 'false' => [false];
        yield 'empty string' => [''];
        yield 'whitespace' => [" \t"];
    }

    #[DataProvider('emptyJobIdProvider')]
    public function testEmptyJobIdIsRejectedBeforeAnyRequest(string|false|null $jobId): void
    {
        // An empty queue makes any HTTP call fail with OutOfBoundsException instead of ClientException.
        $mockHandler = new MockHandler([]);
        $client = $this->createClient($mockHandler);

        try {
            $client->waitForJob($jobId);
            self::fail('ClientException expected');
        } catch (ClientException $e) {
            self::assertSame('Cannot wait for a job: the job id is null, false or blank.', $e->getMessage());
        }
        self::assertNull($mockHandler->getLastRequest());
    }

    /**
     * @return iterable<string, array{string}>
     */
    public static function nonJobResponseProvider(): iterable
    {
        yield 'job list' => ['[{"id":1,"status":"success"}]'];
        yield 'empty list' => ['[]'];
        yield 'object without status' => ['{"id":123}'];
        yield 'object with null id' => ['{"id":null,"status":"processing"}'];
    }

    #[DataProvider('nonJobResponseProvider')]
    public function testPolledResponseThatIsNotASingleJobStopsPolling(string $body): void
    {
        $mockHandler = new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], $body),
        ]);
        $client = $this->createClient($mockHandler);

        try {
            $client->waitForJob(123);
            self::fail('ClientException expected');
        } catch (ClientException $e) {
            self::assertSame(
                'Cannot wait for job "123": the polled response is not a single job with "id" and "status".',
                $e->getMessage(),
            );
        }
        self::assertSame(0, $mockHandler->count());
        self::assertSame('/v2/storage/jobs/123', $mockHandler->getLastRequest()?->getUri()->getPath());
    }

    private function createClient(MockHandler $mockHandler): Client
    {
        return new Client([
            'token' => '123-foo',
            'url' => 'http://example.com',
            'handler' => $mockHandler,
            'jobPollRetryDelay' => static fn(): int => 0,
        ]);
    }
}
