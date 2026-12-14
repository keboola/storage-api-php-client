<?php

declare(strict_types=1);

namespace Keboola\UnitTest\Client;

use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Response;
use Keboola\StorageApi\BranchAwareClient;
use Keboola\StorageApi\Client;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;

/**
 * Wire format of the X-KBC-ProjectId header (DMD-3511): a bearer client with a project id sends
 * the header on every request, including branch-aware and job-polling ones; a bearer without a
 * project id and a storage-token client never send it.
 */
final class ClientProjectIdHeaderTest extends TestCase
{
    private ?RequestInterface $sentRequest = null;

    private function lastRequest(): RequestInterface
    {
        self::assertNotNull($this->sentRequest);
        return $this->sentRequest;
    }

    public function testBearerWithProjectIdSendsHeaderOnEveryRequest(): void
    {
        $client = $this->createClient([
            'authType' => Client::AUTH_TYPE_BEARER,
            'projectId' => 123,
        ]);

        $client->apiGet('tokens/verify');
        $this->assertSame('123', $this->lastRequest()->getHeaderLine(Client::PROJECT_ID_HEADER));
        $this->assertSame('Bearer token', $this->lastRequest()->getHeaderLine('Authorization'));

        // job polling goes through the same request path
        $this->sentRequest = null;
        $client->getJob(1);
        $this->assertSame('123', $this->lastRequest()->getHeaderLine(Client::PROJECT_ID_HEADER));
    }

    public function testBranchAwareBearerClientSendsHeader(): void
    {
        $client = new BranchAwareClient(456, $this->config([
            'authType' => Client::AUTH_TYPE_BEARER,
            'projectId' => 123,
        ]));

        $client->apiGet('tokens/verify');
        $this->assertSame('123', $this->lastRequest()->getHeaderLine(Client::PROJECT_ID_HEADER));
        $this->assertSame('/v2/storage/branch/456/tokens/verify', $this->lastRequest()->getUri()->getPath());
    }

    public function testBearerWithoutProjectIdSendsNoHeader(): void
    {
        $client = $this->createClient(['authType' => Client::AUTH_TYPE_BEARER]);

        $client->apiGet('tokens/verify');
        $this->assertSame('Bearer token', $this->lastRequest()->getHeaderLine('Authorization'));
        $this->assertFalse($this->lastRequest()->hasHeader(Client::PROJECT_ID_HEADER));
    }

    public function testStorageTokenNeverSendsHeader(): void
    {
        $client = $this->createClient(['projectId' => 123]);

        $client->apiGet('tokens/verify');
        $this->assertSame('token', $this->lastRequest()->getHeaderLine('X-StorageApi-Token'));
        $this->assertFalse($this->lastRequest()->hasHeader(Client::PROJECT_ID_HEADER));
    }

    public function testInvalidProjectIdRejected(): void
    {
        $this->expectException(\InvalidArgumentException::class);
        $this->createClient(['authType' => Client::AUTH_TYPE_BEARER, 'projectId' => 0]);
    }

    /**
     * @param array<string, mixed> $extraConfig
     */
    private function createClient(array $extraConfig): Client
    {
        return new Client($this->config($extraConfig));
    }

    /**
     * @param array<string, mixed> $extraConfig
     * @return array<string, mixed>
     */
    private function config(array $extraConfig): array
    {
        $stack = HandlerStack::create(new MockHandler([
            new Response(200, ['Content-Type' => 'application/json'], '{"id": "1", "status": "success"}'),
            new Response(200, ['Content-Type' => 'application/json'], '{"id": "1", "status": "success"}'),
            new Response(200, ['Content-Type' => 'application/json'], '{}'),
        ]));
        $stack->push(Middleware::tap(function (RequestInterface $request): void {
            $this->sentRequest = $request;
        }));

        return array_merge([
            'token' => 'token',
            'url' => 'https://connection.example',
            'handler' => $stack,
            'backoffMaxTries' => 0,
        ], $extraConfig);
    }
}
