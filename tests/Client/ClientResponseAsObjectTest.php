<?php

declare(strict_types=1);

namespace Keboola\UnitTest\Client;

use Generator;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Middleware;
use GuzzleHttp\Psr7\Response;
use Keboola\StorageApi\BranchAwareClient;
use Keboola\StorageApi\Client;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApi\Components;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;

final class ClientResponseAsObjectTest extends TestCase
{
    private const CONFIGURATION_JSON = '{"id":"123","configuration":{"parameters":{"dataApp":{"secrets":{}}},"processors":[]},"state":{}}';

    private ?RequestInterface $sentRequest = null;

    /** @var array<mixed> */
    private array $sentOptions = [];

    /**
     * @param class-string<Client> $clientClass
     */
    #[DataProvider('provideClients')]
    public function testGetConfigurationWithResponseAsObjectKeepsEmptyObjects(string $clientClass, string $expectedPath): void
    {
        $client = $this->createClient($clientClass, $this->jsonResponse(self::CONFIGURATION_JSON));

        $configuration = (new Components($client))->getConfiguration(
            'keboola.data-apps',
            '123',
            [Client::REQUEST_OPTION_RESPONSE_AS_OBJECT => true],
        );

        $this->assertSame(self::CONFIGURATION_JSON, json_encode($configuration));
        $this->assertSame('GET', $this->sentRequest?->getMethod());
        $this->assertSame($expectedPath, $this->sentRequest->getUri()->getPath());
        $this->assertArrayNotHasKey(Client::REQUEST_OPTION_RESPONSE_AS_OBJECT, $this->sentOptions);
    }

    /** @return Generator<string, array{class-string<Client>, string}> */
    public static function provideClients(): Generator
    {
        yield 'default branch client' => [
            Client::class,
            '/v2/storage/branch/default/components/keboola.data-apps/configs/123',
        ];
        yield 'branch aware client' => [
            BranchAwareClient::class,
            '/v2/storage/branch/456/components/keboola.data-apps/configs/123',
        ];
    }

    public function testGetConfigurationStillReturnsArray(): void
    {
        $client = $this->createClient(Client::class, $this->jsonResponse(self::CONFIGURATION_JSON));

        $configuration = (new Components($client))->getConfiguration('keboola.data-apps', '123');

        $this->assertSame(
            [
                'id' => '123',
                'configuration' => [
                    'parameters' => ['dataApp' => ['secrets' => []]],
                    'processors' => [],
                ],
                'state' => [],
            ],
            $configuration,
        );
    }

    public function testResponseAsObjectKeepsErrorDataAsArray(): void
    {
        $client = $this->createClient(
            Client::class,
            new Response(404, ['Content-Type' => 'application/json'], '{"error":"Not found","code":"notFound"}'),
        );

        try {
            (new Components($client))->getConfiguration(
                'keboola.data-apps',
                '123',
                [Client::REQUEST_OPTION_RESPONSE_AS_OBJECT => true],
            );
            $this->fail('ClientException expected');
        } catch (ClientException $e) {
            $this->assertSame('Not found', $e->getMessage());
            $this->assertSame('notFound', $e->getStringCode());
            $this->assertSame(['error' => 'Not found', 'code' => 'notFound'], $e->getContextParams());
        }
    }

    private function jsonResponse(string $body): Response
    {
        return new Response(200, ['Content-Type' => 'application/json'], $body);
    }

    /**
     * @param class-string<Client> $clientClass
     */
    private function createClient(string $clientClass, Response $response): Client
    {
        $stack = HandlerStack::create(new MockHandler([$response]));
        $stack->push(Middleware::tap(function (RequestInterface $request, array $options): void {
            $this->sentRequest = $request;
            $this->sentOptions = $options;
        }));
        $config = [
            'token' => 'token',
            'url' => 'https://connection.example',
            'handler' => $stack,
            'backoffMaxTries' => 0,
        ];

        if ($clientClass === BranchAwareClient::class) {
            return new BranchAwareClient(456, $config);
        }

        return new Client($config);
    }
}
