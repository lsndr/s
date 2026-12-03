# lsndr's packages

| Package                                       | npm                                                                                                                                                                                                                                                                                               | Description                                                                                                                                                          |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`@lsndrs/bus`](packages/bus/README.md)       | <a href="https://www.npmjs.com/package/@lsndrs/bus"><img src="https://img.shields.io/npm/v/@lsndrs/bus" alt="npm" height="16"></a>&nbsp;<a href="https://www.npmjs.com/package/@lsndrs/bus"><img src="https://img.shields.io/npm/dm/@lsndrs/bus" alt="npm downloads" height="16"></a>             | Event bus for NestJS. Transport agnostic (Redis Streams, RabbitMQ or your own), with middlewares, a transactional outbox, pluggable serialization and observability. |
| [`@lsndrs/domain`](packages/domain/README.md) | <a href="https://www.npmjs.com/package/@lsndrs/domain"><img src="https://img.shields.io/npm/v/@lsndrs/domain" alt="npm" height="16"></a>&nbsp;<a href="https://www.npmjs.com/package/@lsndrs/domain"><img src="https://img.shields.io/npm/dm/@lsndrs/domain" alt="npm downloads" height="16"></a> | Building blocks for DDD-style domain models: aggregate roots, value objects and domain errors, plus an ESLint rule. No runtime dependencies.                         |
| [`@lsndrs/logger`](packages/logger/README.md) | <a href="https://www.npmjs.com/package/@lsndrs/logger"><img src="https://img.shields.io/npm/v/@lsndrs/logger" alt="npm" height="16"></a>&nbsp;<a href="https://www.npmjs.com/package/@lsndrs/logger"><img src="https://img.shields.io/npm/dm/@lsndrs/logger" alt="npm downloads" height="16"></a> | A pino-based NestJS `LoggerService` that attaches request-scoped fields to every log entry written inside a context.                                                 |

Each package README covers its own requirements, peer dependencies and usage.

## Changelog

Release notes are published as [GitHub releases](https://github.com/lsndr/s/releases).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). To report a vulnerability, see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
