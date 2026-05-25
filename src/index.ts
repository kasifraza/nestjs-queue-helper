import 'reflect-metadata';

// --- Interfaces & Types ---

export interface RetryOptions {
  maxRetries: number;
  backoff: 'fixed' | 'exponential';
  dlq?: string;
}

export interface QueueModuleOptions {
  provider: 'rabbitmq' | 'kafka' | 'sqs' | 'memory';
  connection?: Record<string, any>;
  retries?: RetryOptions;
}

export interface QueueProvider {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  publish(event: string, payload: any): Promise<void>;
  subscribe(event: string, handler: (payload: any) => Promise<void>): Promise<void>;
}

// --- Decorators ---

const QUEUE_CONSUMER_META = 'queue:consumer';
const QUEUE_PRODUCER_META = 'queue:producer';

export function QueueConsumer(event: string, options?: Partial<RetryOptions>): MethodDecorator {
  return (target, propertyKey, descriptor) => {
    Reflect.defineMetadata(QUEUE_CONSUMER_META, { event, options }, descriptor.value!);
    return descriptor;
  };
}

export function QueueProducer(): PropertyDecorator {
  return (target, propertyKey) => {
    Reflect.defineMetadata(QUEUE_PRODUCER_META, true, target, propertyKey);
  };
}

// --- InMemoryProvider ---

export class InMemoryProvider implements QueueProvider {
  private handlers = new Map<string, Array<(payload: any) => Promise<void>>>();
  public dlqMessages: Array<{ event: string; payload: any; error: string }> = [];

  async connect() {}
  async disconnect() {}

  async publish(event: string, payload: any) {
    const handlers = this.handlers.get(event) || [];
    for (const handler of handlers) {
      await handler(payload);
    }
  }

  async subscribe(event: string, handler: (payload: any) => Promise<void>) {
    const existing = this.handlers.get(event) || [];
    existing.push(handler);
    this.handlers.set(event, existing);
  }
}

// --- QueueService ---

export class QueueService {
  constructor(
    private provider: QueueProvider,
    private retryOptions?: RetryOptions,
  ) {}

  async emit(event: string, payload: any): Promise<void> {
    await this.executeWithRetry(() => this.provider.publish(event, payload), event, payload);
  }

  async emitBatch(event: string, payloads: any[]): Promise<void> {
    for (const payload of payloads) {
      await this.emit(event, payload);
    }
  }

  async subscribe(event: string, handler: (payload: any) => Promise<void>): Promise<void> {
    await this.provider.subscribe(event, handler);
  }

  private async executeWithRetry(fn: () => Promise<void>, event: string, payload: any): Promise<void> {
    const maxRetries = this.retryOptions?.maxRetries ?? 0;
    let attempt = 0;
    while (true) {
      try {
        await fn();
        return;
      } catch (err: any) {
        attempt++;
        if (attempt > maxRetries) {
          if (this.retryOptions?.dlq && this.provider instanceof InMemoryProvider) {
            this.provider.dlqMessages.push({ event, payload, error: err.message });
          }
          throw err;
        }
        const delay = this.retryOptions?.backoff === 'exponential'
          ? Math.pow(2, attempt) * 100
          : 100;
        await new Promise(r => setTimeout(r, delay));
      }
    }
  }
}

// --- QueueModule ---

export class QueueModule {
  static register(options: QueueModuleOptions) {
    const provider = options.provider === 'memory' ? new InMemoryProvider() : new InMemoryProvider();
    const service = new QueueService(provider, options.retries);
    return {
      module: QueueModule,
      providers: [
        { provide: 'QUEUE_PROVIDER', useValue: provider },
        { provide: 'QUEUE_SERVICE', useValue: service },
        { provide: QueueService, useValue: service },
      ],
      exports: ['QUEUE_PROVIDER', 'QUEUE_SERVICE', QueueService],
    };
  }
}
