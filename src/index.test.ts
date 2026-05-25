import { InMemoryProvider, QueueService, QueueModule, QueueConsumer, QueueProducer } from './index';

describe('InMemoryProvider', () => {
  it('should publish and subscribe', async () => {
    const provider = new InMemoryProvider();
    const received: any[] = [];
    await provider.subscribe('test.event', async (payload) => { received.push(payload); });
    await provider.publish('test.event', { id: 1 });
    expect(received).toEqual([{ id: 1 }]);
  });
});

describe('QueueService', () => {
  it('should emit and receive via subscribe', async () => {
    const provider = new InMemoryProvider();
    const service = new QueueService(provider);
    const received: any[] = [];
    await service.subscribe('order.created', async (p) => { received.push(p); });
    await service.emit('order.created', { orderId: '123' });
    expect(received).toEqual([{ orderId: '123' }]);
  });

  it('should emit batch', async () => {
    const provider = new InMemoryProvider();
    const service = new QueueService(provider);
    const received: any[] = [];
    await service.subscribe('batch.event', async (p) => { received.push(p); });
    await service.emitBatch('batch.event', [{ a: 1 }, { a: 2 }]);
    expect(received).toEqual([{ a: 1 }, { a: 2 }]);
  });

  it('should retry on failure and succeed', async () => {
    const provider = new InMemoryProvider();
    let calls = 0;
    const original = provider.publish.bind(provider);
    provider.publish = async (event, payload) => {
      calls++;
      if (calls < 3) throw new Error('transient');
      await original(event, payload);
    };
    const service = new QueueService(provider, { maxRetries: 3, backoff: 'fixed' });
    const received: any[] = [];
    await provider.subscribe('retry.event', async (p) => { received.push(p); });
    await service.emit('retry.event', { x: 1 });
    expect(received).toEqual([{ x: 1 }]);
    expect(calls).toBe(3);
  });

  it('should send to DLQ after max retries', async () => {
    const provider = new InMemoryProvider();
    provider.publish = async () => { throw new Error('permanent'); };
    const service = new QueueService(provider, { maxRetries: 2, backoff: 'fixed', dlq: 'dead-letters' });
    await expect(service.emit('fail.event', { y: 2 })).rejects.toThrow('permanent');
    expect(provider.dlqMessages).toEqual([{ event: 'fail.event', payload: { y: 2 }, error: 'permanent' }]);
  });
});

describe('QueueModule', () => {
  it('should register and return module config', () => {
    const result = QueueModule.register({ provider: 'memory' });
    expect(result.module).toBe(QueueModule);
    expect(result.providers.length).toBe(3);
    expect(result.exports.length).toBe(3);
  });
});

describe('Decorators', () => {
  it('QueueConsumer should set metadata', () => {
    class TestService {
      @QueueConsumer('order.created', { maxRetries: 3, backoff: 'exponential' })
      handleOrder() {}
    }
    const meta = Reflect.getMetadata('queue:consumer', new TestService().handleOrder);
    expect(meta).toEqual({ event: 'order.created', options: { maxRetries: 3, backoff: 'exponential' } });
  });
});
