import { describe, expect, it } from 'vitest';
import { Entity, type EntityState } from './entity.js';

interface TestState extends EntityState<string> {
  someValue: number;
}

class TestEntity extends Entity<TestState> {}

describe('Entity', () => {
  it('exposes the id from its state', () => {
    // arrange
    const entity = new TestEntity({ id: '1', someValue: 123 });

    // act
    const id = entity.id;

    // assert
    expect(id).toBe('1');
  });
});
