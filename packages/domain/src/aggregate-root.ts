import { AggregateEvents } from './aggregate-events.js';
import { Entity, type EntityState } from './entity.js';

export abstract class AggregateRoot<
  S extends EntityState<unknown>,
> extends Entity<S> {
  public readonly events = new AggregateEvents();
}
