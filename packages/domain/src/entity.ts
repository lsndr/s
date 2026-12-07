import { DomainObject } from './domain-object.js';

export interface EntityState<I> {
  id: I;
}

export abstract class Entity<
  S extends EntityState<unknown>,
> extends DomainObject<S> {
  public get id(): S['id'] {
    return this.state.id;
  }
}
