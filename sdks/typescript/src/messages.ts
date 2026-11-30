// Events, commands and queries as classes: defined once, typed, and used by reference instead of
// by name (`apply(TenantCreated, …)`, `new TenantCreated({ … })`). Strings keep working.

/** A message's data: the instance fields of its class, without methods. */
export type Fields<T> = {
  [K in keyof T as K extends `__${string}` ? never : T[K] extends (...args: any[]) => any ? never : K]: T[K];
};

/** A message without fields takes no data: `new TenantActivated()`. */
type Args<T> = {} extends Fields<T> ? [data?: Fields<T>] : [data: Fields<T>];

/** Whose personal data fields hold: from the payload and the aggregate's ID. */
export type SubjectOf<T> = (data: Fields<T>, aggregateId: string) => string;

/** Fields kept in the vault as personal data of `subject`. */
export interface PersonalFields<T = any> {
  fields: readonly (keyof Fields<T> & string)[];
  subject: SubjectOf<T>;
}

abstract class Message {
  /** Protected: create a message with `Type.new({ … })`, which checks its fields. */
  protected constructor() {}

  /**
   * A new message of this class with `data` as its fields: `TenantCreated.new({ slug, name })`.
   * A class without fields takes no data. The fields are typed by the class, so a missing or
   * unknown field does not compile. Field defaults (`status = "active"`) apply where `data`
   * leaves a field out.
   */
  static new<T extends Message>(this: { prototype: T }, ...[data]: Args<T>): T {
    const message = new (this as unknown as new () => T)();
    if (data) Object.assign(message, data);
    return message;
  }
}

/**
 * An event: what happened, in the past tense. Its class name is its type within the domain of the
 * aggregate that writes it; its fields are its payload.
 *
 * ```ts
 * export class TenantCreated extends Event {
 *   slug!: string;
 *   name!: string;
 * }
 * tenant.apply(TenantCreated, (state, data) => { state.slug = data.slug; });
 * return [TenantCreated.new({ slug, name })];
 * ```
 *
 * Statics declare what `Domain.event` declares: `version` (default 1), `upcasts` (from each older
 * version), `personal` fields and `erases`. `type` overrides the class name, e.g. if a bundler
 * renames classes.
 */
export abstract class Event extends Message {}

/**
 * A command: what should happen, imperative. Its class name is its type within the domain of the
 * aggregate that handles it; its fields are its data. Statics: `personal` and `secret` fields,
 * `type`.
 *
 * ```ts
 * export class SignIn extends Command {
 *   static secret: (keyof SignIn)[] = ["password"];
 *   email!: string;
 *   password!: string;
 * }
 * account.command(SignIn, (state, data) => …);
 * await kernable.submit(SignIn.new({ email, password }), { aggregateId });
 * ```
 */
export abstract class Command extends Message {}

/**
 * A query: what is asked, with `R` its answer. Its class name is its type within the domain of
 * the read model that answers it. A query about one aggregate names it in `static target`: the
 * SDK sends that aggregate with the query, and a middleware decides on it as on a command's
 * aggregate ("only the tenant's members may read it").
 *
 * ```ts
 * export class GetTenant extends Query<TenantRow> {
 *   static target = { aggregateType: "tenancy.tenant", field: "tenantId" };
 *   tenantId!: string;
 * }
 * tenants.query(GetTenant, (data) => rows.get(data.tenantId));
 * const row = await kernable.query(GetTenant.new({ tenantId }), { tenant });   // a TenantRow
 * ```
 */
export abstract class Query<R = unknown> extends Message {
  /** Carries the answer's type; never set. */
  declare readonly __answer?: R;
}

/** The statics a message class may declare. */
export interface MessageStatics {
  /** The type, if not the class name. */
  type?: string;
  version?: number;
  upcasts?: Record<number, (data: any) => unknown>;
  personal?: readonly { fields: readonly string[]; subject: (data: any, aggregateId: string) => string }[];
  erases?: (data: any, aggregateId: string) => string;
  secret?: readonly string[];
  /**
   * Queries: the aggregate a query is about, the field of its data that holds the aggregate's ID
   * (`{ aggregateType: "order", field: "id" }`); an unqualified type is of the query's domain.
   */
  target?: QueryTarget;
  /** Commands and queries: offered to AI agents as an MCP tool, with this description (see `ToolOptions`). */
  tool?: ToolOptions;
}

/** A JSON Schema, as a plain object: how an MCP tool describes its input (and a query's answer). */
export type JsonSchema = Record<string, unknown>;

/**
 * How an MCP tool keeps a command from running twice when an AI model calls it again (after a
 * timeout, say):
 *
 * - `field`: the tool's input gets a `request_id` the model is told to reuse when it retries the
 *   same request; the same `request_id` is the same command (the default for commands);
 * - `args`: the same arguments on the same day (UTC) are the same command: two equal calls are one;
 * - `none`: every call is a new command (queries are always `none`).
 */
export type Once = "field" | "args" | "none";

/**
 * A command or query offered to AI agents as an MCP tool (`AppOptions.mcp`), declared on the
 * domain (`shop.command("Order").tool({...})`) or on the class (`static tool = {...}`). Only what
 * is declared is offered.
 *
 * ```ts
 * shop.command("Order").tool({
 *   description: "Orders material from a supplier",
 *   input: { type: "object", properties: { sku: { type: "string" }, qty: { type: "integer", minimum: 1 },
 *            euros: { type: "number" } }, required: ["sku", "qty", "euros"] },
 *   approval: (input) => input.euros > 1000 && "orders over €1,000 need a person's approval",
 * });
 * ```
 */
export interface ToolOptions<D = any> {
  /** What the tool does, for the model: when to use it, what it changes. */
  description: string;
  /** A short name for people (clients show it). */
  title?: string;
  /** The tool's name; default `<domain>_<type>` (`shop_Order`). Letters, digits, `_` and `-`, up to 64. */
  name?: string;
  /**
   * The input as a JSON Schema of an object (default: no input). The SDK checks a call against
   * it before anything is sent: `type`, `properties`, `required`, `additionalProperties`, `enum`,
   * `const`, `minimum`, `maximum`, `minLength`, `maxLength`, `pattern`, `items`, `minItems`,
   * `maxItems`; other keywords are passed on to the model but not checked.
   */
  input?: JsonSchema;
  /** Queries: the answer as a JSON Schema of an object, for the model. */
  output?: JsonSchema;
  /** Commands: how a retried call stays one command (see `Once`); default `field`. */
  once?: Once;
  /** Commands: the aggregate type, if more than one of the domain's aggregates handles the command. */
  aggregate?: string;
  /**
   * Commands: which aggregate: the input field that holds its ID, or a function of the input.
   * Default: the input's `id`, if the schema has one; else a new aggregate whose ID comes from
   * the command's ID, so a retried call reaches the same one.
   */
  aggregateId?: string | ((input: D) => string);
  /**
   * Commands: when a person must approve the call first. Return a reason (or `true`) to hold it:
   * the tool answers "needs approval" with an ID, the model can ask how it stands
   * (`mcp_approval`), and the command runs once a person approves it in your application
   * (`approve`). Return `false` (or nothing) to run it at once. It decides before the command
   * runs: hold only what a person may allow, and leave what the command refuses anyway (an
   * amount over every limit) to run at once, so the model hears the refusal right away.
   */
  approval?: (input: D) => boolean | string | undefined | null;
  /** Commands: the tool may destroy or overwrite something (a hint for clients, default false). */
  destructive?: boolean;
  /**
   * The tool needs allowing: offered only when the app allows its area (`McpOptions.allow`).
   * For tools that change who may do what (the kit's `kit.groups`, `kit.invitations`,
   * `kit.memberships`) or that no middleware would check. Without an area a tool is offered as
   * soon as MCP is on.
   */
  area?: string;
}

/** The aggregate a query is about: its type, and the field of the query's data with its ID. */
export interface QueryTarget {
  /** `order` (the query's domain) or qualified: `shop.order`. */
  aggregateType: string;
  /** The field of the query's data that holds the aggregate's ID: `id`. */
  field: string;
  /**
   * The field of the query's data that holds the aggregate's type, qualified (`shop.order`), for a
   * query about aggregates of any type; `aggregateType` is then ignored.
   */
  typeField?: string;
}

/** A message class, by its instances' type (its constructor is protected: create with `.new`). */
type MessageClass<M> = Function & { prototype: M } & MessageStatics;
export type EventClass<E> = MessageClass<E>;
export type CommandClass<C> = MessageClass<C>;
export type QueryClass<Q> = MessageClass<Q>;
export type AnswerOf<Q> = Q extends Query<infer R> ? R : unknown;

/** Where a class was put to use: its domain, and for a command its aggregate type. */
export interface Binding {
  domain: string;
  aggregateType?: string;
  /** The domain's event and command schemas: what upcasts and seals its messages. */
  schemas?: unknown;
}

const BINDING = Symbol.for("kernable.binding");

/**
 * The type a class stands for: `static type`, else its name. A name that is no type (a bundler
 * renamed the class) throws, so a renamed class never writes events under a wrong type.
 */
export function typeOf(cls: Function & MessageStatics): string {
  const type = Object.prototype.hasOwnProperty.call(cls, "type") ? cls.type : cls.name;
  if (typeof type !== "string" || !/^[A-Z][A-Za-z0-9_]{1,}$/.test(type)) {
    throw new Error(`${String(type)} is no message type (a class renamed by a bundler?): set \`static type = "…"\` on it`);
  }
  return type;
}

/** Records where `cls` is used; a class belongs to one domain (and one aggregate type). */
export function bind(cls: Function, binding: Binding): void {
  const known = binding as Binding;
  const own = Object.prototype.hasOwnProperty.call(cls, BINDING) ? (cls as any)[BINDING] as Binding : undefined;
  if (own && (own.domain !== known.domain || (known.aggregateType && own.aggregateType && own.aggregateType !== known.aggregateType))) {
    throw new Error(`${cls.name} is used by ${own.domain}${own.aggregateType ? `.${own.aggregateType}` : ""} already`);
  }
  Object.defineProperty(cls, BINDING, { value: { ...own, ...known }, configurable: true });
}

/** Where `cls` is used, if anywhere yet. */
export function bindingOf(cls: Function): Binding | undefined {
  return Object.prototype.hasOwnProperty.call(cls, BINDING) ? (cls as any)[BINDING] : undefined;
}

/** `cls`'s binding, or an error that names what to do. */
export function boundOrThrow(cls: Function, what: string): Binding {
  const b = bindingOf(cls);
  if (!b) throw new Error(`${cls.name} is not ${what} yet: import the module that registers it before using it`);
  return b;
}

/** A message instance's data, as plain JSON fields. */
export function dataOf(message: object): Record<string, unknown> {
  return Object.fromEntries(Object.entries(message).filter(([, v]) => v !== undefined));
}
