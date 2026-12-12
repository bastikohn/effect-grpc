import type { DescMethod, DescService } from "@bufbuild/protobuf";
import type {
  GenService,
  GenServiceMethods,
} from "@bufbuild/protobuf/codegenv2";
import type { Schema } from "effect";

/**
 * A gRPC service as the rest of the library sees it: the protobuf-es
 * descriptor paired with one Effect `Schema` per message. Generated code
 * emits one per `service`; `GrpcClient.make` derives a typed client from it
 * and `GrpcServer.handlers` a typed implementation, so neither needs
 * generated code of its own.
 */
export interface GrpcService<
  out Methods extends Record<string, Method> = Record<string, Method>,
> {
  /** The protobuf-es descriptor, e.g. for reflection and routing. */
  readonly desc: DescService;
  /** The service's methods, keyed by their ECMAScript name (`getUser`). */
  readonly methods: Methods;
}

/** The four gRPC call shapes, spelled as protobuf-es spells them. */
export type MethodKind = DescMethod["methodKind"];

/**
 * One RPC. Each schema's decoded side is the domain value handlers and
 * callers work with; its encoded side is the protobuf-es message.
 */
export interface Method<
  out Kind extends MethodKind = MethodKind,
  in out Input = any,
  in out Output = any,
> {
  readonly kind: Kind;
  /** The full method name `package.Service/Method`: the wire path and span name. */
  readonly name: string;
  readonly desc: DescMethod;
  readonly input: Schema.Codec<Input, any>;
  readonly output: Schema.Codec<Output, any>;
}

/** The message schemas of one method, as {@link make} takes them. */
export interface MethodSchemas {
  readonly input: Schema.Codec<any, any>;
  readonly output: Schema.Codec<any, any>;
}

/**
 * Pairs a protobuf-es service descriptor with the schemas of its messages.
 * Call shapes come from the descriptor, so the two cannot disagree.
 *
 * ```ts
 * export const UserService = GrpcService.make(UserServiceDesc, {
 *   getUser: { input: GetUserRequest, output: GetUserResponse },
 *   watchUsers: { input: WatchUsersRequest, output: UserEvent },
 * });
 * ```
 */
export const make = <
  Shape extends GenServiceMethods,
  const Schemas extends { readonly [K in keyof Shape]: MethodSchemas },
>(
  desc: GenService<Shape>,
  schemas: Schemas,
): GrpcService<{
  readonly [K in keyof Shape]: Method<
    Shape[K]["methodKind"],
    Schemas[K]["input"]["Type"],
    Schemas[K]["output"]["Type"]
  >;
}> => {
  const methods: Record<string, Method> = {};
  for (const method of Object.values<DescMethod>(desc.method)) {
    const { input, output } = schemas[method.localName] as MethodSchemas;
    methods[method.localName] = {
      kind: method.methodKind,
      name: `${desc.typeName}/${method.name}`,
      desc: method,
      input,
      output,
    };
  }
  return { desc: desc as unknown as DescService, methods } as never;
};
