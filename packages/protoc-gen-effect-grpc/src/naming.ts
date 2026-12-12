export const effectFileName = (protoFileName: string) =>
  protoFileName.endsWith(".proto")
    ? `${protoFileName.slice(0, -".proto".length)}_effect_grpc.ts`
    : `${protoFileName}_effect_grpc.ts`;

export const serviceClientServiceName = (serviceName: string) =>
  `${serviceName}ClientService`;

export const serviceClientName = (serviceName: string) =>
  `${serviceName}Client`;

export const serviceClientLayerName = (serviceName: string) =>
  `${serviceName}ClientLayer`;

export const serviceImplementationName = (serviceName: string) =>
  `${serviceName}Implementation`;

export const serviceHandlersName = (serviceName: string) =>
  `${serviceName}Handlers`;

export const serviceRegistryName = (serviceName: string) =>
  `${serviceName}GrpcRegistry`;

/**
 * The schema and type standing in for a well-known method input/output type
 * (`Grpc$GoogleProtobufTimestamp`). `$` is legal in TypeScript identifiers but
 * never in protobuf ones, so no `.proto` declaration can reach these names,
 * whatever it calls its messages.
 */
export const grpcWellKnownName = (protobufName: string) =>
  `Grpc$GoogleProtobuf${protobufName}`;
