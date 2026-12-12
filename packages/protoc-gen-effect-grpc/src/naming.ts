export const effectFileName = (protoFileName: string) =>
  protoFileName.endsWith(".proto")
    ? `${protoFileName.slice(0, -".proto".length)}_effect_grpc.ts`
    : `${protoFileName}_effect_grpc.ts`;

export const clientName = (serviceName: string) => `${serviceName}Client`;
