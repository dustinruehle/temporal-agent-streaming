import { Client, Connection } from '@temporalio/client';
import { NativeConnection } from '@temporalio/worker';
import { loadClientConnectConfig } from '@temporalio/envconfig';

// Reads TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE and TEMPORAL_API_KEY (or a
// TEMPORAL_PROFILE from the config file). With nothing set it falls back to
// localhost:7233 and the default Namespace, same as before.
const config = loadClientConnectConfig();
export const namespace = config.namespace ?? 'default';

export async function connectClient(): Promise<{ client: Client; connection: Connection }> {
  const connection = await Connection.connect(config.connectionOptions);
  return { client: new Client({ connection, namespace }), connection };
}

export async function connectWorker(): Promise<NativeConnection> {
  return NativeConnection.connect(config.connectionOptions);
}
