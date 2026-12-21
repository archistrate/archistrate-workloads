// Typed client of the BFF's /api (crates/kafka-console/src/api.rs).

export interface User {
  sub: string;
  username: string;
  roles: string[];
  viewer: boolean;
  admin: boolean;
}

export interface BrokerView {
  id: number;
  host: string;
  port: number;
  controller: boolean;
  leaders: number | null;
  partitions: number | null;
  under_replicated: number | null;
}

export interface QuorumNode {
  node: number;
  state: string | null;
  leader: number | null;
  epoch: number | null;
  high_watermark: number | null;
  log_end_offset: number | null;
}

export interface Condition {
  type: string;
  status: string;
  reason?: string;
  message?: string;
}

export interface ClusterView {
  cluster_id: string | null;
  controller_id: number | null;
  active_controller: number | null;
  kafka: {
    name: string;
    version: string | null;
    metadata_version: string | null;
    operator_last_successful_version: string | null;
    conditions: Condition[] | null;
  } | null;
  node_pools: { name: string; roles: string[] | null; replicas: number | null; node_ids: number[] | null }[];
  brokers: BrokerView[];
  quorum: QuorumNode[];
  metrics: boolean;
  topics: number;
}

export interface ConfigValue {
  name: string;
  value: string | null;
  source: string;
  is_default: boolean;
  is_read_only: boolean;
  is_sensitive: boolean;
}

export interface CrRef {
  kind: string;
  namespace: string;
  name: string;
}

export interface TopicSummary {
  name: string;
  partitions: number;
  replication_factor: number;
  under_replicated: number;
  offline: number;
  cleanup_policy: string | null;
  retention_ms: string | null;
  retention_bytes: string | null;
  min_insync_replicas: string | null;
  size_bytes: number | null;
  records: number;
  gitops: CrRef | null;
}

export interface PartitionView {
  id: number;
  leader: number;
  replicas: number[];
  isr: number[];
  under_replicated: boolean;
  offline: boolean;
  error: string | null;
  log_start_offset: number;
  log_end_offset: number;
  records: number;
  size_bytes: number | null;
  records_per_sec: number | null;
}

export interface TopicDetail {
  name: string;
  partitions: PartitionView[];
  configs: ConfigValue[];
  gitops: CrRef | null;
  kafka_topic: unknown;
  metrics: boolean;
}

export interface ReplicaView {
  broker: number;
  leader: boolean;
  in_sync: boolean;
  size_bytes: number | null;
  log_end_offset: number | null;
}

export interface PartitionDetail {
  topic: string;
  partition: PartitionView;
  replicas: ReplicaView[];
  metrics: boolean;
}

export interface BrokerDetail {
  broker: { id: number; host: string; port: number };
  controller: boolean;
  configs: ConfigValue[];
}

export class ApiError extends Error {
  readonly status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

export async function get<T>(path: string): Promise<T> {
  const r = await fetch(`/api${path}`, { headers: { Accept: "application/json" }, credentials: "same-origin" });
  if (r.status === 401) {
    // The oauth2-proxy session expired: a reload signs in again.
    window.location.reload();
  }
  if (!r.ok) {
    let message = r.statusText;
    try {
      message = ((await r.json()) as { error?: string }).error ?? message;
    } catch {
      // not JSON (e.g. an oauth2-proxy error page)
    }
    throw new ApiError(r.status, message);
  }
  return (await r.json()) as T;
}
