// Typed client of the BFF's /api (crates/kafka-console/src/api.rs).

export interface User {
  sub: string;
  username: string;
  roles: string[];
  viewer: boolean;
  admin: boolean;
  // The example runs with the platform's ClickHouse tier (K.7a).
  clickhouse: boolean;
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
  schema: string | null;
  acls: AclEntry[];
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

// ---- K.2b: messages, live tail, consumer groups, schemas, ACLs

export type Decoded =
  | { encoding: "json"; data: unknown }
  | { encoding: "text"; data: string }
  | { encoding: "base64"; data: string };

export interface HeaderView {
  key: string;
  value: string | null;
}

export interface KafkaRecord {
  partition: number;
  offset: number;
  timestamp: number | null;
  timestamp_type: string | null;
  key: Decoded | null;
  value: Decoded | null;
  value_bytes: number;
  truncated: boolean;
  headers: HeaderView[];
  schema: string | null;
  schema_error: string | null;
}

export interface RangeView {
  partition: number;
  log_start: number;
  log_end: number;
  start: number;
  next: number;
  done: boolean;
}

export interface Browse {
  topic: string;
  mode: "newest" | "offset" | "timestamp";
  partitions: number;
  key_partition: number | null;
  key: string | null;
  filter: string | null;
  read_committed: boolean;
  limit: number;
  scan_limit: number;
  scanned: number;
  incomplete: boolean;
  ranges: RangeView[];
  records: KafkaRecord[];
}

export interface GroupSummary {
  id: string;
  state: string;
  protocol: string;
  simple: boolean;
  members: number;
  assignor: string;
  coordinator: number | null;
  topics: string[];
  lag: number | null;
  error: string | null;
}

export interface TopicPartition {
  topic: string;
  partition: number;
}

export interface Member {
  member_id: string;
  group_instance_id: string | null;
  client_id: string;
  host: string;
  assignment: TopicPartition[];
  target_assignment: TopicPartition[] | null;
}

export interface GroupDescription {
  id: string;
  error: string | null;
  state: string;
  protocol: string;
  simple: boolean;
  assignor: string;
  coordinator: number | null;
  members: Member[];
}

export interface GroupPartition {
  topic: string;
  partition: number;
  committed: number | null;
  log_end: number | null;
  lag: number | null;
  member_id: string | null;
  client_id: string | null;
  host: string | null;
}

// [unix seconds, value]
export type Point = [number, number];

export interface GroupDetail {
  group: GroupDescription;
  partitions: GroupPartition[];
  total_lag: number;
  history: {
    window_seconds: number;
    step_seconds: number;
    total: Point[];
    partitions: { topic: string; partition: number | null; points: Point[] }[];
  };
  metrics: boolean;
  acls: AclEntry[];
}

export interface AclEntry {
  user: string;
  resource_type: string;
  name: string;
  pattern: string;
  operations: string[];
  host: string;
  effect: string;
}

export interface AclsView {
  super_users: string[];
  users: { name: string; ready: boolean; acls: AclEntry[]; quotas: Record<string, number> | null }[];
}

export interface SchemaView {
  name: string;
  url: string;
  schema: unknown;
}

// ---- K.3a: admin actions

export interface ScratchInfo {
  prefix: string;
  max_partitions: number;
  replication_factor: number;
  retention_bytes: { default: number; min: number; max: number };
  segment_bytes: number;
  editable: string[];
  budget_bytes: number;
  used_bytes: number;
  topics: { name: string; partitions: number; retention_bytes: number }[];
}

export interface ResetRow {
  partition: number;
  committed: number | null;
  log_start: number;
  log_end: number;
  to: number;
  clamped: boolean;
}

export interface ResetPlan {
  group: string;
  topic: string;
  state: string;
  protocol: string;
  members: string[];
  empty: boolean;
  partitions: ResetRow[];
}

// ---- the Lab area (K.3b, crates/kafka-console/src/lab.rs)

export interface LabPreset {
  name: string;
  description: string;
  patch: Record<string, unknown>;
}

export interface LabControl {
  generation: number;
  reset: boolean;
  updated_at: string | null;
  updated_by: string | null;
  spec: Record<string, unknown>;
  offset: number;
}

export interface SimPosition {
  sim_date: string;
  step: number;
  sim_time?: string;
}

export interface LabInstance {
  instance: string;
  updated_at: string;
  age_s: number | null;
  in_sync: boolean;
  observed_generation: number;
  phase: string;
  effective: Record<string, unknown>;
  config_hash?: string;
  position?: SimPosition;
  checkpoint?: SimPosition;
  rates?: { events_per_s: number; trades_per_s: number; quotes_per_s: number };
  totals?: Record<string, number>;
  pending?: Record<string, unknown>;
  message?: string;
  consumer?: ConsumerStatus;
  // Components with instance keys (the lab consumers, K.4b).
  ordinal?: number;
  generation?: number | null;
  overrides?: LabControl | null;
  desired?: Record<string, unknown>;
  desired_error?: string;
  crashed_generation?: number;
}

// Consumers' status (K.4a): ex11-common ConsumerStatus.
export interface ConsumerPartition {
  topic: string;
  partition: number;
  position?: number;
  committed?: number;
  high?: number;
  lag?: number;
  batch_first?: number;
  batch_records?: number;
}

export interface ConsumerStatus {
  group?: string;
  protocol: string;
  paused: boolean;
  backpressure?: boolean;
  lag: number;
  partitions: ConsumerPartition[];
  totals?: Record<string, number>;
}

export interface LabComponent {
  name: string;
  title: string;
  role: string;
  schema: { name: string; def: string };
  defaults: Record<string, unknown>;
  applies: Record<string, string>;
  disruptive: string[];
  presets: LabPreset[];
  control: LabControl | null;
  generation: number | null;
  desired: Record<string, unknown> | null;
  desired_error: string | null;
  instances: LabInstance[];
  instance_count: number;
  overrides: Record<string, LabControl>;
  // The Spark bars stream (role "spark", K.5a): its SparkApplication, driver and progress.
  spark?: SparkStatus;
}

export interface SparkQuery {
  name: string;
  id: string | null;
  started_at: string | null;
  terminated: { exception: string | null } | null;
  batches: number;
  input_rows: number;
  rows_dropped_by_watermark: number;
  max_batch_rows: number;
  last: {
    batch_id: number;
    timestamp: string;
    input_rows: number;
    input_rows_per_s: number | null;
    processed_rows_per_s: number | null;
    trigger_ms: number | null;
    watermark: string | null;
    sink_rows: number | null;
    rows_dropped_by_watermark: number;
    state_rows: number;
    state_bytes: number;
  } | null;
  recent: { batch_id: number; timestamp: string; input_rows: number; trigger_ms: number | null; rows_dropped_by_watermark: number }[];
}

export interface SparkStatus {
  error?: string;
  application?: string | null;
  running?: boolean;
  created?: string;
  started_by?: string;
  generation?: number | null;
  in_sync?: boolean;
  started_spec?: Record<string, unknown> | null;
  state?: string | null;
  state_message?: string | null;
  state_since?: string | null;
  attempt?: { id?: number; restartCounter?: number; failureRestartCounter?: number } | null;
  driver?: { name: string; phase: string; ip: string | null; created: string; restarts: number } | null;
  progress?: { error?: string; app_id?: string; driver_started_at?: string; settings?: Record<string, unknown>; ledger_error?: string | null; queries?: Record<string, SparkQuery> } | null;
}

// The driver's check of lakehouse.ex11_markets.bars_1m (GET /api/lab/spark-bars/table).
export interface BarsTableCheck {
  table: string;
  rows: number;
  keys: number;
  duplicates: number;
  latest_window_end: string | null;
  latest_computed_at: string | null;
  dates: { sim_date: string; rows: number; minutes: number; first: string; last: string; missing_minutes: number }[];
  snapshot_count: number;
  snapshots: { committed_at: string; snapshot_id: string; operation: string; added_records: number | null; total_records: number | null; query_id: string | null; epoch_id: string | null }[];
}

// The driver's check of the spreads (GET /api/lab/spark-bars/spreads, K.5b).
export interface SpreadsCheck {
  table: string;
  checkpoint: string;
  trades: number;
  duplicates: number;
  with_quote: number;
  without_quote: number;
  quote_after_trade: number;
  max_quote_age_ms: number | null;
  median_effective_spread_bps: number | null;
  compared_until: string | null;
  compared_trades: number;
  trades_in_bars: number;
}

// Batch against stream (GET /api/lab/spark-reconcile, K.5b).
export interface ReconcileBar {
  open: string;
  high: string;
  low: string;
  close: string;
  volume: number;
  vwap: number;
  trade_count: number;
}

export interface ReconcileRun {
  run_id: string;
  sim_date: string | null;
  checkpoint: string | null;
  started_by: string | null;
  created: string;
  state: string | null;
  message: string | null;
  over: boolean;
  failed: boolean;
}

// reports/reconcile/<run_id>.json, written by reconcile.py. An incomplete or
// failed run has `error` and no comparison.
export interface ReconcileReport {
  run_id: string;
  sim_date: string;
  checkpoint: string;
  started_at: string;
  finished_at: string;
  verdict: "equal" | "explained" | "unexplained" | "incomplete" | "error";
  error?: string;
  scope?: {
    first_batch: number;
    last_batch: number;
    batches: number;
    last_usable_batch: number;
    ledger_batches: number;
    limited_by: string | null;
    closed_until: string;
    not_read_before_start: number;
    not_read_after_end: number;
  };
  bars?: { compared: number; batch: number; stream: number; equal: number; explained: number; unexplained: number; duplicates: number };
  trades?: { batch: number; stream: number; difference: number };
  dropped?: {
    dropped_by_watermark: number;
    in_open_minutes: number;
    other_dates: number;
    late_duplicates: number;
    batches_that_disagree: { batch_id: number; spark_dropped: number; late: number }[];
  };
  input?: { not_in_lake: number; batches_with_lost_records: number[] };
  batch_table?: { table: string; rows: number };
  samples?: { security_id: string; window_start: string; status: string; batch: ReconcileBar | null; stream: ReconcileBar | null }[];
}

export interface ReconcileView {
  active: string[];
  max_concurrent: number;
  runs: ReconcileRun[];
  reports: ReconcileReport[];
  dates: string[];
  checkpoints: string[];
  default_checkpoint: string;
}

// ClickHouse (K.7a, DESIGN §7.6): one table per ingestion path.
export interface ClickHouseView {
  database: string;
  paths: { table: string; title: string; group: string; connector: string | null }[];
  // Only with Kafka Connect (K.7b): what Strimzi reports about its connectors.
  connect: { connectors: Connector[]; error: string | null } | null;
  replicas: {
    name: string;
    error: string | null;
    tables: { table: string; rows: number; newest_age_ms: number | null }[];
  }[];
  latency: { table: string; records: number; p50_ms: number | null; p99_ms: number | null }[];
  bars: ClickHouseBar[];
  errors: { records: number; last_error: string; last_at: string } | null;
}

export interface Connector {
  name: string;
  state: string | null;
  error: string | null;
  tasks: { id: number; state: string; error: string | null }[];
  restarts: number;
  exactly_once: boolean;
}

export interface ClickHouseBar {
  security_id: string;
  ticker: string;
  sim_date: string;
  window_start: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  vwap: number;
  trade_count: number;
}

export interface ClickHouseReconcile {
  topic: string;
  paths: {
    table: string;
    title: string;
    group: string;
    state: "waiting" | "equal" | "different" | "expired";
    as_of?: string;
    age_s?: number;
    auditor_clean?: boolean;
    duplicates?: number;
    missing?: number;
    invalid?: number;
    partitions: {
      partition: number;
      first: number;
      last: number;
      poison: number;
      expected: number;
      rows: number;
      duplicates: number;
      missing: number;
    }[];
  }[];
}

// The example's Iceberg tables in Polaris (GET /api/lake/iceberg, K.5a).
export interface IcebergView {
  catalog: string;
  namespace: string;
  exists: boolean;
  principal?: string;
  tables: {
    name: string;
    location: string;
    format_version: number;
    current_snapshot_id: number | null;
    schema: { name: string; type: unknown; required: boolean }[] | null;
    partitioning: { name: string; transform: string }[] | null;
    snapshot_count: number;
    snapshots: { snapshot_id: number; timestamp_ms: number; summary: Record<string, string> }[];
  }[];
}

export interface RunState {
  run_id: string;
  target: string;
  count: number;
  published: number;
  delivered: number;
  phase: string;
  started_at: string;
  finished_at?: string;
  message?: string;
  dropped?: number;
  // librdkafka's statistics of the run (B2, B3, B6, D1, O4).
  producer?: {
    seconds: number;
    queue_full: number;
    blocked_ms: number;
    throttle_ms_max: number;
    queue_ms_avg: number;
    queue_ms_max: number;
    rtt_ms_avg: number;
    sent_bytes: number;
    records_per_batch: number;
    request_timeouts?: number;
    disconnects?: number;
  };
}

// market-sim's bounded runs (K.4b): key market-sim/run/<id>.
export interface LabRun {
  id: string;
  control: LabControl | null;
  state: RunState | null;
  state_updated_at: string | null;
}

export interface LabView {
  loaded: boolean;
  components: LabComponent[];
  runs: LabRun[];
  platform: {
    kafka: string | null;
    cruise_control: { enabled: boolean | null; switch: string };
    kafka_exporter: { configured: boolean | null; series: number };
    metrics_reporter: { type: string | null; brokers_reporting: number };
    prometheus: boolean;
    scrapes: { pod: string; up: boolean }[];
  };
}

export interface LabChange {
  component: string;
  generation: number;
  offset: number;
  reset: boolean;
  spec: Record<string, unknown>;
  desired: Record<string, unknown>;
  disruptive: string[];
  pending_until_next_day: string[];
}

// ---- the timeline, a group's evidence and the brokers (K.4b, crates/kafka-console/src/lab.rs)

export interface LabEvent {
  component: string;
  instance: string;
  at: string;
  kind: string;
  sim_time?: string;
  details?: Record<string, unknown>;
}

export interface TimelineGroup {
  group: string;
  last_at: string;
  topic: string | null;
  instances: string[];
}

export interface TimelineView {
  events: LabEvent[];
  matching: number;
  groups: TimelineGroup[];
  buffer: { events: number; max: number; from: string | null; dropped_until: string | null };
}

export interface EvidenceSpan {
  first: number;
  last: number;
  instances?: string[];
}

export interface EvidenceMove {
  from: string;
  to: string;
  released_by: string;
  released_at: string;
  assigned_at: string;
  seconds: number;
}

export interface EvidenceOwner {
  instance: string;
  assigned_at: string;
  released_at?: string;
  released_by?: string;
}

export interface PartitionEvidence {
  partition: number;
  ranges: number;
  records: number;
  covered: number;
  duplicates: number;
  overlaps: EvidenceSpan[];
  gaps: number;
  missing: EvidenceSpan[];
  expected_from?: number;
  last_processed?: number;
  high?: number;
  unconsumed?: number;
  owners: EvidenceOwner[];
  moves: EvidenceMove[];
  processed_by: Record<string, number>;
}

export interface EvidenceView {
  evidence: {
    group: string;
    topic: string;
    events: number;
    records: number;
    covered: number;
    duplicates: number;
    gaps: number;
    moved: number[];
    partitions: PartitionEvidence[];
  };
  first_event: string | null;
  last_event: string | null;
  complete: boolean;
}

export interface PartitionRow {
  topic: string;
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
}

export interface BrokersView {
  cluster: ClusterView;
  ex11: {
    topics: number;
    partitions: number;
    brokers: { id: number; leaders: number; replicas: number; in_isr: number }[];
    under_replicated: PartitionRow[];
    offline: PartitionRow[];
  };
  stop_a_broker: string;
}

// ---- the lake and the auditor (K.4a, crates/kafka-console/src/lake.rs)

export interface LakeObject {
  key: string;
  size: number | null;
  last_modified: string | null;
  partition: number | null;
  first: number | null;
  last: number | null;
}

export interface LakeListing {
  bucket: string;
  prefix: string;
  prefixes: string[];
  objects: LakeObject[];
  next_token: string | null;
}

export interface OffsetRange {
  first: number;
  last: number;
}

export interface LakePartition {
  partition: number;
  batches: number;
  objects: number;
  bytes: number;
  first: number | null;
  last: number | null;
  gaps: OffsetRange[];
  overlaps: [OffsetRange, OffsetRange][];
  committed: number | null;
  committed_not_in_lake: number;
  log_start: number;
  log_end: number;
}

export interface LakeCoverage {
  bucket: string;
  topic: string;
  group: string;
  objects: number;
  bytes: number;
  truncated: boolean;
  clean: boolean;
  partitions: LakePartition[];
}

export interface ParquetPreview {
  key: string;
  size: number;
  last_modified: string | null;
  name: { topic: string; sim_date: string; hour: number; partition: number; first: number; last: number } | null;
  rows: number;
  row_groups: number;
  created_by: string | null;
  compression: string | null;
  columns: { name: string; physical: string; logical: string | null }[];
  metadata: Record<string, string | null>;
  preview: Record<string, unknown>[];
}

export interface AuditTopic {
  records: number;
  keys: number;
  gaps: number;
  missing: number;
  duplicates: number;
  reordered: number;
  baseline_keys: number;
  poison: number;
  bar_violations: number;
  latency: { count: number; p50_s: number | null; p99_s: number | null; mean_s: number | null };
}

export interface AuditReport {
  clean: boolean;
  running: boolean;
  view: { since: string; sim_date: string | null; day_start: string | null; partitions: number; from_day_start: number };
  topics: Record<string, AuditTopic>;
  recent: { kind: string; topic: string; partition: number; offset: number; key: string; detail: string }[];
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
  if (!r.ok) throw await errorOf(r);
  return (await r.json()) as T;
}

// The BFF refuses a change without this header (CSRF protection: a cross-site
// request can't set it without a CORS preflight, which the BFF never grants).
const CSRF = { "X-Requested-By": "kafka-console" };

// POST/PATCH/DELETE a JSON body; the JSON answer, or an ApiError with the BFF's message.
export async function send<T>(method: "POST" | "PATCH" | "DELETE", path: string, body: unknown): Promise<T> {
  const r = await fetch(`/api${path}`, {
    method,
    headers: { Accept: "application/json", "Content-Type": "application/json", ...CSRF },
    credentials: "same-origin",
    body: JSON.stringify(body),
  });
  if (r.status === 401) window.location.reload();
  if (!r.ok) throw await errorOf(r);
  return (await r.json()) as T;
}

async function errorOf(r: Response): Promise<ApiError> {
  let message = r.statusText;
  try {
    message = ((await r.json()) as { error?: string }).error ?? message;
  } catch {
    // not JSON (e.g. an oauth2-proxy error page)
  }
  return new ApiError(r.status, message);
}

// Read a Server-Sent Events stream with fetch (EventSource hides HTTP statuses,
// e.g. the 429 for a fourth tail), calling onEvent per event until the server
// ends it or `signal` aborts.
export async function streamEvents(
  path: string,
  signal: AbortSignal,
  onEvent: (event: string, data: unknown) => void,
): Promise<void> {
  const r = await fetch(`/api${path}`, {
    headers: { Accept: "text/event-stream" },
    credentials: "same-origin",
    signal,
  });
  if (r.status === 401) window.location.reload();
  if (!r.ok || !r.body) throw await errorOf(r);
  const reader = r.body.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";
  for (;;) {
    const { value, done } = await reader.read();
    if (done) return;
    buffer += value;
    let end = buffer.indexOf("\n\n");
    while (end >= 0) {
      const block = buffer.slice(0, end);
      buffer = buffer.slice(end + 2);
      let event = "message";
      const data: string[] = [];
      for (const line of block.split("\n")) {
        if (line.startsWith("event:")) event = line.slice(6).trim();
        else if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
      }
      if (data.length > 0) onEvent(event, JSON.parse(data.join("\n")));
      end = buffer.indexOf("\n\n");
    }
  }
}
