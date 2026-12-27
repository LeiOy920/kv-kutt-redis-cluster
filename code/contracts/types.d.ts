/** v1. All absolute times are Unix milliseconds. Durations ending in Ms use milliseconds. */
export type ErrorCode = "TIMEOUT" | "UNAVAILABLE" | "INVALID" | "STALE";
export type InstanceId = "A" | "B";
export type Level = 0 | 1 | 2;
export type Algorithm = "fixed" | "sliding" | "cms";
export type Strategy = "random" | "roundRobin" | "latency";
export type DomainId = number | string | null;
export type KvError = Error & { code: ErrorCode; cause?: unknown };
export const ERROR_CODES: { readonly [K in ErrorCode]: K };
export function createKvError(code: ErrorCode, message: string, cause?: unknown): KvError;

export interface LinkRecord {
  id: number;
  uuid: string;
  domain_id: DomainId;
  address: string;
  target: string;
  banned: boolean;
  domain?: string | null;
  user_id?: number | null;
  password?: null;
  expire_in?: string | null;
}
export interface Entry {
  /** Logical primary key even for a physical copy. */
  key: string;
  version: number;
  expiresAt: number | null;
  link: LinkRecord;
}
export interface CommitKeyVersion { key: string; version: number }
export interface CommitEvent {
  eventId: string;
  op: "create" | "update" | "rename" | "delete" | "ban" | "expire";
  source: InstanceId;
  committedAt: number;
  keys: CommitKeyVersion[];
}
export interface KvConfig {
  revision: number;
  store: "sql" | "single" | "cluster";
  detector: "off" | Algorithm;
  replicas: "off" | "fixed" | "adaptive";
  fixedKeys: string[];
  fixedCount: Level;
  route: Strategy;
  cache: "off" | "lru" | "lfu" | "hot";
  capacity: number;
  invalidation: "ttl" | "pubsub" | "hybrid";
  ttlMs: number;
}
export function buildLinkKey(domainId: DomainId | undefined, address: string): string;
/** Decoded IDs are strings. The default domain maps to null. */
export function parseLinkKey(key: string): { domainId: string | null; address: string };
export function buildCopyKey(copyIndex: 1 | 2, salt: number, primaryKey: string): string;
export function getPrimaryKey(key: string): string;
/** Validators return the original object or throw a KvError with code INVALID. */
export function validateConfig(input: unknown): KvConfig;
export function validateEntry(input: unknown): Entry;
export function validateCommitEvent(input: unknown): CommitEvent;

export interface NodeMetric {
  nodeId: string;
  role: "master" | "replica";
  masterId: string | null;
  healthy: boolean | null;
  readQps: number | null;
  usedBytes: number | null;
}
export interface HotItem { key: string; rate: number; level: Level }
export interface Detection extends HotItem {
  count: number;
  isHot: boolean;
  event: "enter" | "change" | "exit" | null;
}
export interface CopyRef { key: string; nodeId: string }
export interface RouteItem { key: string; copies: CopyRef[] }
export interface ReadCounts {
  original: number | null;
  copy: number | null;
  sql: number | null;
  fallback: number | null;
}
export interface MetricsSnapshot {
  schema: 1;
  at: number;
  instanceId: InstanceId;
  revision: number;
  windowMs: number;
  requests: number | null;
  errors: number | null;
  qps: number | null;
  p99Ms: number | null;
  errorRate: number | null;
  l1: { hits: number | null; misses: number | null; hitRate: number | null; size: number | null };
  nodes: NodeMetric[] | null;
  hot: HotItem[] | null;
  routes: RouteItem[] | null;
  reads: ReadCounts;
  totals: ReadCounts & { since: number; redisReads: number | null; l1Hits: number | null; l1Misses: number | null };
}

export interface Clock { now(): number }
export interface FakeClock extends Clock { set(ms: number): number; advance(ms: number): number }
export function createFakeClock(initialMs?: number): FakeClock;
export interface FakeBus {
  subscribe(listener: (message: CommitEvent) => void | Promise<void>): () => void;
  publish(message: CommitEvent): Promise<void>;
  dropNext(eventId: string): void;
}
export function createFakeBus(): FakeBus;
export interface SlotOwner { slot: number; nodeId: string }
export interface FakeSlotTable {
  ranges: { start: number; end: number; nodeId: string }[];
  samples: (SlotOwner & { key: string })[];
  getSlotOwner(key: string): SlotOwner;
}
export function createFakeSlotTable(): FakeSlotTable;
export interface ClusterClient {
  getSlotOwner(key: string): Promise<SlotOwner>;
  getMasterNodes(): Promise<{ nodeId: string; role: "master"; healthy: boolean }[]>;
  read(key: string): Promise<Entry | null>;
  remainingTtlMs(key: string): Promise<number> | number;
  discardCopy(key: string, version?: number): Promise<boolean> | boolean;
  writeIfFresh(key: string, entry: Entry, ttlMs: number): Promise<boolean>;
  invalidate(key: string, version: number): Promise<boolean>;
  collectClusterMetrics(): Promise<NodeMetric[]>;
  close(): Promise<void>;
}
export interface FakeCluster extends ClusterClient {
  remainingTtlMs(key: string): number;
  discardCopy(key: string, version?: number): boolean;
}
export interface HotDetector {
  observe(key: string, now?: number): Detection;
  tick(now?: number): Detection[];
  getTopK(n?: number): Detection[];
  snapshot(): Detection[];
  close(): Promise<void>;
}
export interface ReplicaRouter {
  reconcile(key: string, level: Level): Promise<RouteItem & { level: Level }>;
  setRoutes(items: RouteItem[]): void;
  routeRead(key: string, strategy?: Strategy): string[];
  recordRead(physicalKey: string, elapsedMs: number, ok: boolean): void;
  invalidateReplicas(key: string, version: number): Promise<{ removed: number; failedKeys: string[] }>;
  close(): Promise<void>;
}
export interface LocalCache {
  getLocal(key: string, now?: number): Entry | null;
  putLocal(key: string, entry: Entry, options?: { now?: number; level?: Level }): boolean;
  invalidate(message: CommitEvent): number;
  publish(message: CommitEvent): Promise<void>;
  /** Calling subscribe again simulates a reconnection. */
  subscribe(): Promise<void>;
  generation(): number;
  stats(): { hits: number; misses: number; evictions: number; size: number; staleRejected: number };
  dropNext(eventId: string): void;
  close(): Promise<void>;
}
export interface DashboardDependencies {
  getSnapshot(): MetricsSnapshot;
  getConfig(): KvConfig;
  applyConfig(config: KvConfig): Promise<KvConfig | void>;
}
export interface Response {
  status(status: number): Response;
  json(data: unknown): unknown;
}
export type Handler = (req: { body?: unknown }, res: Response) => Promise<unknown>;
export interface App {
  get(path: string, handler: Handler): unknown;
  put(path: string, handler: Handler): unknown;
}
export interface DashboardModule {
  register(app: App, deps?: Partial<DashboardDependencies>): void;
  close(): Promise<void>;
}
export interface Options<D> { config?: KvConfig; deps?: D }
export function createCluster(options?: Options<{ clock?: Clock; slotTable?: FakeSlotTable }>): FakeCluster;
export function createDetector(options?: Options<{ clock?: Clock }>): HotDetector;
export function createRouter(options?: Options<{ clock?: Clock; cluster?: ClusterClient; random?: () => number }>): ReplicaRouter;
export function createCache(options?: Options<{ clock?: Clock; bus?: FakeBus }>): LocalCache;
export function createDashboard(options?: Options<Partial<DashboardDependencies>>): DashboardModule;

export type Experiment = "smoke" | "E1" | "E2" | "E3" | "E4" | "E5" | "E6" | "E7" | "E8";
export interface PlanBase {
  runId: string;
  group: string;
  repeat: number;
  mode: "local" | "formal";
  seed: number;
  datasetSize: number;
  users: number;
  readPct: number;
  traffic: "zipf" | "uniform" | "trace";
  alpha: number;
  warmupSec: number;
  durationSec: number;
  instances: [string, string];
  config: KvConfig;
}
export type ExperimentPlan = PlanBase & (
  | { experiment: "E3"; algorithm: Algorithm; tracePath: string }
  | { experiment: "E6"; loss: "normal" | "drop"; pollMs: number; observationMs: number }
  | { experiment: Exclude<Experiment, "E3" | "E6"> }
);
export interface ExperimentSummary {
  runId: string;
  experiment: Experiment;
  group: string;
  repeat: number;
  status: "passed" | "failed" | "incomplete";
  metrics: Record<string, unknown>;
  limitations: string[];
}

export const defaults: {
  schema: 1;
  config: KvConfig;
  linkPrefix: "link:";
  copyPrefix: "copy:";
  channel: "kv:invalidate:v1";
  ports: Record<InstanceId | "dashboard" | "mock", number>;
  auth: {
    experimentEnv: string;
    /** Optional preallocated ID on experiment management requests. */
    eventIdHeader: "X-KV-Event-Id";
    internalHeader: string; internalEnv: string; adminHeader: string; adminEnv: string;
  };
  paths: Record<"metrics" | "config" | "hot" | "routes" | "invalidate" | "reset" | "dropNext" | "run", string>;
  cluster: { versionGuardMs: number; maxTtlMs: number; refillDeadlineMs: number };
  controller: { leader: "A"; tickMs: number; maxAgeMs: number };
  detector: {
    windowMs: number; bucketMs: number; topK: number;
    cms: { width: number; depth: number; candidates: number };
    promote: [number, number]; demote: [number, number]; consecutive: number;
  };
  router: { saltAttempts: number; cooldownMs: number; weight: number; probeEvery: number };
  metrics: { windowMs: number; pollMs: number };
  experiment: Pick<PlanBase, "mode" | "seed" | "datasetSize" | "users" | "readPct" | "traffic" |
    "alpha" | "warmupSec" | "durationSec" | "instances"> & {
    seeds: number[]; repeats: number; targetPrefix: string;
    smoke: { datasetSize: number; users: number; durationSec: number };
    e3: {
      durationSec: number; requestsPerSec: number; hotRequestsPerSec: number; backgroundKeys: number;
      hotIntervalsSec: Record<"X" | "Y", [number, number]>;
    };
    e4: { fixedKeys: string[] };
    e6: { pollMs: number; observationMs: number; loss: ("normal" | "drop")[] };
    e7: { swapSec: number[]; addresses: string[]; baselineSec: number; recoverySec: number; tolerance: number };
  };
};
