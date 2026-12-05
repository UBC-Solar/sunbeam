// @ts-ignore
const API_BASE_URL = import.meta.env.VITE_API_BASE_URL ?? "/api";

export type WorkerStatus =
  | "requested"
  | "building"
  | "starting"
  | "running"
  | "stop_requested"
  | "stopping"
  | "completed"
  | "failed"
  | "lost"
  | "cancelled";

export const ACTIVE_STATUSES: WorkerStatus[] = [
  "requested",
  "building",
  "starting",
  "running",
  "stop_requested",
  "stopping",
];

export type WorkerRun = {
  id: string;
  event_id: number;
  pipeline_edition: string;
  image_tag: string | null;
  status: WorkerStatus;
  host: string | null;
  container_id: string | null;
  container_name: string | null;
  status_message: string | null;
  stop_requested: boolean;
  influx_connection_id: number | null;
  // A snapshot of the connection's name at launch; external workers report their URL and bucket instead
  influx_connection_name: string | null;
  // The git ref the image was built from (null: the server's own copy of the code), and its commit
  source_ref: string | null;
  source_sha: string | null;
  reprocess: boolean;
  created_at: string;
  started_at: string | null;
  last_heartbeat_at: string | null;
  stopped_at: string | null;
  failure_reason: string | null;
  // What an active run's stages report as wrong right now; null for a run that has ended or hasn't reported yet
  health: HealthIssue[] | null;
};

// Something a stage reports as wrong right now, e.g. a telemetry signal without data
export type HealthIssue = {
  stage: string;
  subject: string;
  // Short, so issues with the same problem group: "No data"
  problem: string;
  // Data time
  since: string | null;
};

export type Event = {
  id: number;
  name: string;
  vehicle_id: number;
  description: string | null;
  starts_at: string;
  ends_at: string | null;
  pipeline_edition: string;
  // The edition's stages this event runs
  stages: string[];
  // Those the server's copy of the code lacks: the event can only be launched from a git ref that has them
  unregistered_stages: string[];
  // The event's end has passed: a worker works through it as fast as it can, rather than following it live
  has_ended: boolean;
  // "ongoing" while a worker runs it; otherwise "processed" (to its end), "partial" (a run stopped part of the way;
  // the next one resumes from processed_through), or "unprocessed"
  status: "unprocessed" | "ongoing" | "partial" | "processed";
  // How far the event has been processed
  processed_through: string | null;
  // A worker run for the event hasn't finished
  running: boolean;
  // Samples stored for the event; the server refreshes it at most every 5 s
  sample_count: number;
};

// What creating or editing an event sends; ends_at null means an ongoing event, run live
export type EventFields = {
  name: string;
  vehicle_id: number;
  description: string | null;
  starts_at: string;
  ends_at: string | null;
  pipeline_edition: string;
  stages: string[];
};

export type Vehicle = {
  id: number;
  name: string;
  description: string | null;
  // A vehicle can only be deleted once it has none
  event_count: number;
};

export type VehicleFields = {
  name: string;
  description: string | null;
};

export type PipelineEdition = {
  id: string;
  name: string;
  // The stages an event of this edition can run
  stages: string[];
};

export type ConnectionFields = {
  url: string;
  organization: string;
  bucket: string;
  token: string;
};

export type Connection = ConnectionFields & {
  id: number;
  name: string;
  kind: "influxdb";
  is_default: boolean;
  created_at: string;
  updated_at: string;
  last_tested_at: string | null;
  last_test_ok: boolean | null;
  last_test_detail: string | null;
};

export type ConnectionTestResult = {
  ok: boolean;
  detail: string;
  steps: {name: string; ok: boolean; detail: string}[];
  window_start: string | null;
  window_end: string | null;
};

// The worker always runs the event's own pipeline edition
export type LaunchOptions = {
  influxConnectionId: number | null;
  // A git branch, tag, or full commit SHA; null builds from the server's own copy of the code
  sourceRef: string | null;
  reprocess: boolean;
};

export type StageMetric = {
  name: string;
  total_ms: number;
  avg_ms: number;
  max_ms: number;
  calls: number;
};

// One pipeline's timing since the last report; a worker lists them in a fixed order (fastest first)
export type PipelineMetric = {
  name: string;
  frequency: number | null;
  total_ms: number;
  avg_ms: number;
  // The slowest tick; null from workers built before it was reported
  max_ms: number | null;
  ticks: number;
  late_now_ms: number;
  late_max_ms: number;
  stages: StageMetric[];
};

// How far a worker is through its event. With no end there's no fraction or total.
export type RunProgress = {
  start: string;
  end: string | null;
  current: string;
  // Caught up with the wall clock, rather than working through older telemetry
  live: boolean;
  behind_s: number;
  fraction: number | null;
  processed_s: number;
  total_s: number | null;
  elapsed_s: number;
  // How old the newest processed data is, by the worker's clock
  lag_s: number;
  speed: number | null;
  eta_s: number | null;
};

// Something the worker kept with the run: a warning or error, or anything a stage logged
export type RunLogEntry = {
  id: number;
  logged_at: string;
  // The event time being processed, for an entry from a stage
  data_ts: string | null;
  level: string;
  source: string;
  message: string;
};

export type WriterQueueStats = {
  queue_depth: number;
  queue_capacity: number;
  queue_high_water: number;
  frames_enqueued: number;
  frames_written: number;
  batches_flushed: number;
  avg_flush_ms: number;
  max_flush_ms: number;
};

export type WorkerMetrics = {
  idle_pct: number;
  busy_pct: number;
  writer_ms: number;
  pipelines: PipelineMetric[];
  // Null until the writer has flushed once
  writer_queue: WriterQueueStats | null;
  progress: RunProgress | null;
  health: HealthIssue[];
  reported_at: string;
};

// The newest `limit` entries, or with `after` (an entry's id) the first `limit` after it
export async function getRunLog(
  workerId: string,
  {limit = 500, after}: {limit?: number; after?: number} = {},
): Promise<RunLogEntry[]> {
  const params = new URLSearchParams({limit: String(limit)});
  if (after !== undefined) params.set("after", String(after));
  return asJson(await fetch(`${API_BASE_URL}/workers/${workerId}/run-log?${params}`));
}

export type WorkerLogs = {
  lines: string[];
};

async function asJson<T>(response: Response): Promise<T> {
  if (!response.ok) {
    // FastAPI puts the reason in "detail"; fall back to the status line when there isn't one
    let detail: unknown = null;
    try {
      detail = (await response.json()).detail;
    } catch {
      // Not JSON
    }
    throw new Error(typeof detail === "string" ? detail : `${response.status} ${response.statusText}`);
  }
  if (response.status === 204) {
    return undefined as T;
  }
  return response.json();
}

function jsonRequest(method: string, body?: unknown): RequestInit {
  return {
    method,
    headers: {"Content-Type": "application/json"},
    body: body === undefined ? undefined : JSON.stringify(body),
  };
}

export async function getEvents(): Promise<Event[]> {
  return asJson(await fetch(`${API_BASE_URL}/events`));
}

export async function createEvent(fields: EventFields): Promise<Event> {
  return asJson(await fetch(`${API_BASE_URL}/events`, jsonRequest("POST", fields)));
}

export async function updateEvent(id: number, fields: Partial<EventFields>): Promise<Event> {
  return asJson(await fetch(`${API_BASE_URL}/events/${id}`, jsonRequest("PATCH", fields)));
}

// Also deletes the event's samples, signals and worker run history
export async function deleteEvent(id: number): Promise<void> {
  return asJson(await fetch(`${API_BASE_URL}/events/${id}`, {method: "DELETE"}));
}

export async function getVehicles(): Promise<Vehicle[]> {
  return asJson(await fetch(`${API_BASE_URL}/vehicles`));
}

export async function createVehicle(fields: VehicleFields): Promise<Vehicle> {
  return asJson(await fetch(`${API_BASE_URL}/vehicles`, jsonRequest("POST", fields)));
}

export async function updateVehicle(id: number, fields: Partial<VehicleFields>): Promise<Vehicle> {
  return asJson(await fetch(`${API_BASE_URL}/vehicles/${id}`, jsonRequest("PATCH", fields)));
}

// Refused while the vehicle has events
export async function deleteVehicle(id: number): Promise<void> {
  return asJson(await fetch(`${API_BASE_URL}/vehicles/${id}`, {method: "DELETE"}));
}

export async function getPipelineEditions(): Promise<PipelineEdition[]> {
  return asJson(await fetch(`${API_BASE_URL}/pipeline-editions`));
}

// Polled every few seconds, so only the most recent runs rather than every run ever
const WORKER_LIST_LIMIT = 50;

export async function getWorkers(): Promise<WorkerRun[]> {
  return asJson(await fetch(`${API_BASE_URL}/workers?limit=${WORKER_LIST_LIMIT}`));
}

export async function getConnections(): Promise<Connection[]> {
  return asJson(await fetch(`${API_BASE_URL}/connections`));
}

export async function createConnection(
  fields: ConnectionFields & {name: string; is_default?: boolean},
): Promise<Connection> {
  return asJson(await fetch(`${API_BASE_URL}/connections`, jsonRequest("POST", fields)));
}

export async function updateConnection(
  id: number,
  fields: Partial<ConnectionFields & {name: string}>,
): Promise<Connection> {
  return asJson(await fetch(`${API_BASE_URL}/connections/${id}`, jsonRequest("PATCH", fields)));
}

export async function deleteConnection(id: number): Promise<void> {
  return asJson(await fetch(`${API_BASE_URL}/connections/${id}`, {method: "DELETE"}));
}

export async function makeDefaultConnection(id: number): Promise<Connection> {
  return asJson(await fetch(`${API_BASE_URL}/connections/${id}/default`, {method: "POST"}));
}

// Test settings before they're saved; with an event, also require data over its window
export async function testConnectionFields(
  fields: ConnectionFields,
  eventId: number | null,
): Promise<ConnectionTestResult> {
  return asJson(
    await fetch(`${API_BASE_URL}/connections/test`, jsonRequest("POST", {...fields, event_id: eventId})),
  );
}

// Test a saved connection; the result is recorded on it
export async function testConnection(id: number, eventId: number | null): Promise<ConnectionTestResult> {
  const query = eventId === null ? "" : `?event_id=${eventId}`;
  return asJson(await fetch(`${API_BASE_URL}/connections/${id}/test${query}`, {method: "POST"}));
}

export async function launchWorker(eventId: number, options: LaunchOptions): Promise<WorkerRun> {
  const response = await fetch(
    `${API_BASE_URL}/workers/launch`,
    jsonRequest("POST", {
      event_id: eventId,
      influx_connection_id: options.influxConnectionId,
      source_ref: options.sourceRef,
      reprocess: options.reprocess,
    }),
  );

  return asJson(response);
}

export async function stopWorker(workerId: string): Promise<WorkerRun> {
  const response = await fetch(`${API_BASE_URL}/workers/${workerId}/stop`, {
    method: "POST",
  });

  return asJson(response);
}

export async function getWorkerMetrics(
  workerId: string,
): Promise<WorkerMetrics | null> {
  const response = await fetch(`${API_BASE_URL}/workers/${workerId}/metrics`);

  if (response.status === 404) {
    return null;
  }

  return asJson(response);
}

export async function getWorkerLogs(
  workerId: string,
  tail = 500,
): Promise<WorkerLogs | null> {
  const response = await fetch(
    `${API_BASE_URL}/workers/${workerId}/logs?tail=${tail}`,
  );

  if (response.status === 404) {
    return null;
  }

  return asJson(response);
}

// A full commit SHA is too long to show; branch and tag names are shown as they are
export function shortRef(ref: string): string {
  return /^[0-9a-f]{40}$/.test(ref) ? ref.slice(0, 7) : ref;
}

export function workerLogStreamUrl(workerId: string, tail = 200): string {
  return `${API_BASE_URL}/workers/${workerId}/logs/stream?tail=${tail}`;
}