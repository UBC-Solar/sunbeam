import {ReactNode, useEffect, useLayoutEffect, useRef, useState} from "react";
import {RunLogEntry, getRunLog, getWorkerLogs, workerLogStreamUrl} from "../api";

// A worker's log as a read-only terminal: the time, a coloured level and the logger (or stage) before each message.
//
// Two sources, one look:
// - the run's log (default): what the worker kept in the database (see RunLog). Everything it logged, DEBUG
//   included, except its timing lines (METRICS), which "Live timing" shows. Outlives the container, and exists for
//   workers started by hand.
// - "raw": the container's own output, for what the run's log can't have: a crash before logging started, an
//   out-of-memory kill. Docker prefixes every line with its own timestamp, and Python's logging adds its fields:
//     2026-11-07T22:55:10.0226Z 2026-11-07 22:55:10,022 INFO sunbeam.worker.preflight: Preflight server: OK
//   Lines without the Python fields (a traceback) keep the level of the line before them.

type Level = "DEBUG" | "INFO" | "WARNING" | "ERROR" | "CRITICAL";

// What a level toggle shows; ERR covers CRITICAL too
type Shown = "DEBUG" | "INFO" | "WARNING" | "ERROR";

const SHOWN_OF: Record<Level, Shown> = {
  DEBUG: "DEBUG",
  INFO: "INFO",
  WARNING: "WARNING",
  ERROR: "ERROR",
  CRITICAL: "ERROR",
};

const LEVELS: Level[] = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"];

type LogLine = {
  key: string | number;
  time: string | null;
  level: Level | null;
  logger: string | null;
  message: string;
  // The level of the latest line that had one; colours lines that don't
  context: Level | null;
};

const PATTERN =
  /^(?:(\d{4}-\d\d-\d\dT[\d:.]+Z?)\s)?(?:\d{4}-\d\d-\d\d (\d\d:\d\d:\d\d),(\d{3})\s+(DEBUG|INFO|WARNING|ERROR|CRITICAL)\s+([\w.]+):\s?)?(.*)$/;

// Colour codes Rich or Python might print; shown as plain text
const ANSI = /\x1b\[[0-9;]*m/g;

function parseRaw(lines: string[]): LogLine[] {
  let context: Level | null = null;
  return lines.map((raw, index) => {
    const [, dockerTime, time, millis, level, logger, message] = raw.replace(ANSI, "").match(PATTERN) ?? [];
    if (level) context = level as Level;
    return {
      key: index,
      time: time ? `${time}.${millis}` : dockerTime ? dockerTime.slice(11, 23) : null,
      level: (level as Level) ?? null,
      logger: logger ? logger.replace(/^sunbeam\./, "") : null,
      message: message ?? raw,
      context,
    };
  });
}

function fromRunLog(entries: RunLogEntry[]): LogLine[] {
  return entries.map((entry) => {
    const level = LEVELS.find((l) => l === entry.level.toUpperCase()) ?? null;
    return {
      key: entry.id,
      time: new Date(entry.logged_at).toISOString().slice(11, 23),
      level,
      logger: entry.source.replace(/^sunbeam\./, ""),
      message: entry.message,
      context: level,
    };
  });
}

const LEVEL_LABEL: Record<Level, string> = {DEBUG: "DBG", INFO: "INF", WARNING: "WRN", ERROR: "ERR", CRITICAL: "CRT"};

// Within a message: `key=` dimmed, OK and FAILED coloured
const HIGHLIGHT = /(\b[\w.]+=)|\b(OK)\b|\b(FAILED|Traceback)\b/g;

function Message({text}: {text: string}) {
  const parts: ReactNode[] = [];
  let last = 0;
  for (const match of text.matchAll(HIGHLIGHT)) {
    const index = match.index ?? 0;
    parts.push(text.slice(last, index));
    const [token, key, ok, failed] = match;
    const className = key ? "term-key" : ok ? "term-ok" : failed ? "term-bad" : "";
    parts.push(
      <span key={index} className={className}>
        {token}
      </span>,
    );
    last = index + token.length;
  }
  parts.push(text.slice(last));
  return <>{parts}</>;
}

function Line({line}: {line: LogLine}) {
  const level = line.level ?? line.context;
  // A line without its own level that follows an error is part of it, e.g. a traceback
  const continuation = !line.level && (level === "ERROR" || level === "CRITICAL");
  return (
    <div className={`term-line ${continuation ? "term-error-text" : ""} ${line.level ? `level-${line.level}` : ""}`}>
      <span className="term-time">{line.time ?? ""}</span>
      <span className={`term-level ${line.level ? `level-${line.level}` : ""}`}>
        {line.level ? LEVEL_LABEL[line.level] : ""}
      </span>
      <span className="term-text">
        {line.logger && <span className="term-logger">{line.logger} </span>}
        <Message text={line.message} />
      </span>
    </div>
  );
}

// The most a view holds: the newest lines of a run's log, which a stage logging every tick can go well past
const MAX_LINES = 5000;
const RUN_LOG_POLL_MS = 2000;

// The run's log: everything kept so far, then (while following) only what's new, by id
function useRunLog(workerId: string, following: boolean, enabled: boolean) {
  const [entries, setEntries] = useState<RunLogEntry[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  const lastId = useRef<number | null>(null);

  async function load() {
    setLoading(true);
    try {
      const all = await getRunLog(workerId, {limit: MAX_LINES});
      lastId.current = all.length ? all[all.length - 1].id : null;
      setEntries(all);
      setError(null);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    setEntries([]);
    lastId.current = null;
    if (enabled) load();
  }, [workerId, enabled]);

  useEffect(() => {
    if (!enabled || !following) return;
    let cancelled = false;
    const timer = setInterval(async () => {
      try {
        const fresh = await getRunLog(workerId, {limit: 1000, after: lastId.current ?? undefined});
        if (cancelled || fresh.length === 0) return;
        lastId.current = fresh[fresh.length - 1].id;
        setEntries((previous) => [...previous, ...fresh].slice(-MAX_LINES));
      } catch {
        // The next poll tries again
      }
    }, RUN_LOG_POLL_MS);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [workerId, following, enabled]);

  return {lines: fromRunLog(entries), error, loading, refresh: load};
}

// The container's raw output: its latest lines, or (while following) a stream of them
function useRawLog(workerId: string, following: boolean, enabled: boolean) {
  const [lines, setLines] = useState<string[]>([]);
  const [error, setError] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);

  async function load() {
    setLoading(true);
    setError(null);
    try {
      const result = await getWorkerLogs(workerId, 500);
      setLines(result?.lines ?? []);
    } catch (err) {
      setError((err as Error).message);
    } finally {
      setLoading(false);
    }
  }

  useEffect(() => {
    setLines([]);
    if (enabled && !following) load();
  }, [workerId, enabled, following]);

  useEffect(() => {
    if (!enabled || !following) return;
    // The stream starts with the latest lines itself, so it replaces what was loaded rather than repeating it
    setLines([]);
    setError(null);
    const source = new EventSource(workerLogStreamUrl(workerId, 500));
    source.onmessage = (event) => setLines((previous) => [...previous, event.data].slice(-MAX_LINES));
    source.onerror = () => setError("Live log stream disconnected.");
    return () => source.close();
  }, [workerId, following, enabled]);

  return {lines: parseRaw(lines), error, loading, refresh: load};
}

type WorkerLogProps = {
  workerId: string;
  // The container's name; null when there's no container, and so no raw output
  containerName: string | null;
  isActive: boolean;
};

const LEVEL_BUTTONS: {shown: Shown; label: string}[] = [
  {shown: "DEBUG", label: "DBG"},
  {shown: "INFO", label: "INF"},
  {shown: "WARNING", label: "WRN"},
  {shown: "ERROR", label: "ERR"},
];

export function WorkerLog({workerId, containerName, isActive}: WorkerLogProps) {
  const [raw, setRaw] = useState(false);
  const [shown, setShown] = useState<Set<Shown>>(new Set(["INFO", "WARNING", "ERROR"]));
  // A running worker's log follows along, as a terminal's would
  const [following, setFollowing] = useState(isActive);

  const runLog = useRunLog(workerId, following && isActive, !raw);
  const rawLog = useRawLog(workerId, following && isActive, raw);
  const {lines, error, loading, refresh} = raw ? rawLog : runLog;

  const bodyRef = useRef<HTMLDivElement>(null);
  // Follow new lines only while scrolled to the bottom, as a terminal does
  const stickRef = useRef(true);

  useEffect(() => {
    setRaw(false);
    setFollowing(isActive);
    stickRef.current = true;
  }, [workerId]);

  useEffect(() => {
    if (!isActive) setFollowing(false);
  }, [isActive]);

  // A line without a level (a traceback, raw output) goes with the level of the line before it
  const visible = lines.filter((line) => {
    const level = line.level ?? line.context;
    return level === null || shown.has(SHOWN_OF[level]);
  });
  const hidden = lines.length - visible.length;

  useLayoutEffect(() => {
    const body = bodyRef.current;
    if (body && stickRef.current) body.scrollTop = body.scrollHeight;
  }, [visible.length, raw]);

  function onScroll() {
    const body = bodyRef.current;
    if (body) stickRef.current = body.scrollHeight - body.scrollTop - body.clientHeight < 24;
  }

  function toggle(level: Shown) {
    setShown((previous) => {
      const next = new Set(previous);
      if (next.has(level)) next.delete(level);
      else next.add(level);
      return next;
    });
  }

  const actions = (
    <>
      {LEVEL_BUTTONS.map(({shown: level, label}) => (
        <button
          key={level}
          className={`terminal-button level-toggle level-${level} ${shown.has(level) ? "on" : ""}`}
          aria-pressed={shown.has(level)}
          onClick={() => toggle(level)}
        >
          {label}
        </button>
      ))}
      <span className="terminal-divider" />
      {containerName && (
        <button
          className={`terminal-button ${raw ? "on" : ""}`}
          aria-pressed={raw}
          title="The container's own output, including what happened before the worker could log anything"
          onClick={() => setRaw((on) => !on)}
        >
          raw
        </button>
      )}
      {isActive && (
        <button className={`terminal-button ${following ? "on" : ""}`} onClick={() => setFollowing((on) => !on)}>
          {following ? "● live" : "○ live"}
        </button>
      )}
      <button className="terminal-button" onClick={refresh} disabled={loading || (following && isActive)}>
        {loading ? "loading…" : "refresh"}
      </button>
    </>
  );

  const title = raw ? `${containerName} · raw output` : "worker log";

  return (
    <div className="terminal">
      <div className="terminal-bar">
        <span className="terminal-title">{title}</span>
        <span className="spacer" />
        {actions}
      </div>
      <div className="terminal-body" ref={bodyRef} onScroll={onScroll}>
        {error && <div className="term-line term-error-text">{error}</div>}
        {visible.map((line) => (
          <Line key={line.key} line={line} />
        ))}
        {!loading && !error && visible.length === 0 && (
          <div className="term-dim">
            {lines.length === 0
              ? raw
                ? "No output."
                : containerName
                  ? "Nothing logged yet. The raw output may have more."
                  : "Nothing logged yet."
              : "Nothing at the levels shown."}
          </div>
        )}
        {hidden > 0 && (
          <div className="term-dim term-hidden-note">
            {hidden.toLocaleString()} {hidden === 1 ? "line" : "lines"} at other levels hidden
          </div>
        )}
      </div>
    </div>
  );
}
