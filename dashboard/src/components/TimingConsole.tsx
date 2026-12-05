import {useEffect, useLayoutEffect, useMemo, useRef, useState} from "react";
import {PipelineMetric, RunProgress, WorkerMetrics} from "../api";
import {formatRelative} from "../time";

// A running worker's metrics as a dense, monospaced readout: progress through the event, scheduler load, and where the time goes,
// pipeline by pipeline. Rows keep the worker's order (fastest pipeline first, stages in the order they run), so the
// readout holds still between reports.

// Stages often take microseconds, so those are shown as such rather than as 0.00ms
function fmtMs(ms: number): string {
  if (ms >= 1000) return `${(ms / 1000).toFixed(2)}s`;
  if (ms >= 1) return `${ms.toFixed(ms < 10 ? 2 : 1)}ms`;
  return `${Math.round(ms * 1000)}µs`;
}

function fmtSeconds(seconds: number | null): string {
  if (seconds === null) return "—";

  const total = Math.round(seconds);
  const days = Math.floor(total / 86400);
  const hours = Math.floor((total % 86400) / 3600);
  const minutes = Math.floor((total % 3600) / 60);
  const secs = total % 60;

  if (days > 0) return `${days}d ${hours}h`;
  if (hours > 0) return `${hours}h ${String(minutes).padStart(2, "0")}m`;
  if (minutes > 0) return `${minutes}m ${String(secs).padStart(2, "0")}s`;
  return `${secs}s`;
}

// "17:41:06", or "2024-07-17 17:41:06" when the event spans more than one day; with tenths, "17:41:06.3"
function utcClock(iso: string, withDate: boolean, tenths = false): string {
  const text = new Date(iso).toISOString();
  const time = text.slice(11, tenths ? 21 : 19);
  return withDate ? `${text.slice(0, 10)} ${time}` : time;
}

const BAR_SEGMENTS = 24;

// A bar of whole segments, like a terminal's block characters; `smooth` lets the last one fill gradually, for a bar
// that moves
function SegmentBar({fraction, tone = "accent", smooth = false}: {fraction: number; tone?: "accent" | "dim"; smooth?: boolean}) {
  const exact = Math.max(0, Math.min(1, fraction)) * BAR_SEGMENTS;
  const filled = smooth ? exact : Math.round(exact);
  return (
    <span className="console-bar" aria-hidden>
      <span className={`console-bar-fill ${tone}`} style={{width: `calc(${filled} * var(--segment))`}} />
    </span>
  );
}

function Stat({label, value}: {label: string; value: string}) {
  return (
    <span className="console-stat">
      <span className="console-dim">{label}</span> {value}
    </span>
  );
}

// The parts of the progress that move steadily between reports
type Moving = {
  current: number;
  fraction: number | null;
  behind_s: number;
  processed_s: number;
  elapsed_s: number;
  eta_s: number | null;
};

function moving(progress: RunProgress): Moving {
  const {fraction, behind_s, processed_s, elapsed_s, eta_s} = progress;
  return {current: Date.parse(progress.current), fraction, behind_s, processed_s, elapsed_s, eta_s};
}

function mix(from: Moving, to: Moving, t: number): Moving {
  const at = (a: number, b: number) => a + (b - a) * t;
  const maybe = (a: number | null, b: number | null) => (a === null || b === null ? b : at(a, b));
  return {
    current: at(from.current, to.current),
    fraction: maybe(from.fraction, to.fraction),
    behind_s: at(from.behind_s, to.behind_s),
    processed_s: at(from.processed_s, to.processed_s),
    elapsed_s: at(from.elapsed_s, to.elapsed_s),
    eta_s: maybe(from.eta_s, to.eta_s),
  };
}

// How often the moving parts are redrawn
const FRAME_MS = 50;
// Each report is eased into over a little longer than reports are apart, so the readout keeps moving until the
// next one rather than stopping to wait for it
const EASE_STRETCH = 1.25;
// Reports further apart than this aren't eased between
const MAX_EASED_GAP_MS = 3000;

type Easing = {from: Moving; to: Moving; startedAt: number; durationMs: number; reportedAt: string};

// The progress as of a moment ago: the worker reports about once a second, so rather than jumping from report to
// report the readout moves steadily from what it's showing towards the latest. It's a report behind, so it
// understates progress slightly, and never goes backwards.
function useSmoothed(progress: RunProgress, reportedAt: string): RunProgress {
  const easing = useRef<Easing | null>(null);
  const [, redraw] = useState(0);

  const shown = (now: number): Moving => {
    const e = easing.current;
    if (!e) return moving(progress);
    return mix(e.from, e.to, Math.min(1, (now - e.startedAt) / e.durationMs));
  };

  useLayoutEffect(() => {
    const now = performance.now();
    const previous = easing.current;
    const to = moving(progress);
    const apartMs = previous ? Date.parse(reportedAt) - Date.parse(previous.reportedAt) : 0;
    if (!previous || apartMs <= 0 || apartMs > MAX_EASED_GAP_MS) {
      // Nothing to ease from, or the last report seen is too old to ease from (the tab was in the background, or
      // the worker went quiet): show the new one as it is
      easing.current = {from: to, to, startedAt: now, durationMs: 1, reportedAt};
    } else {
      const durationMs = Math.max(200, apartMs) * EASE_STRETCH;
      easing.current = {from: shown(now), to, startedAt: now, durationMs, reportedAt};
    }
    redraw((n) => n + 1);
    // Keyed on the report: polling more often than the worker reports sees the same one again
  }, [reportedAt]);

  useEffect(() => {
    const timer = setInterval(() => redraw((n) => n + 1), FRAME_MS);
    return () => clearInterval(timer);
  }, []);

  const now = shown(performance.now());
  return {...progress, ...now, current: new Date(now.current).toISOString()};
}

// How long after a report the live clock keeps running without the next one
const LIVE_PROJECTION_MS = 2000;

// Where the worker is in its event: catching up on what has already happened, or following it live
function ProgressSection({progress: reported, reportedAt}: {progress: RunProgress; reportedAt: string}) {
  const progress = useSmoothed(reported, reportedAt);
  const receivedAt = useMemo(() => Date.now(), [reportedAt]);
  const withDate = progress.end === null || progress.start.slice(0, 10) !== progress.end.slice(0, 10);

  // Live, the worker keeps pace with the wall clock, its lag behind it, so that's where it is now (to the tenth of a
  // second) rather than where the last report said. Only for a moment past each report, so a worker that has
  // stopped reporting doesn't look like it's still going.
  const current = progress.live
    ? new Date(Math.min(Date.now(), receivedAt + LIVE_PROJECTION_MS) - reported.lag_s * 1000).toISOString()
    : progress.current;
  const at = utcClock(current, withDate, progress.live);

  return (
    <div className="console-section">
      <div className="console-line">
        <span className="console-label">
          {/* Keyed on the report, so it blinks again with each one, and stays dim if they stop coming */}
          {progress.live && <span key={reportedAt} className="live-pulse" />}
          {progress.live ? "live" : "catching up"}
        </span>
        {progress.fraction !== null && (
          <>
            <SegmentBar fraction={progress.fraction} smooth />
            <span className="console-strong">{(progress.fraction * 100).toFixed(1)}%</span>
          </>
        )}
      </div>
      <div className="console-line console-stats">
        <Stat label="at" value={progress.end === null ? `${at} UTC` : `${at} of ${utcClock(progress.end, withDate)} UTC`} />
        {progress.live ? (
          <Stat label="lag" value={`${progress.lag_s.toFixed(1)}s`} />
        ) : (
          <Stat label="behind" value={fmtSeconds(progress.behind_s)} />
        )}
      </div>
      <div className="console-line console-stats">
        {/* Live, the speed is the wall clock's and there's nothing left to catch up on; the run's average speed
            (catch-up included) and a remaining of 0 would only mislead */}
        {!progress.live && (
          <Stat label="speed" value={progress.speed === null ? "—" : `×${Math.round(progress.speed).toLocaleString()}`} />
        )}
        <Stat label="elapsed" value={fmtSeconds(progress.elapsed_s)} />
        {!progress.live && progress.eta_s !== null && <Stat label="remaining" value={fmtSeconds(progress.eta_s)} />}
        {progress.total_s !== null && <Stat label="window" value={fmtSeconds(progress.total_s)} />}
      </div>
    </div>
  );
}

function PipelineRows({pipeline, totalMs}: {pipeline: PipelineMetric; totalMs: number}) {
  const late = pipeline.late_now_ms > 0.5;
  const isIngress = pipeline.name.startsWith("Ingress");
  const share = (ms: number) => (totalMs > 0 ? ms / totalMs : 0);

  return (
    <>
      <div className="console-row pipeline">
        <span className="console-name">
          {pipeline.name}
          {late && <span className="console-warn"> late {fmtMs(pipeline.late_now_ms)}</span>}
        </span>
        <span className="console-num">{fmtMs(pipeline.avg_ms)}</span>
        <span className="console-num">{pipeline.max_ms === null ? "—" : fmtMs(pipeline.max_ms)}</span>
        <SegmentBar fraction={share(pipeline.total_ms)} />
        <span className="console-num">{Math.round(share(pipeline.total_ms) * 100)}%</span>
      </div>
      {/* An ingress pipeline is its one ingress stage; listing it again would only repeat the row above */}
      {!isIngress && pipeline.stages.map((stage, i) => (
        <div className="console-row stage" key={stage.name}>
          <span className="console-name">
            <span className="console-tree">{i === pipeline.stages.length - 1 ? "└" : "├"}</span>
            {stage.name}
          </span>
          <span className="console-num">{fmtMs(stage.avg_ms)}</span>
          <span className="console-num">{fmtMs(stage.max_ms)}</span>
          <SegmentBar fraction={share(stage.total_ms)} tone="dim" />
          <span className="console-num">{Math.round(share(stage.total_ms) * 100)}%</span>
        </div>
      ))}
    </>
  );
}

export function TimingConsole({metrics}: {metrics: WorkerMetrics}) {
  const queue = metrics.writer_queue;
  // Every bar is a share of the same whole, so a stage's bar can be read against its pipeline's
  const totalMs = metrics.pipelines.reduce((sum, p) => sum + p.total_ms, 0);

  return (
    <div className="console">
      {metrics.progress && <ProgressSection progress={metrics.progress} reportedAt={metrics.reported_at} />}

      <div className="console-section">
        <div className="console-line">
          <span className="console-label">busy</span>
          <SegmentBar fraction={metrics.busy_pct / 100} />
          <span className="console-strong">{metrics.busy_pct.toFixed(1)}%</span>
        </div>
        <div className="console-line console-stats">
          <Stat label="writer" value={fmtMs(metrics.writer_ms)} />
          {queue && (
            <Stat
              label="queue"
              value={`${queue.queue_depth.toLocaleString()}/${queue.queue_capacity.toLocaleString()}`}
            />
          )}
          {queue && <Stat label="flush" value={fmtMs(queue.avg_flush_ms)} />}
          <Stat label="reported" value={formatRelative(metrics.reported_at)} />
        </div>
      </div>

      <div className="console-section">
        <div className="console-row header">
          <span>pipeline</span>
          <span className="console-num">avg</span>
          <span className="console-num">max</span>
          <span>share</span>
          <span />
        </div>
        {metrics.pipelines.length === 0 && <div className="console-dim">No pipeline has run yet.</div>}
        {metrics.pipelines.map((pipeline) => (
          <PipelineRows key={pipeline.name} pipeline={pipeline} totalMs={totalMs} />
        ))}
      </div>
    </div>
  );
}
