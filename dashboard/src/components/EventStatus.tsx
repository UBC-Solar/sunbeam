import {Event} from "../api";

const compact = new Intl.NumberFormat(undefined, {notation: "compact", maximumFractionDigits: 1});

// How far the event has been processed, plus how many samples it has stored
export function EventStatus({event}: {event: Event}) {
  const through = event.processed_through
    ? `through ${new Date(event.processed_through).toISOString().slice(0, 19).replace("T", " ")} UTC`
    : "";
  const [label, color]: [string, string | null] = event.running
    ? ["Running", "var(--status-good)"]
    : event.status === "processed"
      ? ["Processed", "var(--status-neutral)"]
      : event.status === "partial"
        ? ["Partly processed", "var(--status-warning)"]
        : ["Not run", null];

  return (
    <span className="badge" title={through ? `Processed ${through}` : undefined}>
      <span
        className="badge-dot"
        style={color ? {background: color} : {border: "1px solid var(--text-muted)", boxSizing: "border-box"}}
      />
      {label}
      {event.sample_count > 0 && (
        <span className="text-muted" title={`${event.sample_count.toLocaleString()} samples stored`}>
          · {compact.format(event.sample_count)} samples
        </span>
      )}
    </span>
  );
}
