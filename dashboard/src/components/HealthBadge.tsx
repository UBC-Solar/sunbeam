import {HealthIssue} from "../api";

// A short name for what's wrong: the issue itself when there's one, the problem and a count when they share one
function summary(issues: HealthIssue[]): string {
  if (issues.length === 1) return `${issues[0].subject}: ${issues[0].problem.toLowerCase()}`;
  const problems = new Set(issues.map((issue) => issue.problem));
  if (problems.size === 1) return `${issues[0].problem} (${issues.length})`;
  return `${issues.length} issues`;
}

// Data time, which is UTC, as the run's log shows it
function sinceText(issue: HealthIssue): string {
  return issue.since ? ` since ${new Date(issue.since).toISOString().slice(11, 19)} UTC` : "";
}

function describe(issue: HealthIssue): string {
  return `${issue.subject}: ${issue.problem.toLowerCase()}${sinceText(issue)} (${issue.stage})`;
}

// Next to an active worker's status in its drawer: "Healthy", quietly, or a summary of what its stages report as
// wrong right now, which shows the list when clicked. Health is what's true now, so a run that has ended has none.
export function HealthBadge({health, onClick}: {health: HealthIssue[] | null; onClick?: () => void}) {
  if (!health) return null;

  if (health.length === 0) {
    return (
      <span className="badge health-badge quiet" title="No stage reports anything wrong">
        Healthy
      </span>
    );
  }

  return (
    <button
      className="badge health-badge warning"
      title={health.map(describe).join("\n")}
      onClick={onClick}
    >
      <span className="badge-dot" />
      {summary(health)}
    </button>
  );
}

// What the badge summarizes, one line an issue
export function HealthIssueList({health}: {health: HealthIssue[] | null}) {
  if (!health || health.length === 0) return null;
  return (
    <ul className="health-issues">
      {health.map((issue) => (
        <li key={`${issue.stage}/${issue.subject}/${issue.problem}`}>
          <span className="mono">{issue.subject}</span>
          <span className="text-secondary">
            {issue.problem}
            {sinceText(issue)}
          </span>
          <span className="text-muted mono">{issue.stage}</span>
        </li>
      ))}
    </ul>
  );
}

// A table row's version: just a dot, and only when there's something to see
export function HealthDot({health}: {health: HealthIssue[] | null}) {
  if (!health || health.length === 0) return null;
  return <span className="health-dot warning" title={health.map(describe).join("\n")} aria-label={summary(health)} />;
}
