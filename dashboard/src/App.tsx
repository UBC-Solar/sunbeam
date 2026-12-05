import {useEffect, useMemo, useState} from "react";
import {
  Connection,
  Event,
  LaunchOptions,
  Vehicle,
  WorkerRun,
  getConnections,
  getEvents,
  getVehicles,
  getWorkers,
  launchWorker,
  stopWorker,
} from "./api";
import {ConnectionsPanel} from "./components/ConnectionsPanel";
import {EventsPanel} from "./components/EventsPanel";
import {LaunchDialog} from "./components/LaunchDialog";
import {WorkerDetail} from "./components/WorkerDetail";
import {WorkersTable} from "./components/WorkersTable";

function App() {
  const [events, setEvents] = useState<Event[]>([]);
  const [workers, setWorkers] = useState<WorkerRun[]>([]);
  const [connections, setConnections] = useState<Connection[]>([]);
  const [vehicles, setVehicles] = useState<Vehicle[]>([]);
  const [launchingEvent, setLaunchingEvent] = useState<Event | null>(null);
  const [selectedWorkerId, setSelectedWorkerId] = useState<string | null>(null);

  const [loaded, setLoaded] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function refresh() {
    try {
      const [eventsData, workersData, connectionsData, vehiclesData] = await Promise.all([
        getEvents(),
        getWorkers(),
        getConnections(),
        getVehicles(),
      ]);

      setEvents(eventsData);
      setWorkers(workersData);
      setConnections(connectionsData);
      setVehicles(vehiclesData);
      setError(null);
      setLoaded(true);
    } catch (err) {
      setError((err as Error).message);
    }
  }

  useEffect(() => {
    refresh();
    const interval = setInterval(refresh, 3000);
    // A background tab's timers are slowed right down, so refresh as soon as it's looked at again
    const onVisible = () => document.visibilityState === "visible" && refresh();
    document.addEventListener("visibilitychange", onVisible);
    return () => {
      clearInterval(interval);
      document.removeEventListener("visibilitychange", onVisible);
    };
  }, []);

  const selectedWorker = useMemo(
    () => workers.find((w) => w.id === selectedWorkerId) ?? null,
    [workers, selectedWorkerId],
  );

  async function onLaunch(event: Event, options: LaunchOptions) {
    await launchWorker(event.id, options);
    setLaunchingEvent(null);
    await refresh();
  }

  async function onStop(workerId: string) {
    await stopWorker(workerId);
    await refresh();
  }

  return (
    <main>
      <h1>Sunbeam Orchestrator</h1>
      <p className="subtitle">Launch and monitor pipeline workers.</p>

      {error && <div className="error-banner">Couldn't reach the server: {error}</div>}
      {!loaded && !error && <p className="text-muted">Loading…</p>}

      {loaded && (
        <>
          <EventsPanel
            events={events}
            vehicles={vehicles}
            canLaunch={connections.length > 0}
            onLaunch={setLaunchingEvent}
            onChanged={refresh}
          />

          <WorkersTable
            workers={workers}
            events={events}
            onSelect={(worker) => setSelectedWorkerId(worker.id)}
            onStop={onStop}
          />

          <ConnectionsPanel connections={connections} events={events} onChanged={refresh} />
        </>
      )}

      {launchingEvent && (
        <LaunchDialog
          event={launchingEvent}
          connections={connections}
          onCancel={() => setLaunchingEvent(null)}
          onLaunch={(options) => onLaunch(launchingEvent, options)}
        />
      )}

      {selectedWorker && (
        <WorkerDetail
          worker={selectedWorker}
          events={events}
          onClose={() => setSelectedWorkerId(null)}
          onStop={onStop}
        />
      )}
    </main>
  );
}

export default App;