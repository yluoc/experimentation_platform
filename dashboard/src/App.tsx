import { useEffect, useState } from "react";
import { Admin } from "./pages/Admin";
import { ExperimentDetail, type Tab } from "./pages/ExperimentDetail";
import { ExperimentList } from "./pages/ExperimentList";

export type Route = { page: "list" } | { page: "detail"; id: number; tab: Tab } | { page: "admin" };

/** Hash routes: #/ , #/experiments/:id[/scorecard|timeseries|health|live] , #/admin */
export function parseRoute(hash: string): Route {
  const parts = hash.replace(/^#\/?/, "").split("/").filter(Boolean);
  if (parts[0] === "admin") return { page: "admin" };
  if (parts[0] === "experiments" && /^\d+$/.test(parts[1] ?? "")) {
    const tab = (["scorecard", "timeseries", "health", "live"] as const).find((t) => t === parts[2]) ?? "scorecard";
    return { page: "detail", id: Number(parts[1]), tab };
  }
  return { page: "list" };
}

export function App() {
  const [route, setRoute] = useState(() => parseRoute(window.location.hash));
  useEffect(() => {
    const on = () => setRoute(parseRoute(window.location.hash));
    window.addEventListener("hashchange", on);
    return () => window.removeEventListener("hashchange", on);
  }, []);
  return (
    <>
      <header>
        <a href="#/" className="brand">
          abplatform
        </a>
        <nav>
          <a href="#/" className={route.page !== "admin" ? "active" : undefined}>
            Experiments
          </a>
          <a href="#/admin" className={route.page === "admin" ? "active" : undefined}>
            Admin
          </a>
        </nav>
      </header>
      <main>
        {route.page === "list" && <ExperimentList />}
        {route.page === "detail" && <ExperimentDetail key={route.id} id={route.id} tab={route.tab} />}
        {route.page === "admin" && <Admin />}
      </main>
    </>
  );
}
