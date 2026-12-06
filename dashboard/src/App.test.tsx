import { parseRoute } from "./App";

describe("parseRoute", () => {
  it.each([
    ["", { page: "list" }],
    ["#/", { page: "list" }],
    ["#/admin", { page: "admin" }],
    ["#/experiments/102", { page: "detail", id: 102, tab: "scorecard" }],
    ["#/experiments/102/health", { page: "detail", id: 102, tab: "health" }],
    ["#/experiments/102/live", { page: "detail", id: 102, tab: "live" }],
    ["#/experiments/102/bogus", { page: "detail", id: 102, tab: "scorecard" }],
    ["#/experiments/abc", { page: "list" }],
  ])("%s", (hash, want) => expect(parseRoute(hash)).toEqual(want));
});
