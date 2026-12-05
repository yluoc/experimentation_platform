import { expect, test } from "@playwright/test";

// Smoke test: load the list, open an experiment, see the scorecard.
test("list -> experiment -> scorecard", async ({ page }) => {
  await page.goto("/");
  const list = page.getByTestId("experiment-list");
  await expect(list).toBeVisible();
  await expect(list.getByRole("link", { name: "home_feed" })).toBeVisible();
  await list.getByRole("link", { name: "home_feed" }).click();
  await expect(page.getByRole("heading", { name: /home_feed/ })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Primary metric" })).toBeVisible();
  const row = page.getByTestId("row-sessions-large");
  await expect(row).toBeVisible();
  await expect(row.getByTestId("ci")).toContainText("%");
  await expect(page.getByRole("alert")).toHaveCount(0); // trusted: no banner
});
