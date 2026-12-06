import { expect, test } from "@playwright/test";

// Smoke test on the `make demo` database: load the list, open the Hillstrom
// experiment (imported real dataset), see the scorecard.
test("list -> experiment -> scorecard", async ({ page }) => {
  await page.goto("/");
  const list = page.getByTestId("experiment-list");
  await expect(list).toBeVisible();
  await expect(list.getByRole("link", { name: "hillstrom" })).toBeVisible();
  await list.getByRole("link", { name: "hillstrom" }).click();
  await expect(page.getByRole("heading", { name: /hillstrom/ })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Primary metric" })).toBeVisible();
  const row = page.getByTestId("row-spend-mens_email");
  await expect(row).toBeVisible();
  await expect(row.getByTestId("ci")).toContainText("%");
  await expect(page.getByRole("alert")).toHaveCount(0); // trusted: no banner
});
