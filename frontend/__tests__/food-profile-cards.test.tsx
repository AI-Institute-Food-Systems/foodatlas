import { cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";

import FoodProfileCards from "@/components/entities/food/FoodProfileCards";
import type { FoodProfile, FoodProfileNutrient } from "@/types/FoodProfile";
import { getFoodProfile } from "@/utils/fetching";
import { formatAmountPer100g } from "@/utils/utils";

const nutrient = (label: string, mg: number | null): FoodProfileNutrient => ({
  label,
  id: mg === null ? null : label,
  name: mg === null ? null : `${label} name`,
  median_concentration: mg === null ? null : { value: mg, unit: "mg/100g" },
});

const PROFILE: FoodProfile = {
  macronutrients: [nutrient("Protein", 1100), nutrient("Lipids", null)],
  minerals: ["K", "P", "Ca", "Mg", "Na", "Fe", "Zn"].map((n, i) =>
    nutrient(n, 100 - i)
  ),
  vitamins: [],
  metabolites: [
    { classification: "flavonoid", count: 12 },
    { classification: "terpenoid", count: 3 },
  ],
};

const setup = (profile = PROFILE, selected: string[] = []) => {
  const onToggle = vi.fn();
  const { container } = render(
    <FoodProfileCards
      profile={profile}
      selectedClasses={selected}
      onToggleClass={onToggle}
    />
  );
  const card = (name: string) => within(screen.getByRole("region", { name }));
  return { container, card, onToggle };
};

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("FoodProfileCards", () => {
  it("links a nutrient to its chemical and dashes one without data", () => {
    const { card } = setup();
    const macros = card("Macronutrients");
    expect(macros.getByRole("link", { name: "Protein" })).toHaveAttribute(
      "href",
      "/chemical/Protein--name"
    );
    expect(macros.getByText("1.1 g")).toBeInTheDocument();
    expect(macros.queryByRole("link", { name: "Lipids" })).toBeNull();
    expect(macros.getByText("—")).toBeInTheDocument();
    expect(card("Vitamins").getByText("No data")).toBeInTheDocument();
  });

  it("collapses a long list until asked", () => {
    const { card } = setup();
    const minerals = card("Minerals");
    expect(minerals.queryByText("Zn")).toBeNull();
    fireEvent.click(minerals.getByRole("button", { name: "Show all 7" }));
    expect(minerals.getByText("Zn")).toBeInTheDocument();
  });

  it("toggles the table's class filter and shows which is on", () => {
    const { card, onToggle } = setup(PROFILE, ["terpenoid"]);
    const button = (name: RegExp) =>
      card("Metabolites").getByRole("button", { name });
    expect(button(/terpenoid/)).toHaveAttribute("aria-pressed", "true");
    expect(button(/flavonoid/)).toHaveAttribute("aria-pressed", "false");
    fireEvent.click(button(/flavonoid/));
    expect(onToggle).toHaveBeenCalledExactlyOnceWith("flavonoid");
  });

  it("renders nothing for a food with no profile data", () => {
    const { container } = setup({
      macronutrients: [nutrient("Protein", null)],
      minerals: [],
      vitamins: [],
      metabolites: [],
    });
    expect(container).toBeEmptyDOMElement();
  });
});

describe("formatAmountPer100g", () => {
  it.each([
    [89000, "89 g"],
    [1000, "1 g"],
    [12.345, "12.35 mg"],
    [0.1, "0.1 mg"],
    [0.0004, "0.4 µg"],
  ])("%s mg reads as %s", (value, expected) => {
    expect(formatAmountPer100g({ value, unit: "mg/100g" })).toBe(expected);
  });
});

describe("getFoodProfile", () => {
  it("is null when the API still answers in the previous shape", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn(async () => new Response(JSON.stringify({ data: { lipids: [] } })))
    );
    expect(await getFoodProfile("onion")).toBeNull();
  });
});
