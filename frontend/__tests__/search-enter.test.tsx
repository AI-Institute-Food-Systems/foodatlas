// Enter goes to the results page unless the user arrowed to a suggestion.
// Hovering used to select too, so a mouse resting where the dropdown opens
// sent Enter to whichever entity happened to be under it.

import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

const nav = vi.hoisted(() => ({ push: vi.fn(), replace: vi.fn(), back: vi.fn() }));
vi.mock("next/navigation", () => ({
  useRouter: () => nav,
  usePathname: () => "/",
  useSearchParams: () => new URLSearchParams(),
}));
vi.mock("@/components/search/TryChips", () => ({ default: () => null }));

import SearchBar from "@/components/search/SearchBar";
import { AutocompleteProvider } from "@/context/autocompleteContext";
import { NavigationProvider } from "@/context/navigationContext";
import { PaginationsProvider } from "@/context/paginationsContext";
import { SearchProvider } from "@/context/searchContext";

const suggestion = (id: string, name: string) => ({
  foodatlas_id: id,
  common_name: name,
  entity_type: "food",
  synonyms: [],
  associations: 1,
});

const openDropdown = async () => {
  render(
    <NavigationProvider>
      <PaginationsProvider>
        <SearchProvider>
          <AutocompleteProvider>
            <SearchBar />
          </AutocompleteProvider>
        </SearchProvider>
      </PaginationsProvider>
    </NavigationProvider>
  );
  const input = screen.getByRole("textbox", { hidden: true });
  act(() => input.focus());
  fireEvent.change(input, { target: { value: "tomato" } });
  const first = await screen.findByLabelText("Open food tomato");
  return { input, first };
};

beforeEach(() => {
  nav.push.mockClear();
  vi.stubGlobal(
    "fetch",
    vi.fn(async () => ({
      json: async () => ({
        data: [suggestion("e1", "tomato"), suggestion("e2", "tomato paste")],
        metadata: { total_rows: 2, total_pages: 1, current_page: 1 },
      }),
    }))
  );
  window.matchMedia = vi.fn().mockReturnValue({
    matches: true,
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
  }) as never;
});
afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
});

describe("Enter in the search bar", () => {
  it("opens the results page while the mouse is over a suggestion", async () => {
    const { input, first } = await openDropdown();
    fireEvent.mouseMove(first);
    fireEvent.keyDown(input, { key: "Enter" });
    expect(nav.push).toHaveBeenCalledExactlyOnceWith("/results?term=tomato");
  });

  it("opens the suggestion the arrow keys selected", async () => {
    const { input, first } = await openDropdown();
    fireEvent.keyDown(input, { key: "ArrowDown" });
    fireEvent.keyDown(input, { key: "ArrowDown" });
    fireEvent.mouseMove(first);
    fireEvent.keyDown(input, { key: "Enter" });
    expect(nav.push).toHaveBeenCalledExactlyOnceWith("/food/tomato--paste");
  });

  it("forgets the selection when the user types on", async () => {
    const { input } = await openDropdown();
    fireEvent.keyDown(input, { key: "ArrowDown" });
    fireEvent.change(input, { target: { value: "tomato s" } });
    fireEvent.keyDown(input, { key: "Enter" });
    expect(nav.push).toHaveBeenCalledExactlyOnceWith("/results?term=tomato%20s");
  });
});
