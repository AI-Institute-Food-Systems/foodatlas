// Paging one entity's table must not page the next one's. The page state
// outlives the route, so a table id shared by every food opened page 7 of
// onion after paging tomato to 7 — and the search dropdown likewise showed
// page 3 of its suggestions after /results was left on page 3.

import { act, cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

beforeAll(() => {
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  } as unknown as typeof ResizeObserver;
});

vi.mock("@/utils/fetching", () => ({
  apiBase: () => "/_proxy-api",
  getChemicalCompositionEvidence: vi.fn(),
  getDiseaseData: vi.fn(),
  getFoodCompositionData: vi.fn(),
  getFoodCompositionCounts: vi.fn(),
}));
vi.mock("@/context/tabCountsContext", () => ({
  usePublishTabCount: () => undefined,
}));
const nav = vi.hoisted(() => ({
  push: vi.fn(),
  replace: vi.fn(),
  back: vi.fn(),
}));
vi.mock("next/navigation", () => ({
  useRouter: () => nav,
  usePathname: () => "/results",
  useSearchParams: () => new URLSearchParams(),
}));

import ResultsPage from "@/app/(everything-else)/results/page";
import CorrelationTable from "@/components/entities/CorrelationTable";
import ChemicalCompositionTable from "@/components/entities/chemical/ChemicalCompositionTable";
import FoodCompositionSection from "@/components/entities/food/FoodCompositionSection";
import SearchBar from "@/components/search/SearchBar";
import { AutocompleteProvider } from "@/context/autocompleteContext";
import { NavigationProvider } from "@/context/navigationContext";
import { PaginationsProvider } from "@/context/paginationsContext";
import { SearchProvider } from "@/context/searchContext";
import {
  getDiseaseData,
  getFoodCompositionCounts,
  getFoodCompositionData,
} from "@/utils/fetching";

const foods = Array.from({ length: 60 }, (_, i) => ({
  id: `f${i}`,
  name: `food ${i}`,
  median_concentration: { value: 100 - i, unit: "mg/100g" },
  evidence_count: 1,
  fdc_count: 1,
}));

const nextPage = () =>
  fireEvent.click(screen.getAllByRole("button", { name: /next page/i })[0]);

beforeEach(() => {
  vi.mocked(getFoodCompositionData).mockResolvedValue({
    data: [],
    metadata: { total_pages: 5, total_rows: 100 },
  } as never);
  vi.mocked(getFoodCompositionCounts).mockResolvedValue({
    source_counts: {},
    classification_counts: {},
  } as never);
  vi.mocked(getDiseaseData).mockResolvedValue({
    data: { associations: [] },
    metadata: { total_rows: 100, total_pages: 5 },
  } as never);
});
afterEach(() => {
  cleanup();
  vi.clearAllMocks();
  vi.unstubAllGlobals();
});

const tables = [
  ["food composition", (name: string) => (
    <FoodCompositionSection key={name} commonName={name} />
  )],
  ["chemical composition", (name: string) => (
    <ChemicalCompositionTable
      key={name}
      commonName={name}
      chemicalId="c1"
      withConcentrations={foods}
      withoutConcentrations={[]}
    />
  )],
  ["literature", (name: string) => (
    <CorrelationTable key={name} commonName={name} tableLocation="disease" />
  )],
] as const;

describe("table page numbers", () => {
  it.each(tables)("%s: the next entity opens on page 1", async (_l, table) => {
    const { rerender } = render(
      <PaginationsProvider>{table("tomato")}</PaginationsProvider>
    );
    await screen.findByText(/Page 1 of/);
    nextPage();
    await screen.findByText(/Page 2 of/);

    rerender(<PaginationsProvider>{table("onion")}</PaginationsProvider>);
    await screen.findByText(/Page 1 of/);

    // Going back to the first entity still finds it where it was left.
    rerender(<PaginationsProvider>{table("tomato")}</PaginationsProvider>);
    await screen.findByText(/Page 2 of/);
  });
});

describe("search page numbers", () => {
  it("neither the dropdown nor a new term inherits the results page", async () => {
    const fetchMock = vi.fn(async (url: string) => ({
      json: async () => ({
        data: [
          {
            foodatlas_id: "e1",
            common_name: "garlic bulb",
            entity_type: "food",
            synonyms: [],
            associations: 3,
          },
        ],
        metadata: {
          total_rows: 100,
          total_pages: 5,
          current_page: Number(new URL(url, "http://x").searchParams.get("page")),
        },
      }),
    }));
    vi.stubGlobal("fetch", fetchMock);
    window.matchMedia = vi.fn().mockReturnValue({
      matches: true,
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
    }) as never;
    const app = (term: string) => (
      <NavigationProvider>
        <PaginationsProvider>
          <SearchProvider>
            <AutocompleteProvider>
              <ResultsPage searchParams={{ term }} />
              <SearchBar />
            </AutocompleteProvider>
          </SearchProvider>
        </PaginationsProvider>
      </NavigationProvider>
    );
    const { rerender } = render(app("garlic"));
    await screen.findAllByText(/Page 1 of 5/);
    nextPage();
    await screen.findAllByText(/Page 2 of 5/);

    fetchMock.mockClear();
    act(() => screen.getByRole("textbox").focus());
    await waitFor(() => expect(fetchMock).toHaveBeenCalled());
    expect(String(fetchMock.mock.calls[0][0])).toMatch(/term=garlic&page=1&/);

    rerender(app("onion"));
    await screen.findAllByText(/Page 1 of 5/);
  });
});
