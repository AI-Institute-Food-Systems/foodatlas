import { useContext } from "react";
import useSWR from "swr";

import { AutocompleteContext } from "@/context/autocompleteContext";
import { usePaginations } from "@/context/paginationsContext";
import { apiBase } from "@/utils/fetching";

// No Authorization header: this runs in the browser and apiBase() points at
// /_proxy-api, whose route handler attaches the key server-side.
const fetcher = async (url: string) => {
  const response = await fetch(url);
  const json = await response.json();
  return json;
};

// Page state for /results, kept per term: a new search starts on page 1
// instead of inheriting the page the last one was left on.
export const resultsTableId = (term: string) => `results-page-${term}`;

// Default 20 keeps the results page's UX unchanged; callers that need
// a bigger batch (e.g. the dropdown, which is scrollable and gets a
// single fetch — no pagination) pass a larger value up to 100, and
// page 1 so the /results pager never decides what they show.
const useSearchAutocompleteOptions = (
  rowsPerPage: number = 20,
  page?: number
) => {
  const { autocompleteTerm } = useContext(AutocompleteContext);
  const { getTablePaginations } = usePaginations();
  const tableId = resultsTableId(autocompleteTerm);
  const currentPage = page ?? getTablePaginations(tableId).currentPage;

  // base url
  const baseUrl = `${apiBase()}/metadata/search?`;

  // full url
  const url =
    baseUrl +
    "term=" +
    encodeURIComponent(autocompleteTerm) +
    "&page=" +
    currentPage +
    "&rows_per_page=" +
    rowsPerPage;

  const { data, error, isLoading } = useSWR(
    autocompleteTerm.length > 0 ? url : null,
    fetcher,
    {
      revalidateOnFocus: false,
      dedupingInterval: 2147483647, // set to max value (~24d) so we don't refetch ever unless site is reloaded
    }
  );

  return {
    tableId,
    suggestions: data && data.data,
    totalRows: data && data?.metadata?.total_rows,
    currentPage: data && data.metadata.current_page,
    totalPages: data && data.metadata.total_pages,
    isLoading: isLoading,
    isError: error || data?.message === "Service Unavailable",
    errorMessage: data?.message === "Service Unavailable" ? data?.message : "",
  };
};

export default useSearchAutocompleteOptions;
