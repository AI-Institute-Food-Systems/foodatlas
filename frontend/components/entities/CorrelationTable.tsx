"use client";

// CTD literature correlations between a chemical and a disease, read
// from either end (`tableLocation`).
//
// One table carries BOTH directions, with r4/r3 rendered as an Improves/
// Worsens column and filtered from the sidebar. It used to be two tables
// stacked under two headings, which was tolerable when this owned a whole
// tab — but the merged Diseases/Chemicals tab also stacks the
// assay-inferred table underneath, and three tables on one tab read as a
// list of lists.
//
// Row rendering lives in shared/CorrelationRow.tsx; this file owns
// fetching, paging and the source-chemical decision.

import { useEffect, useMemo, useRef, useState } from "react";

import {
  TableSkeletonCards,
  TableSkeletonRows,
} from "@/components/basic/TableSkeleton";
import {
  API_ROWS_PER_PAGE,
  type SkeletonColumn,
} from "@/components/basic/skeletonTokens";
import Pagination from "@/components/basic/Pagination";
import CorrelationEvidenceModal from "@/components/entities/CorrelationEvidenceModal";
import {
  CorrelationCard,
  CorrelationDesktopRow,
  hasDistinctSource,
  rowEvidences,
  type CorrelationDirection,
} from "@/components/entities/shared/CorrelationRow";
import {
  MobileSort,
  nextSort,
  Th,
  type SortableColumn,
  type SortDir,
} from "@/components/entities/shared/EvidenceTable";
import { useReportRows } from "@/context/reportModeContext";
import { usePaginations } from "@/context/paginationsContext";
import { CORRELATION_DEFAULT_SORT } from "@/components/entities/shared/correlationSort";
import { getDiseaseData } from "@/utils/fetching";
import { ChemicalCorrelation } from "@/types";
import TableEmptyState from "@/components/entities/shared/TableEmptyState";

// What the server can sort this table by — see backend _correlation.SORT_KEYS.
// Direction is a filter, not a sort: it is the sidebar's job.
export type CorrelationSortKey = "name" | "evidence_count";

export type CorrelationPayload = {
  data: { associations?: ChemicalCorrelation[] };
  metadata: { total_pages: number; total_rows: number };
};

interface CorrelationTableProps {
  commonName: string;
  tableLocation: string;
  // Direction filter. "all" is the merged tab's default.
  direction?: CorrelationDirection;
  // Server-side search over the peer entity's name.
  search?: string;
  // Fires whenever totalRows changes so the merged tab can sum this
  // table with the assay-inferred one for a single badge.
  onTotalRowsChange?: (total: number) => void;
  // Page 1 at the default sort, direction and search, fetched by the page on
  // the server. Rendering it puts the rows and their entity links in the
  // server HTML; the browser fetch goes through /_proxy-api, which
  // robots.txt disallows, so crawlers otherwise saw an empty table.
  initialData?: CorrelationPayload | null;
}

const CorrelationTable = ({
  commonName,
  tableLocation,
  direction = "all",
  search = "",
  onTotalRowsChange,
  initialData = null,
}: CorrelationTableProps) => {
  // Keyed per entity, so a page number never carries over to the next one.
  const tableId = `${tableLocation}-correlation-${commonName}`;
  const peer = tableLocation === "chemical" ? "disease" : "chemical";

  const { getTablePaginations, setTablePaginations } = usePaginations();
  const { currentPage } = getTablePaginations(tableId);
  const reporter = useReportRows();

  // The seed describes page 1 only; a table restored to a later page
  // fetches as before.
  const seed = currentPage === 1 ? initialData : null;
  const skipSeededFetch = useRef(seed !== null);
  const [data, setData] = useState<ChemicalCorrelation[]>(
    seed?.data.associations ?? []
  );
  const [isLoading, setIsLoading] = useState(seed === null);
  const [isError, setIsError] = useState(false);
  const [numberOfPages, setNumberOfPages] = useState(
    seed?.metadata.total_pages ?? 1
  );
  const [totalRows, setTotalRows] = useState<number | null>(
    seed ? Number(seed.metadata.total_rows ?? 0) : null
  );
  const [selectedRowIdx, setSelectedRowIdx] = useState(-1);

  // Server-side sort. Most evidence first by default — the order the
  // table always had — and a header click changes it for every page.
  const [sort, setSort] = useState<{ by: CorrelationSortKey; dir: SortDir }>(
    CORRELATION_DEFAULT_SORT
  );
  const changeSort = (next: { by: CorrelationSortKey; dir: SortDir }) => {
    setSort(next);
    // Back to page 1: page 3 of the old order is nowhere in the new one.
    setTablePaginations(tableId, 1);
  };
  const sortBy = (key: CorrelationSortKey) =>
    changeSort(nextSort(sort, key, key === "name" ? "asc" : "desc"));

  // The direction and search filters live in the parent tab, but they
  // invalidate the page index exactly like a sort change does: page 3
  // of the unfiltered list is nowhere in the filtered one, and asking
  // the server for it returned "No evidence found" with the matches
  // sitting on page 1 and no pager to get there. Reset here, next to
  // the fetch that depends on it, rather than in each parent handler.
  const filterKey = `${direction}\u0000${search}`;
  const lastFilterKey = useRef(filterKey);
  useEffect(() => {
    if (lastFilterKey.current === filterKey) return;
    lastFilterKey.current = filterKey;
    setTablePaginations(tableId, 1);
  }, [filterKey, setTablePaginations, tableId]);

  useEffect(() => {
    if (onTotalRowsChange && totalRows !== null) onTotalRowsChange(totalRows);
  }, [onTotalRowsChange, totalRows]);

  useEffect(() => {
    // The seed already is this response; every later change fetches.
    if (skipSeededFetch.current) {
      skipSeededFetch.current = false;
      return;
    }
    let cancelled = false;
    setIsLoading(true);
    (async () => {
      const payload = await getDiseaseData(
        commonName,
        currentPage,
        tableLocation,
        direction,
        search,
        sort
      );
      if (cancelled) return;
      if (!payload) {
        setIsError(true);
        setIsLoading(false);
        return;
      }
      setIsError(false);
      setData(payload.data.associations ?? []);
      setNumberOfPages(payload.metadata.total_pages);
      setTotalRows(Number(payload.metadata.total_rows ?? 0));
      setIsLoading(false);
    })();
    return () => {
      cancelled = true;
    };
  }, [tableLocation, direction, search, currentPage, commonName, sort]);

  // Show the source-chemical column when ANY row on this page attributes
  // its evidence to a different chemical — true on ChEBI class pages,
  // false on the ~80% of pages that are leaves. Decided per page rather
  // than per row because a column cannot be conditional per row; rows
  // that do match then simply name the page's own chemical.
  const showSource = useMemo(
    () =>
      tableLocation === "chemical" &&
      data.some((row) => hasDistinctSource(row, commonName)),
    [data, tableLocation, commonName]
  );

  const peerLabel = peer === "disease" ? "Disease" : "Chemical";
  // Widths are literal class strings: Tailwind only emits what it can
  // see. Direction is one badge and one short word, Publications one
  // chip; the names are the longest content, so they take what is left.
  // With the attribution column the two names share it.
  const headers = useMemo<
    { label: string; sortKey?: CorrelationSortKey; width: string }[]
  >(
    () =>
      showSource
        ? [
            { label: "Direction", width: "w-[13%]" },
            // Peer first, attribution second: the row is about the
            // disease, and the descendant chemical the evidence came
            // through qualifies it.
            { label: peerLabel, sortKey: "name", width: "w-[34%]" },
            { label: "Via Chemical", width: "w-[31%]" },
            { label: "Publications", sortKey: "evidence_count", width: "w-[22%]" },
          ]
        : [
            { label: "Direction", width: "w-[15%]" },
            { label: peerLabel, sortKey: "name", width: "w-[61%]" },
            { label: "Publications", sortKey: "evidence_count", width: "w-[24%]" },
          ],
    [showSource, peerLabel]
  );
  const sortableColumns: SortableColumn<CorrelationSortKey>[] = [
    {
      key: "evidence_count",
      labels: { desc: "Most publications", asc: "Fewest publications" },
    },
    { key: "name", labels: { asc: `${peerLabel} A–Z`, desc: `${peerLabel} Z–A` } },
  ];

  // Skeleton grid derived from the same headers the <th>s render, so the
  // placeholder cells line up. Last column right-aligned, rest left.
  const skeletonColumns: SkeletonColumn[] = headers.map((h, i) => ({
    key: h.label,
    width: h.width,
    align: i === headers.length - 1 ? "right" : "left",
  }));

  const rowPropsFor = (row: ChemicalCorrelation) =>
    reporter.getRowProps({
      kind: "correlation-row",
      entityType: tableLocation as "chemical" | "disease",
      entitySlug: commonName,
      counterpartName: row.name,
      pmidCount: rowEvidences(row).length,
    });

  const emptyState = <TableEmptyState>No evidence found</TableEmptyState>;
  const errorState = (
    <TableEmptyState error>
      An error occurred fetching data, please refresh the page
    </TableEmptyState>
  );

  const selected = selectedRowIdx < 0 ? undefined : data[selectedRowIdx];

  return (
    <>
      <div>
        {!isLoading && data.length > 0 && (
          <MobileSort
            sort={sort}
            columns={sortableColumns}
            onChange={changeSort}
            ariaLabel={`Sort ${peerLabel.toLowerCase()}s`}
          />
        )}
        {/* table — desktop */}
        <div className="hidden md:block overflow-x-auto">
          <table className="w-full table-fixed">
            {/* `table-fixed` without a colgroup sizes from the header cells,
             * which made Direction (one short word) and Publications (one
             * chip) squeeze the name columns. Equal thirds were the first
             * fix, and gave a one-word column a third of the table. */}
            <colgroup>
              {headers.map((header) => (
                <col key={header.label} className={header.width} />
              ))}
            </colgroup>
            <thead className="text-light-400 text-left">
              <tr>
                {headers.map(({ label, sortKey }, index) => (
                  <Th
                    key={label}
                    align={index === headers.length - 1 ? "right" : undefined}
                    className={
                      index === 0
                        ? "pr-4 pl-0"
                        : index === headers.length - 1
                        ? "pl-4 pr-0"
                        : "px-4"
                    }
                    sort={
                      sortKey && {
                        active: sort.by === sortKey,
                        dir: sort.dir,
                        onClick: () => sortBy(sortKey),
                      }
                    }
                  >
                    {label}
                  </Th>
                ))}
              </tr>
            </thead>
            <tbody className="text-sm font-light">
              {isLoading ? (
                <TableSkeletonRows
                  columns={skeletonColumns}
                  rows={API_ROWS_PER_PAGE}
                />
              ) : isError || data.length === 0 ? (
                <tr>
                  <td colSpan={headers.length}>
                    {isError ? errorState : emptyState}
                  </td>
                </tr>
              ) : (
                data.map((row, rowIdx) => (
                  <CorrelationDesktopRow
                    key={`${row.id}-${rowIdx}`}
                    row={row}
                    peer={peer}
                    showSource={showSource}
                    commonName={commonName}
                    rowProps={rowPropsFor(row)}
                    direction={direction}
                    onShowMore={() => setSelectedRowIdx(rowIdx)}
                  />
                ))
              )}
            </tbody>
          </table>
        </div>

        {/* card list — mobile */}
        {isLoading ? (
          <TableSkeletonCards columns={skeletonColumns} />
        ) : (
          <div className="md:hidden w-full flex flex-col divide-y divide-light-800">
            {isError || data.length === 0 ? (
              isError ? errorState : emptyState
            ) : (
              data.map((row, rowIdx) => (
                <CorrelationCard
                  key={`${row.id}-${rowIdx}`}
                  row={row}
                  peer={peer}
                  showSource={showSource}
                  commonName={commonName}
                  rowProps={rowPropsFor(row)}
                  direction={direction}
                  onShowMore={() => setSelectedRowIdx(rowIdx)}
                />
              ))
            )}
          </div>
        )}

        {/* pagination */}
        {(numberOfPages > 1 || isLoading) && (
          <div className="mt-8 max-w-xl w-full mx-auto">
            <Pagination
              tableId={tableId}
              numberOfPages={numberOfPages}
              isLoading={isLoading}
            />
          </div>
        )}
      </div>

      <CorrelationEvidenceModal
        entityType={tableLocation as "chemical" | "disease"}
        chemicalName={
          tableLocation === "chemical"
            ? (selected?.source_chemical_name ?? commonName)
            : (selected?.name ?? "")
        }
        diseaseName={
          tableLocation === "chemical" ? (selected?.name ?? "") : commonName
        }
        improvesEvidences={selected?.improves_evidences}
        worsensEvidences={selected?.worsens_evidences}
        initialDirection={direction}
        isOpen={selectedRowIdx >= 0}
        onClose={() => setSelectedRowIdx(-1)}
      />
    </>
  );
};

CorrelationTable.displayName = "CorrelationTable";

export default CorrelationTable;
