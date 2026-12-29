"use client";

// Row and card presentation for the assay-inferred association tables.
// Split out of AssayInferredAssociationsTable so that component stays a
// container (fetch, paginate, publish tab count) and this file owns the
// six columns and their mobile equivalent.

import { MdArrowForward } from "react-icons/md";

import Link from "@/components/basic/Link";
import { DetailCountButton } from "@/components/entities/shared/AssayDetailModals";
import {
  assayItemCount,
  type AssayModalKind,
} from "@/components/entities/shared/AssayFilteredModal";
import type { AssayFilters } from "@/components/entities/shared/assayGroups";
import { CardRow } from "@/components/entities/shared/EvidenceTable";
import LiteratureBadge from "@/components/entities/shared/LiteratureBadge";
import SignalChips from "@/components/entities/shared/SignalChips";
import { encodeSpace } from "@/utils/utils";
import type { AssayInferredAssociation } from "@/types";

// Which side of the pair the *other* entity is on — determines which
// name/id to render and where its detail page lives.
export type PeerDirection = "disease" | "chemical";

export const peerId = (row: AssayInferredAssociation, peer: PeerDirection) =>
  peer === "disease" ? row.disease_foodatlas_id : row.chemical_foodatlas_id;

export const peerName = (row: AssayInferredAssociation, peer: PeerDirection) =>
  peer === "disease" ? row.disease_name : row.chemical_name;

const peerHref = (row: AssayInferredAssociation, peer: PeerDirection) =>
  `/${peer}/${encodeURIComponent(encodeSpace(peerName(row, peer)))}`;

// Pairs the assay-side direction with the literature verdict. The badge is
// null — and so renders nothing — for the ~97.5% of pairs the literature
// doesn't cover, which keeps the column from filling with "unknown".
// TEMPORARY: the literature agrees/differs badge is hidden while its
// wording is reconsidered. Flip to true to bring it back — the component,
// its verdict logic and its tests are untouched, so this is the only edit
// needed either way.
const SHOW_LITERATURE_BADGE = false;

const SignalCell = ({ row }: { row: AssayInferredAssociation }) => (
  <span className="inline-flex flex-wrap items-baseline gap-1">
    <SignalChips relationships={row.relationships} />
    {SHOW_LITERATURE_BADGE && (
      <LiteratureBadge
        relationships={row.relationships}
        literatureDirections={row.literature_directions}
      />
    )}
  </span>
);

type RowProps = {
  row: AssayInferredAssociation;
  peer: PeerDirection;
  // The page's Signal and Activity filters; the buttons count under them.
  filters: AssayFilters;
  reportProps: Record<string, unknown>;
  onOpenTargets: () => void;
  onOpenAssays: () => void;
  onOpenActivities: () => void;
};

export const PeerRow = ({
  row,
  peer,
  filters,
  reportProps,
  onOpenTargets,
  onOpenAssays,
  onOpenActivities,
}: RowProps) => {
  const n = (kind: AssayModalKind) => assayItemCount(kind, row, filters);
  return (
  <tr {...reportProps}>
    <td className="py-1.5 pr-4">
      <div className="flex min-h-9 items-center capitalize">
        <Link href={peerHref(row, peer)} isExternal={false}>
          {peerName(row, peer)}
        </Link>
      </div>
    </td>
    <td className="py-1.5 px-2 xl:px-4">
      <SignalCell row={row} />
    </td>
    <td className="py-1.5 px-2 xl:px-4">
      <DetailCountButton
        n={n("activities")}
        noun="activity"
        onOpen={onOpenActivities}
      />
    </td>
    <td className="py-1.5 px-2 xl:px-4">
      <DetailCountButton
        n={n("targets")}
        noun="target"
        onOpen={onOpenTargets}
      />
    </td>
    <td className="py-1.5 px-2 xl:px-4">
      <DetailCountButton n={n("assays")} noun="assay" onOpen={onOpenAssays} />
    </td>
  </tr>
  );
};

export const PeerCard = ({
  row,
  peer,
  filters,
  reportProps,
  onOpenTargets,
  onOpenAssays,
  onOpenActivities,
}: RowProps) => {
  const n = (kind: AssayModalKind) => assayItemCount(kind, row, filters);
  return (
  <div className="py-3 flex flex-col gap-2" {...reportProps}>
    <div className="flex items-baseline justify-between gap-2 capitalize">
      <Link href={peerHref(row, peer)} isExternal={false}>
        {peerName(row, peer)}
      </Link>
      <MdArrowForward className="w-3.5 h-3.5 text-light-500 shrink-0" />
    </div>
    <div>
      <SignalCell row={row} />
    </div>
    {n("activities") > 0 && (
      <CardRow label="Activities">
        <DetailCountButton
          n={n("activities")}
          noun="activity"
          onOpen={onOpenActivities}
        />
      </CardRow>
    )}
    {n("targets") > 0 && (
      <CardRow label="Target">
        <DetailCountButton
          n={n("targets")}
          noun="target"
          onOpen={onOpenTargets}
        />
      </CardRow>
    )}
    {n("assays") > 0 && (
      <CardRow label="Assays">
        <DetailCountButton
          n={n("assays")}
          noun="assay"
          onOpen={onOpenAssays}
        />
      </CardRow>
    )}
  </div>
  );
};
