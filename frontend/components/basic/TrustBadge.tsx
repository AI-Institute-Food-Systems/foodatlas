"use client";

import { MdWarningAmber } from "react-icons/md";
import { twMerge } from "tailwind-merge";

import Chip from "@/components/basic/Chip";
import Tooltip from "@/components/basic/Tooltip";
import type { FoodEvidenceExtraction } from "@/types/Evidence";

// Pill that surfaces low LLM-plausibility data points on a row in the
// composition table. Mirrors AmbiguityBadge: hidden when the count is zero,
// click-through opens the evidence modal pre-filtered to low-trust items.
interface TrustBadgeProps {
  lowTrustCount: number;
  totalCount: number;
  onClick?: (e: React.MouseEvent<HTMLButtonElement>) => void;
  className?: string;
}

export const TrustBadge = ({
  lowTrustCount,
  totalCount,
  onClick,
  className,
}: TrustBadgeProps) => {
  if (lowTrustCount <= 0) return null;
  const allLow = lowTrustCount === totalCount;
  return (
    <Tooltip
      content={
        <span className="whitespace-normal">
          {allLow
            ? `All ${totalCount} data point${
                totalCount === 1 ? " has" : "s have"
              } low LLM-plausibility.`
            : `${lowTrustCount} of ${totalCount} data points ${
                lowTrustCount === 1 ? "has" : "have"
              } low LLM-plausibility.`}{" "}
          Click to review.
        </span>
      }
    >
      <Chip
        tone="rose"
        size="xs"
        icon={<MdWarningAmber className="size-2.5" />}
        label={lowTrustCount}
        onClick={onClick}
        className={twMerge(allLow && "bg-rose-500/20", className)}
        aria-label={`${lowTrustCount} low-trust data points`}
      />
    </Tooltip>
  );
};

TrustBadge.displayName = "TrustBadge";

// Marks the one data point that is low-trust, with its score and the
// judge's reason on hover. Renders nothing for a data point that isn't.
export const TrustIcon = ({
  extraction,
}: {
  extraction: FoodEvidenceExtraction;
}) => {
  if (!extraction.trust_low) return null;
  const { trust_score: score, trust_reason: reason } = extraction;
  return (
    <Tooltip
      content={
        <span className="block whitespace-normal normal-case">
          Low LLM-plausibility
          {typeof score === "number" && `: ${score.toFixed(2)} out of 1`}
          {reason && <span className="block mt-1">{reason}</span>}
        </span>
      }
    >
      <MdWarningAmber
        className="size-3.5 text-rose-400 shrink-0"
        role="img"
        aria-label="Low-trust extraction"
      />
    </Tooltip>
  );
};

TrustIcon.displayName = "TrustIcon";
