"use client";

// The four cards above the composition table: macronutrients, minerals,
// vitamins, and how many metabolites of each class the food has. The
// macronutrients appear only here; the API leaves them out of the table,
// where their gram-scale amounts headed every food. A metabolite class is
// a shortcut for the table's Class filter, so it shares that state.

import { useState, type ReactNode } from "react";

import Chip from "@/components/basic/Chip";
import Heading from "@/components/basic/Heading";
import Link from "@/components/basic/Link";
import type { FoodProfile, FoodProfileNutrient } from "@/types/FoodProfile";
import { encodeSpace, formatAmountPer100g } from "@/utils/utils";

// Rows shown before "Show all", so a well-measured food does not push the
// table off the screen.
const COLLAPSED_ROWS = 5;

const ProfileCard = ({
  heading,
  note,
  children,
}: {
  heading: string;
  note: string;
  children: ReactNode;
}) => (
  <section
    aria-label={heading}
    className="flex flex-col gap-3 rounded-lg border border-light-50/[0.08] px-3 py-3"
  >
    <div className="flex items-baseline justify-between gap-2">
      <Heading type="h3" variant="chip">
        {heading}
      </Heading>
      <span className="font-mono italic text-[10px] text-light-500 whitespace-nowrap">
        {note}
      </span>
    </div>
    {children}
  </section>
);

const NoData = () => <p className="text-sm text-light-500">No data</p>;

const NutrientCard = ({
  heading,
  nutrients,
}: {
  heading: string;
  nutrients: FoodProfileNutrient[];
}) => {
  const [expanded, setExpanded] = useState(false);
  const shown = expanded ? nutrients : nutrients.slice(0, COLLAPSED_ROWS);
  return (
    <ProfileCard heading={heading} note="per 100 g">
      {nutrients.length === 0 ? (
        <NoData />
      ) : (
        <dl className="flex flex-col gap-1.5 text-sm">
          {shown.map(({ label, name, median_concentration }) => (
            <div key={label} className="flex items-baseline justify-between gap-3">
              <dt className="text-light-200">
                {name ? (
                  <Link
                    href={`/chemical/${encodeURIComponent(encodeSpace(name))}`}
                    isExternal={false}
                  >
                    {label}
                  </Link>
                ) : (
                  label
                )}
              </dt>
              <dd className="font-mono text-xs text-light-100 tabular-nums whitespace-nowrap">
                {formatAmountPer100g(median_concentration)}
              </dd>
            </div>
          ))}
        </dl>
      )}
      {nutrients.length > COLLAPSED_ROWS && (
        <button
          type="button"
          aria-expanded={expanded}
          onClick={() => setExpanded((prev) => !prev)}
          className="self-start font-mono italic text-xs text-light-400 hover:text-light-100 transition-colors"
        >
          {expanded ? "Show fewer" : `Show all ${nutrients.length}`}
        </button>
      )}
    </ProfileCard>
  );
};

interface FoodProfileCardsProps {
  profile: FoodProfile;
  selectedClasses: string[];
  onToggleClass: (classification: string) => void;
}

const FoodProfileCards = ({
  profile,
  selectedClasses,
  onToggleClass,
}: FoodProfileCardsProps) => {
  const { macronutrients, minerals, vitamins, metabolites } = profile;
  const isEmpty =
    minerals.length + vitamins.length + metabolites.length === 0 &&
    macronutrients.every((n) => n.median_concentration === null);
  if (isEmpty) return null;

  return (
    <div className="mb-6 grid grid-cols-1 items-start gap-3 sm:grid-cols-2 lg:grid-cols-4">
      <NutrientCard heading="Macronutrients" nutrients={macronutrients} />
      <NutrientCard heading="Minerals" nutrients={minerals} />
      <NutrientCard heading="Vitamins" nutrients={vitamins} />
      <ProfileCard heading="Metabolites" note="chemicals">
        {metabolites.length === 0 ? (
          <NoData />
        ) : (
          <div className="flex flex-wrap gap-1.5">
            {metabolites.map(({ classification, count }) => {
              const selected = selectedClasses.includes(classification);
              return (
                <Chip
                  key={classification}
                  label={classification}
                  count={count}
                  tone={selected ? "cream" : "outline"}
                  aria-pressed={selected}
                  aria-label={`Filter the table by ${classification}, ${count} chemicals`}
                  onClick={() => onToggleClass(classification)}
                />
              );
            })}
          </div>
        )}
      </ProfileCard>
    </div>
  );
};

FoodProfileCards.displayName = "FoodProfileCards";

export default FoodProfileCards;
