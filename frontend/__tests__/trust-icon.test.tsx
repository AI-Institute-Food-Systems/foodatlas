import { act, cleanup, fireEvent, render, screen } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import { TrustIcon } from "@/components/basic/TrustBadge";
import type { FoodEvidenceExtraction } from "@/types/Evidence";

const extraction = (over: Partial<FoodEvidenceExtraction>) =>
  ({ extracted_chemical_name: "lycopene", ...over }) as FoodEvidenceExtraction;

const hover = () => {
  const icon = screen.getByRole("img", { name: "Low-trust extraction" });
  fireEvent.mouseEnter(icon.parentElement!);
  act(() => void vi.advanceTimersByTime(1000));
  return document.body.textContent;
};

beforeEach(() => void vi.useFakeTimers());
afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

describe("TrustIcon", () => {
  it("shows the score and the reason on hover", () => {
    render(
      <TrustIcon
        extraction={extraction({
          trust_low: true,
          trust_score: 0.18,
          trust_reason: "More than the food weighs.",
        })}
      />
    );
    const text = hover();
    expect(text).toContain("0.18 out of 1");
    expect(text).toContain("More than the food weighs.");
  });

  it("still explains itself when the API sends no score", () => {
    render(<TrustIcon extraction={extraction({ trust_low: true })} />);
    expect(hover()).toContain("Low LLM-plausibility");
  });

  it("is absent on a data point that is not low-trust", () => {
    render(<TrustIcon extraction={extraction({ trust_score: 0.9 })} />);
    expect(screen.queryByRole("img")).toBeNull();
  });
});
