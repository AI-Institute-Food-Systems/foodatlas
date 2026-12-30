import { Concentration } from "@/types/Concentration";

export type FoodProfileNutrient = {
  label: string;
  // The chemical the amount belongs to; null when the food has none.
  id: string | null;
  name: string | null;
  median_concentration: Concentration | null;
};

// /food/profile: the four cards above the composition table.
export type FoodProfile = {
  macronutrients: FoodProfileNutrient[];
  minerals: FoodProfileNutrient[];
  vitamins: FoodProfileNutrient[];
  metabolites: { classification: string; count: number }[];
};
