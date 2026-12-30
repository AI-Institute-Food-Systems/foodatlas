"""The nutrients the food page's profile cards name, by USDA FDC nutrient id.

Matched on ``external_ids.fdc_nutrient`` rather than on name or
classification: FDC nutrients the graph could not link to ChEBI keep names
like "magnesium, mg", and no classification marks a mineral at all.
"""

from typing import NamedTuple


class Nutrient(NamedTuple):
    label: str
    fdc_id: str


MACRONUTRIENTS = (
    Nutrient("Protein", "1003"),
    Nutrient("Carbohydrates", "1005"),
    Nutrient("Lipids", "1004"),
    Nutrient("Water", "1051"),
)
MINERALS = (
    Nutrient("Calcium", "1087"),
    Nutrient("Copper", "1098"),
    Nutrient("Iodine", "1100"),
    Nutrient("Iron", "1089"),
    Nutrient("Magnesium", "1090"),
    Nutrient("Manganese", "1101"),
    Nutrient("Phosphorus", "1091"),
    Nutrient("Potassium", "1092"),
    Nutrient("Selenium", "1103"),
    Nutrient("Sodium", "1093"),
    Nutrient("Zinc", "1095"),
)
VITAMINS = (
    Nutrient("Vitamin A", "1106"),
    Nutrient("Thiamin (B1)", "1165"),
    Nutrient("Riboflavin (B2)", "1166"),
    Nutrient("Niacin (B3)", "1167"),
    Nutrient("Pantothenic acid (B5)", "1170"),
    Nutrient("Vitamin B6", "1175"),
    Nutrient("Biotin (B7)", "1176"),
    Nutrient("Folate (B9)", "1177"),
    Nutrient("Vitamin B12", "1178"),
    Nutrient("Vitamin C", "1162"),
    Nutrient("Vitamin D", "1114"),
    Nutrient("Vitamin E", "1109"),
    Nutrient("Vitamin K", "1185"),
)

MACRO_FDC_IDS = [n.fdc_id for n in MACRONUTRIENTS]

# The macronutrients have their own card, and their gram-scale amounts would
# head every food's composition table. Bind :macro_ids to MACRO_FDC_IDS.
NOT_MACRONUTRIENT_SQL = (
    "chemical_foodatlas_id NOT IN ("
    "SELECT e.foodatlas_id FROM mv_chemical_entities e, "
    "jsonb_array_elements_text(e.external_ids->'fdc_nutrient') AS n(fdc_id) "
    "WHERE n.fdc_id = ANY(:macro_ids))"
)
